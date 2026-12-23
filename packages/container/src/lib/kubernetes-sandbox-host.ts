import * as k8s from "@kubernetes/client-node";
import { createHash } from "node:crypto";
import { PassThrough, Readable } from "node:stream";
import {
  SandboxLostError,
  StaleWorkspaceError,
  type SandboxCommand,
  type WorkspaceSandboxHost,
} from "@promin/agent";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import { withKubernetesRequestDeadline } from "./k8s-runtime.ts";

const STALE = 97;
const SHORT_INPUT = 96;
const API_TIMEOUT_MS = 15_000;
const POLL_MS = 250;
const SEND_ATTEMPTS = 3;
/** Reasons a container waits for that no waiting resolves. A failed pull may still succeed. */
const PERMANENT = new Set(["CreateContainerConfigError", "ErrImageNeverPull", "InvalidImageName"]);

export interface SandboxResources {
  readonly cpu: string;
  readonly memory: string;
  readonly "ephemeral-storage": string;
}

export interface KubernetesSandboxHostConfig {
  readonly kubeConfig: k8s.KubeConfig;
  /** A namespace for sandboxes only. */
  readonly namespace: string;
  /** Most a sandbox may use. Default 2 CPUs, 4Gi memory, 10Gi disk. */
  readonly limits?: SandboxResources;
  /** What the scheduler sets aside for one. Default 250m, 1Gi, 1Gi. */
  readonly requests?: SandboxResources;
  /** A gVisor or Kata class. Needed when the repository or its authors are not trusted. */
  readonly runtimeClassName?: string;
  /**
   * How a sandbox is kept off the network.
   * - `interface` (default): an init container takes the network interface down.
   *   Works on every cluster, but needs `NET_ADMIN` for that container.
   * - `policy`: the namespace has a deny-all NetworkPolicy, and the cluster's
   *   network plugin enforces it.
   */
  readonly networkIsolation?: "interface" | "policy";
  /** Small image with `ip`, for `interface`. Default `busybox:1.37`. */
  readonly networkImage?: string;
  /** The image's non-root user, who must own the repository. Default 1000. */
  readonly userId?: number;
  readonly env?: Readonly<Record<string, string>>;
  /** Shared data, such as repository mirrors and package caches. Always mounted read-only. */
  readonly sharedVolumes?: ReadonlyArray<{
    readonly mountPath: string;
    /** Any volume many pods can read: a `persistentVolumeClaim`, `nfs`, `csi`, ... */
    readonly source: Omit<k8s.V1Volume, "name">;
  }>;
  /** Mount an empty writable folder here, for an image without a repository, e.g. `/workspace`. */
  readonly scratchPath?: string;
  readonly imagePullPolicy?: "Always" | "IfNotPresent" | "Never";
  readonly imagePullSecrets?: ReadonlyArray<string>;
  readonly nodeSelector?: Readonly<Record<string, string>>;
  /** The cluster ends a sandbox after this long, also when no worker is left to. Default 4 hours. */
  readonly maxLifetimeMs?: number;
  /** Time to schedule the pod and pull its image. Default 5 minutes. */
  readonly startTimeoutMs?: number;
  /** Longest one command may take, as a last resort. Default 1 hour. */
  readonly runTimeoutMs?: number;
  readonly clock?: WallClock;
}

/** Fixed per workspace, so that two workers can never leave two sandboxes. */
export function sandboxPodName(id: string): string {
  const readable = id
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .slice(0, 30)
    .replace(/^-+|-+$/g, "");
  const hash = createHash("sha256").update(id).digest("hex").slice(0, 12);
  return `workspace-${readable ? `${readable}-` : ""}${hash}`;
}

export function buildSandboxPod(params: {
  readonly id: string;
  readonly image: string;
  readonly config: Omit<KubernetesSandboxHostConfig, "kubeConfig">;
}): k8s.V1Pod {
  const { id, image, config } = params;
  const user = config.userId ?? 1000;
  const limits = {
    ...(config.limits ?? { cpu: "2", memory: "4Gi", "ephemeral-storage": "10Gi" }),
  };
  const requests = {
    ...(config.requests ?? { cpu: "250m", memory: "1Gi", "ephemeral-storage": "1Gi" }),
  };
  const shared = config.sharedVolumes ?? [];
  const isolate = (config.networkIsolation ?? "interface") === "interface";
  return {
    metadata: {
      name: sandboxPodName(id),
      labels: { "promin.dev/component": "workspace-sandbox" },
      annotations: { "promin.dev/workspace": id },
    },
    spec: {
      restartPolicy: "Never",
      automountServiceAccountToken: false,
      enableServiceLinks: false,
      activeDeadlineSeconds: Math.ceil((config.maxLifetimeMs ?? 4 * 60 * 60 * 1000) / 1000),
      // The idle main process ignores SIGTERM; nothing here needs a clean exit.
      terminationGracePeriodSeconds: 0,
      ...(config.runtimeClassName && { runtimeClassName: config.runtimeClassName }),
      ...(config.nodeSelector && { nodeSelector: { ...config.nodeSelector } }),
      ...(config.imagePullSecrets && {
        imagePullSecrets: config.imagePullSecrets.map((name) => ({ name })),
      }),
      securityContext: { fsGroup: user, seccompProfile: { type: "RuntimeDefault" } },
      ...(isolate && {
        initContainers: [
          {
            name: "network-off",
            image: config.networkImage ?? "busybox:1.37",
            command: ["ip", "link", "set", "eth0", "down"],
            securityContext: {
              runAsUser: 0,
              allowPrivilegeEscalation: false,
              capabilities: { drop: ["ALL"], add: ["NET_ADMIN"] },
            },
            resources: { limits, requests },
          },
        ],
      }),
      containers: [
        {
          name: "sandbox",
          image,
          ...(config.imagePullPolicy && { imagePullPolicy: config.imagePullPolicy }),
          command: ["sleep", "2147483647"],
          // The image's own may lie on the scratch volume, where it would be created as root.
          workingDir: "/tmp",
          env: Object.entries({ HOME: "/tmp", ...config.env }).map(([name, value]) => ({
            name,
            value,
          })),
          securityContext: {
            runAsNonRoot: true,
            runAsUser: user,
            runAsGroup: user,
            allowPrivilegeEscalation: false,
            capabilities: { drop: ["ALL"] },
          },
          resources: { limits, requests },
          volumeMounts: [
            { name: "tmp", mountPath: "/tmp" },
            ...(config.scratchPath ? [{ name: "scratch", mountPath: config.scratchPath }] : []),
            ...shared.map(({ mountPath }, i) => ({
              name: `shared-${i}`,
              mountPath,
              readOnly: true,
            })),
          ],
        },
      ],
      volumes: [
        { name: "tmp", emptyDir: { sizeLimit: "1Gi" } },
        ...(config.scratchPath ? [{ name: "scratch", emptyDir: {} }] : []),
        ...shared.map(({ source }, i) => ({ ...source, name: `shared-${i}` })),
      ],
    },
  };
}

/**
 * Runs in the sandbox, in front of every command.
 *
 * `takeover EPOCH` makes EPOCH the owner and kills everything else in the pod.
 * `run EPOCH SIZE SCRIPT ARGS...` runs a script for the owner. The epoch is
 * checked under a lock, so there is no gap between the check and the start.
 *
 * An exec stream can end early without an error. So input is stored and its
 * size checked before the script starts, and output is sent behind its size.
 */
const FENCE = `s=/tmp/.promin; mkdir -p $s; op=$1 e=$2; shift 2
exec 9>$s/lock; flock 9; c=$(cat $s/epoch 2>/dev/null || echo 0)
if [ $op = takeover ]; then
[ $e -ge $c ] || exit ${STALE}
echo $e >$s/epoch; kill -9 -1; kill -9 -1; exit 0
fi
[ $e -eq $c ] || exit ${STALE}
exec 9>&-
n=$1 f=$2; shift 2; d=$(mktemp -d $s/io.XXXXXX); : >$d/i
[ $n -eq 0 ] || head -c $n >$d/i
[ $(wc -c <$d/i) -eq $n ] || { rm -rf $d; exit ${SHORT_INPUT}; }
sh -c "$f" sh "$@" <$d/i >$d/o; r=$?
echo $r $(wc -c <$d/o); cat $d/o; rm -rf $d`;

/**
 * Sandboxes as plain pods of a Kubernetes cluster, one per workspace.
 *
 * Commands go through the Kubernetes API (`pods/exec`), so a sandbox needs no
 * network, no credentials and no agent process. Its image needs `sh`, `git`,
 * `flock`, `timeout` and `setsid`, which Debian, Ubuntu and Alpine images
 * with git have.
 */
export class KubernetesSandboxHost implements WorkspaceSandboxHost {
  private readonly config: KubernetesSandboxHostConfig;
  private readonly core: k8s.CoreV1Api;
  private readonly exec: k8s.Exec;
  private readonly clock: WallClock;

  constructor(config: KubernetesSandboxHostConfig) {
    this.config = config;
    this.core = config.kubeConfig.makeApiClient(k8s.CoreV1Api);
    this.exec = new k8s.Exec(config.kubeConfig);
    this.clock = config.clock ?? SystemWallClock;
  }

  async attach(params: { readonly id: string; readonly epoch: number }): Promise<boolean> {
    if ((await this.read(params.id))?.status?.phase !== "Running") return false;
    const { code } = await this.fenced({ ...params, args: ["takeover", String(params.epoch)] });
    if (code === STALE) throw new StaleWorkspaceError(params.id);
    return code === 0;
  }

  async create(params: {
    readonly id: string;
    readonly epoch: number;
    readonly image: string;
  }): Promise<void> {
    const { id, epoch, image } = params;
    const { namespace, startTimeoutMs = 5 * 60 * 1000 } = this.config;
    const deadline = this.clock.currentTimeMs() + startTimeoutMs;
    const body = buildSandboxPod({ id, image, config: this.config });
    for (;;) {
      await this.delete({ id });
      while ((await this.read(id)) !== undefined) await this.wait({ id, deadline });
      try {
        await this.request((options) =>
          this.core.createNamespacedPod({ namespace, body }, options),
        );
        break;
      } catch (error) {
        // Another worker made one meanwhile. The fence decides whose it is.
        if (!hasStatus(error, 409)) throw error;
        await this.wait({ id, deadline });
      }
    }
    for (;;) {
      const pod = await this.read(id);
      const phase = pod?.status?.phase;
      if (phase === "Running") break;
      if (pod === undefined || phase === "Failed" || phase === "Succeeded") {
        throw new SandboxLostError(`the sandbox ended while starting (${describe(pod)})`);
      }
      if (containerStates(pod).some((state) => PERMANENT.has(state?.waiting?.reason ?? ""))) {
        await this.delete({ id });
        throw new Error(`The sandbox of workspace ${id} cannot start: ${describe(pod)}.`);
      }
      await this.wait({ id, deadline, pod });
    }
    if (!(await this.attach({ id, epoch }))) {
      throw new SandboxLostError("the sandbox ended right after it started");
    }
  }

  async run(command: SandboxCommand): Promise<{ code: number; stdout: Uint8Array }> {
    const { id, epoch, script, args = [], stdin } = command;
    const size = stdin?.byteLength ?? 0;
    for (let attempt = 1; ; attempt++) {
      const result = await this.fenced({
        id,
        args: ["run", String(epoch), String(size), script, ...args],
        ...(size > 0 && { stdin }),
      });
      if (result.code === STALE) throw new StaleWorkspaceError(id);
      // Nothing ran yet, so sending it again is safe.
      if (result.code === SHORT_INPUT && attempt < SEND_ATTEMPTS) continue;
      const reply = result.code === 0 ? parseSandboxReply(result.stdout) : undefined;
      if (reply) return reply;
      const pod = await this.read(id);
      const state = pod?.status?.phase === "Running" ? "the command was cut off" : describe(pod);
      throw new SandboxLostError(`${state} (${result.problem ?? `exit ${result.code}`})`);
    }
  }

  async delete(params: { readonly id: string }): Promise<void> {
    const { namespace } = this.config;
    const name = sandboxPodName(params.id);
    try {
      await this.request((options) =>
        this.core.deleteNamespacedPod({ namespace, name, gracePeriodSeconds: 0 }, options),
      );
    } catch (error) {
      if (!hasStatus(error, 404)) throw error;
    }
  }

  private async read(id: string): Promise<k8s.V1Pod | undefined> {
    const { namespace } = this.config;
    try {
      return await this.request((options) =>
        this.core.readNamespacedPod({ namespace, name: sandboxPodName(id) }, options),
      );
    } catch (error) {
      if (hasStatus(error, 404)) return undefined;
      throw error;
    }
  }

  private request<T>(operation: (options: k8s.ConfigurationOptions) => Promise<T>): Promise<T> {
    return withKubernetesRequestDeadline(operation, undefined, API_TIMEOUT_MS);
  }

  private async wait(params: { id: string; deadline: number; pod?: k8s.V1Pod }): Promise<void> {
    if (this.clock.currentTimeMs() > params.deadline) {
      throw new Error(
        `The sandbox of workspace ${params.id} did not start in time: ${describe(params.pod)}.`,
      );
    }
    await new Promise<void>((resolve) => this.clock.setTimeout(() => resolve(), POLL_MS));
  }

  /** `code` is undefined when the connection ended without a result. */
  private async fenced(params: {
    readonly id: string;
    readonly args: ReadonlyArray<string>;
    readonly stdin?: Uint8Array;
  }): Promise<{ code: number | undefined; stdout: Uint8Array; problem?: string }> {
    const { namespace, runTimeoutMs = 60 * 60 * 1000 } = this.config;
    const chunks: Buffer[] = [];
    const stdout = new PassThrough();
    stdout.on("data", (chunk: Buffer) => chunks.push(chunk));
    const stderr = new PassThrough();
    stderr.resume();
    let close = () => {};
    let timer: { clear(): void } | undefined;
    const ended = new Promise<{ code: number | undefined; problem?: string }>((resolve) => {
      timer = this.clock.setTimeout(
        () => resolve({ code: undefined, problem: "no answer in time" }),
        runTimeoutMs,
      );
      this.exec
        .exec(
          namespace,
          sandboxPodName(params.id),
          "sandbox",
          ["sh", "-c", FENCE, "sh", ...params.args],
          stdout,
          stderr,
          params.stdin ? Readable.from([Buffer.from(params.stdin)]) : null,
          false,
          (status) => resolve(readExecStatus(status)),
        )
        .then((socket) => {
          close = () => socket.close();
          socket.onclose = () => resolve({ code: undefined, problem: "connection closed" });
          socket.onerror = () => resolve({ code: undefined, problem: "connection failed" });
        })
        .catch((error: unknown) => {
          const reason = error instanceof Error ? error.message : "connection refused";
          resolve({ code: undefined, problem: reason });
        });
    });
    const result = await ended;
    timer?.clear();
    close();
    // The status can overtake output that is still in the stream's buffer.
    await new Promise<void>((resolve) => stdout.end(() => setImmediate(resolve)));
    return { ...result, stdout: Buffer.concat(chunks) };
  }
}

/** Output comes behind a line with the exit code and its size. `undefined` when it is incomplete. */
export function parseSandboxReply(
  reply: Uint8Array,
): { code: number; stdout: Uint8Array } | undefined {
  const end = reply.indexOf(10);
  if (end < 0) return undefined;
  const header = /^(\d+) +(\d+)$/.exec(new TextDecoder().decode(reply.subarray(0, end)).trim());
  if (!header) return undefined;
  const stdout = reply.subarray(end + 1);
  return stdout.byteLength === Number(header[2]) ? { code: Number(header[1]), stdout } : undefined;
}

export function readExecStatus(status: k8s.V1Status): {
  code: number | undefined;
  problem?: string;
} {
  if (status.status === "Success") return { code: 0 };
  const cause = status.details?.causes?.find((c) => c.reason === "ExitCode");
  const code = cause?.message === undefined ? Number.NaN : Number(cause.message);
  const problem = status.message ?? "the command could not be started";
  return Number.isInteger(code) ? { code, problem } : { code: undefined, problem };
}

function containerStates(pod: k8s.V1Pod): Array<k8s.V1ContainerState | undefined> {
  const { containerStatuses = [], initContainerStatuses = [] } = pod.status ?? {};
  return [...initContainerStatuses, ...containerStatuses].map(({ state }) => state);
}

/** Why a pod is not running, in the cluster's words. */
function describe(pod: k8s.V1Pod | undefined): string {
  if (!pod) return "the pod is gone";
  const { phase, reason, conditions } = pod.status ?? {};
  const states = containerStates(pod).map(
    (state) =>
      state?.waiting?.message ??
      state?.waiting?.reason ??
      (state?.terminated?.exitCode ? state.terminated.reason : undefined),
  );
  const unscheduled = conditions?.find((c) => c.type === "PodScheduled" && c.status === "False");
  const details = [reason, unscheduled?.message, ...states].filter(Boolean);
  return [`the pod is ${phase ?? "unknown"}`, ...details].join(": ");
}

function hasStatus(error: unknown, code: number): boolean {
  return error instanceof k8s.ApiException && error.code === code;
}
