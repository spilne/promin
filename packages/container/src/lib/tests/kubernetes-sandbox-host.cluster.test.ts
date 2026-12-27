// Runs against a real cluster, and only when one is named explicitly:
//   PROMIN_TEST_KUBECONFIG   kubeconfig of a disposable local cluster (127.0.0.1)
//   PROMIN_TEST_IMAGE        image with a git repository in /workspace/repo
//   PROMIN_TEST_COMMIT       a commit of that repository
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as k8s from "@kubernetes/client-node";
import {
  Workspace,
  InMemoryWorkspaceStore,
  StaleWorkspaceError,
  sharedRepositorySetup,
  type WorkspaceConfig,
} from "@promin/agent";
import { InMemoryBlobStore } from "@promin/workflow";
import { KubernetesSandboxHost, sandboxPodName } from "../kubernetes-sandbox-host.ts";

const {
  PROMIN_TEST_KUBECONFIG: kubeConfigPath,
  PROMIN_TEST_IMAGE: image,
  PROMIN_TEST_COMMIT: baseCommit,
} = process.env;
const namespace = "promin-workspace-test";

describe.skipIf(!kubeConfigPath || !image || !baseCommit)(
  "KubernetesSandboxHost on a cluster",
  () => {
    const kubeConfig = new k8s.KubeConfig();
    const store = new InMemoryWorkspaceStore();
    const blobs = new InMemoryBlobStore();
    let core: k8s.CoreV1Api;
    let host: KubernetesSandboxHost;

    beforeAll(async () => {
      kubeConfig.loadFromFile(kubeConfigPath!);
      if (!kubeConfig.getCurrentCluster()?.server.startsWith("https://127.0.0.1:")) {
        throw new Error("Refusing to run: this is not a cluster on 127.0.0.1");
      }
      core = kubeConfig.makeApiClient(k8s.CoreV1Api);
      await core.createNamespace({ body: { metadata: { name: namespace } } }).catch(() => {});
      host = new KubernetesSandboxHost({
        kubeConfig,
        namespace,
        imagePullPolicy: "Never",
        networkImage: image!,
        requests: { cpu: "50m", memory: "64Mi", "ephemeral-storage": "50Mi" },
        limits: { cpu: "1", memory: "256Mi", "ephemeral-storage": "500Mi" },
      });
    });
    afterAll(async () => {
      await core?.deleteNamespace({ name: namespace }).catch(() => {});
    });

    const open = async (config: { id: string; epoch: number } & Partial<WorkspaceConfig>) => {
      await store.create({ id: config.id, image: image!, baseCommit: baseCommit! });
      const workspace = new Workspace({ store, blobs, host, ...config });
      await workspace.open();
      return workspace;
    };
    const kill = (id: string) =>
      core.deleteNamespacedPod({ namespace, name: sandboxPodName(id), gracePeriodSeconds: 0 });

    it.concurrent(
      "moves large and binary content whole, and has no network",
      async () => {
        const ws = await open({ id: "io", epoch: 1 });
        const content = `${"0123456789abcde\n".repeat(150_000)}end`;
        await ws.writeFile({ callId: "1", path: "big.txt", content });
        expect(await ws.readFile({ path: "big.txt" })).toBe(content);
        const binary = "head -c 300000 /dev/urandom > r.bin && sha256sum r.bin > r.sum; exit 3";
        expect(await ws.shell({ callId: "2", command: binary })).toStartWith("exit code: 3\n");
        await kill("io");
        const check = await ws.shell({ callId: "3", command: "sha256sum -c r.sum" });
        expect(check).toContain("r.bin: OK");
        const net = await ws.shell({ callId: "4", command: "ls /sys/class/net; ip route" });
        expect(net).not.toContain("default via");
      },
      60_000,
    );

    it.concurrent(
      "rebuilds a sandbox that dies in the middle of a command",
      async () => {
        const ws = await open({ id: "die", epoch: 1 });
        await ws.writeFile({ callId: "1", path: "kept.txt", content: "kept" });
        const command = "cat kept.txt; echo more > more.txt; [ -f /tmp/slept ] || sleep 3";
        const running = ws.shell({ callId: "2", command });
        await Bun.sleep(1_000);
        await kill("die");
        expect(await running).toBe("exit code: 0\nkept");
        expect(await ws.readFile({ path: "more.txt" })).toBe("more\n");
      },
      60_000,
    );

    it.concurrent(
      "ends the old worker's command when another takes over, and refuses the old one",
      async () => {
        const old = await open({ id: "fence", epoch: 1 });
        const command = "sleep 2; echo late > late.txt";
        const running = old.shell({ callId: "1", command }).catch((error: unknown) => error);
        await Bun.sleep(700);
        const next = await open({ id: "fence", epoch: 2 });
        expect(await running).toBeInstanceOf(StaleWorkspaceError);
        await Bun.sleep(2_000);
        expect(await next.readFile({ path: "late.txt" })).toBeNull();
        const refused = host.run({ id: "fence", epoch: 1, script: "echo x" });
        await expect(refused).rejects.toBeInstanceOf(StaleWorkspaceError);
      },
      60_000,
    );

    it.concurrent(
      "ends a command at its time limit with everything it started, and on Stop",
      async () => {
        const ws = await open({ id: "stop", epoch: 1 });
        const command = "(sleep 60; echo child) & echo started; sleep 60";
        const timedOut = await ws.shell({ callId: "1", command, timeoutMs: 1_000 });
        expect(timedOut).toContain("over the time limit of 1 s");
        expect(timedOut).toContain("started");
        const left = await ws.shell({ callId: "2", command: "ps -o args | grep '[s]leep 60'" });
        expect(left).toBe("exit code: 1\n");
        const controller = new AbortController();
        const stopped = ws.shell({
          callId: "3",
          command: "echo half > half.txt; sleep 60",
          signal: controller.signal,
        });
        setTimeout(() => controller.abort(new Error("stopped")), 700);
        await expect(stopped).rejects.toThrow("stopped");
        expect(await ws.readFile({ path: "half.txt" })).toBeNull();
      },
      60_000,
    );

    it.concurrent(
      "works from a shared read-only volume, without the repository in the image",
      async () => {
        const name = "mirror-writer";
        const source = {
          hostPath: { path: "/var/lib/promin-shared-test", type: "DirectoryOrCreate" },
        };
        const refresh = `rm -rf /shared/repo.git && git init -q --bare /shared/repo.git &&
        cp -r /workspace/repo/.git/objects /shared/repo.git/ && chmod -R a+rX /shared`;
        await core.createNamespacedPod({
          namespace,
          body: {
            metadata: { name },
            spec: {
              restartPolicy: "Never",
              containers: [
                {
                  name,
                  image: image!,
                  imagePullPolicy: "Never",
                  command: ["sh", "-c", refresh],
                  securityContext: { runAsUser: 0 },
                  volumeMounts: [{ name: "shared", mountPath: "/shared" }],
                },
              ],
              volumes: [{ name: "shared", ...source }],
            },
          },
        });
        let phase: string | undefined;
        for (let i = 0; i < 100 && phase !== "Succeeded"; i++) {
          await Bun.sleep(200);
          phase = (await core.readNamespacedPod({ namespace, name })).status?.phase;
        }
        expect(phase).toBe("Succeeded");
        const directory = "/scratch/repo";
        const mirror = "/shared/repo.git";
        const ws = await open({
          id: "shared",
          epoch: 1,
          directory,
          setup: sharedRepositorySetup({ mirror, commit: baseCommit!, directory }),
          host: new KubernetesSandboxHost({
            kubeConfig,
            namespace,
            imagePullPolicy: "Never",
            networkImage: image!,
            scratchPath: "/scratch",
            sharedVolumes: [{ mountPath: "/shared", source }],
            requests: { cpu: "50m", memory: "64Mi", "ephemeral-storage": "50Mi" },
          }),
        });
        await ws.writeFile({ callId: "1", path: "mine.txt", content: "mine" });
        await kill("shared");
        expect(await ws.readFile({ path: "mine.txt" })).toBe("mine");
        const whole = 'git diff --quiet HEAD && test -s "$(git ls-files | head -1)" && echo whole';
        expect(await ws.shell({ callId: "3", command: whole })).toContain("whole");
        const denied = await ws.shell({ callId: "2", command: "touch /shared/x" });
        expect(denied).toContain("Read-only file system");
      },
      60_000,
    );

    it.concurrent(
      "says at once why a sandbox can never start",
      async () => {
        const missing = new KubernetesSandboxHost({
          kubeConfig,
          namespace,
          imagePullPolicy: "Never",
          networkIsolation: "policy",
        });
        const started = missing.create({ id: "missing", epoch: 1, image: "no-such-image:1" });
        await expect(started).rejects.toThrow("no-such-image:1");
      },
      60_000,
    );
  },
);
