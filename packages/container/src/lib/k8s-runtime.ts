import * as k8s from "@kubernetes/client-node";
import type { ContainerResult, ContainerRuntime, ContainerSpec } from "./container-runtime.ts";

export interface SandboxEgressTarget {
  namespaceLabels: Record<string, string>;
  podLabels: Record<string, string>;
  port: number;
}

export interface K8sRuntimeConfig {
  namespace?: string;
  kubeConfigPath?: string;
  inCluster?: boolean;
  nodeSelector?: Record<string, string>;
  imagePullSecrets?: string[];
  ttlAfterFinished?: number;
  pollIntervalMs?: number;
  /** A gVisor, Kata, or microVM RuntimeClass. Required and defaults to gvisor. */
  runtimeClassName?: string;
  /** The sole network destination available to a sandbox. */
  sessionEndpoint?: SandboxEgressTarget;
}

export function sandboxLabels(sessionId: string): Record<string, string> {
  return { "promin.dev/component": "sandbox", "promin.dev/session": sanitizeName(sessionId) };
}

export function buildSandboxNetworkPolicy(params: {
  name: string;
  sessionId: string;
  sessionEndpoint?: SandboxEgressTarget;
}): k8s.V1NetworkPolicy {
  const egress: k8s.V1NetworkPolicyEgressRule[] = [];
  if (params.sessionEndpoint) {
    egress.push({
      to: [
        {
          namespaceSelector: { matchLabels: params.sessionEndpoint.namespaceLabels },
          podSelector: { matchLabels: params.sessionEndpoint.podLabels },
        },
      ],
      ports: [{ protocol: "TCP", port: params.sessionEndpoint.port }],
    });
  }
  return {
    metadata: { name: params.name, labels: sandboxLabels(params.sessionId) },
    spec: {
      podSelector: { matchLabels: sandboxLabels(params.sessionId) },
      policyTypes: ["Ingress", "Egress"],
      ingress: [],
      egress,
    },
  };
}

export function buildSandboxJob(params: {
  name: string;
  configMapName: string;
  sessionId: string;
  spec: ContainerSpec;
  runtimeClassName: string;
  nodeSelector?: Record<string, string>;
  imagePullSecrets?: string[];
  ttlAfterFinished: number;
}): k8s.V1Job {
  const { spec } = params;
  if (!spec.memoryLimit || !spec.cpuLimit || !spec.ephemeralStorageLimit || !spec.timeoutMs) {
    throw new Error("Sandbox jobs require memory, CPU, ephemeral-storage, and timeout limits");
  }
  const labels = sandboxLabels(params.sessionId);
  const env: k8s.V1EnvVar[] = [
    { name: "PIPELINE_INPUT_PATH", value: "/pipeline/input/input.json" },
    { name: "PIPELINE_OUTPUT_PATH", value: "/pipeline/output/output.json" },
    { name: "PIPELINE_STEP_NAME", value: params.sessionId },
    { name: "PIPELINE_WORKFLOW_ID", value: params.sessionId },
    ...Object.entries(spec.env ?? {}).map(([name, value]) => ({ name, value })),
  ];
  const limits: Record<string, string> = {
    memory: spec.memoryLimit,
    cpu: spec.cpuLimit,
    "ephemeral-storage": spec.ephemeralStorageLimit,
  };
  if (spec.gpu) limits["nvidia.com/gpu"] = "1";
  return {
    metadata: { name: params.name, labels },
    spec: {
      ttlSecondsAfterFinished: params.ttlAfterFinished,
      backoffLimit: 0,
      activeDeadlineSeconds: Math.max(1, Math.ceil(spec.timeoutMs / 1000)),
      template: {
        metadata: { labels },
        spec: {
          runtimeClassName: params.runtimeClassName,
          restartPolicy: "Never",
          automountServiceAccountToken: false,
          enableServiceLinks: false,
          hostIPC: false,
          hostNetwork: false,
          hostPID: false,
          dnsPolicy: "None",
          dnsConfig: { nameservers: ["127.0.0.1"] },
          nodeSelector: params.nodeSelector,
          imagePullSecrets: params.imagePullSecrets?.map((name) => ({ name })),
          securityContext: {
            runAsNonRoot: true,
            runAsUser: 65532,
            runAsGroup: 65532,
            fsGroup: 65532,
            seccompProfile: { type: "RuntimeDefault" },
          },
          containers: [
            {
              name: "sandbox",
              image: spec.image,
              command: spec.command,
              workingDir: spec.workDir,
              env,
              resources: { requests: limits, limits },
              securityContext: {
                allowPrivilegeEscalation: false,
                privileged: false,
                readOnlyRootFilesystem: true,
                runAsNonRoot: true,
                capabilities: { drop: ["ALL"] },
              },
              volumeMounts: [
                { name: "input", mountPath: "/pipeline/input", readOnly: true },
                { name: "output", mountPath: "/pipeline/output" },
                { name: "tmp", mountPath: "/tmp" },
              ],
            },
          ],
          volumes: [
            { name: "input", configMap: { name: params.configMapName } },
            { name: "output", emptyDir: { sizeLimit: spec.ephemeralStorageLimit } },
            { name: "tmp", emptyDir: { sizeLimit: "64Mi" } },
          ],
        },
      },
    },
  };
}

export class K8sRuntime implements ContainerRuntime {
  readonly isolation = "sandbox" as const;
  private readonly namespace: string;
  private readonly batchApi: k8s.BatchV1Api;
  private readonly coreApi: k8s.CoreV1Api;
  private readonly networkingApi: k8s.NetworkingV1Api;
  private readonly config: Required<
    Pick<K8sRuntimeConfig, "ttlAfterFinished" | "pollIntervalMs" | "runtimeClassName">
  > &
    K8sRuntimeConfig;

  constructor(config?: K8sRuntimeConfig) {
    this.namespace = config?.namespace ?? "promin-sandboxes";
    this.config = {
      ...config,
      ttlAfterFinished: config?.ttlAfterFinished ?? 60,
      pollIntervalMs: config?.pollIntervalMs ?? 1000,
      runtimeClassName: config?.runtimeClassName ?? "gvisor",
    };
    const kc = new k8s.KubeConfig();
    if (config?.inCluster) kc.loadFromCluster();
    else if (config?.kubeConfigPath) kc.loadFromFile(config.kubeConfigPath);
    else kc.loadFromDefault();
    this.batchApi = kc.makeApiClient(k8s.BatchV1Api);
    this.coreApi = kc.makeApiClient(k8s.CoreV1Api);
    this.networkingApi = kc.makeApiClient(k8s.NetworkingV1Api);
  }

  async run(params: {
    spec: ContainerSpec;
    input: string;
    stepName: string;
    workflowId: string;
    signal?: AbortSignal;
  }): Promise<ContainerResult> {
    const start = Date.now();
    const sessionId = `${params.workflowId}-${params.stepName}-${crypto.randomUUID()}`;
    const name = sanitizeName(`promin-${sessionId}`);
    const configMapName = `${name}-input`;
    const policyName = `${name}-network`;
    const labels = sandboxLabels(sessionId);
    await this.coreApi.createNamespacedConfigMap({
      namespace: this.namespace,
      body: {
        metadata: { name: configMapName, labels },
        data: { "input.json": params.input },
      },
    });
    let createdJob = false;
    let createdPolicy = false;
    let cancelled = false;
    const destroy = async () => {
      if (createdJob)
        await this.batchApi
          .deleteNamespacedJob({
            namespace: this.namespace,
            name,
            gracePeriodSeconds: 0,
            propagationPolicy: "Foreground",
          })
          .catch(() => {});
    };
    const onAbort = () => {
      cancelled = true;
      void destroy();
    };
    try {
      await this.networkingApi.createNamespacedNetworkPolicy({
        namespace: this.namespace,
        body: buildSandboxNetworkPolicy({
          name: policyName,
          sessionId,
          ...(this.config.sessionEndpoint ? { sessionEndpoint: this.config.sessionEndpoint } : {}),
        }),
      });
      createdPolicy = true;
      const job = buildSandboxJob({
        name,
        configMapName,
        sessionId,
        spec: params.spec,
        runtimeClassName: this.config.runtimeClassName,
        nodeSelector: this.config.nodeSelector,
        imagePullSecrets: this.config.imagePullSecrets,
        ttlAfterFinished: this.config.ttlAfterFinished,
      });
      await this.batchApi.createNamespacedJob({ namespace: this.namespace, body: job });
      createdJob = true;
      params.signal?.addEventListener("abort", onAbort, { once: true });
      if (params.signal?.aborted) onAbort();
      let succeeded = false;
      while (!cancelled) {
        await new Promise((resolve) => setTimeout(resolve, this.config.pollIntervalMs));
        if (cancelled) break;
        const status = (await this.batchApi.readNamespacedJob({
          namespace: this.namespace,
          name,
        })) as unknown as k8s.V1Job;
        if ((status.status?.succeeded ?? 0) > 0) {
          succeeded = true;
          break;
        }
        if ((status.status?.failed ?? 0) > 0) break;
      }
      if (cancelled)
        return {
          exitCode: -1,
          stdout: "",
          stderr: "Sandbox cancelled",
          durationMs: Date.now() - start,
        };
      const pods = (await this.coreApi.listNamespacedPod({
        namespace: this.namespace,
        labelSelector: `job-name=${name}`,
      })) as unknown as k8s.V1PodList;
      let stdout = "";
      const podName = pods.items[0]?.metadata?.name;
      if (podName) {
        try {
          const logs = await this.coreApi.readNamespacedPodLog({
            namespace: this.namespace,
            name: podName,
            container: "sandbox",
          });
          stdout = typeof logs === "string" ? logs : "";
        } catch {
          /* optional */
        }
      }
      return { exitCode: succeeded ? 0 : 1, stdout, stderr: "", durationMs: Date.now() - start };
    } finally {
      params.signal?.removeEventListener("abort", onAbort);
      await destroy();
      if (createdPolicy)
        await this.networkingApi
          .deleteNamespacedNetworkPolicy({ namespace: this.namespace, name: policyName })
          .catch(() => {});
      await this.coreApi
        .deleteNamespacedConfigMap({ namespace: this.namespace, name: configMapName })
        .catch(() => {});
    }
  }
}

function sanitizeName(value: string): string {
  return value
    .toLowerCase()
    .replace(/[^a-z0-9-]/g, "-")
    .replace(/-+/g, "-")
    .replace(/^-|-$/g, "")
    .slice(0, 63);
}
