// Coding workspace entrypoint: import from "@promin/container/workspace".
// Needs the optional peer `@promin/agent`; the package root never loads it.

export {
  KubernetesSandboxHost,
  buildSandboxPod,
  sandboxPodName,
  type KubernetesSandboxHostConfig,
  type SandboxResources,
} from "./lib/kubernetes-sandbox-host.ts";
