# @promin/container

Run workflow steps as isolated containers. Input is serialized to JSON, mounted in the container. Container executes, writes output. Runtime reads it back.

Three runtimes, same interface:

| Runtime               | Use for                 | Needs               |
| --------------------- | ----------------------- | ------------------- |
| `LocalProcessRuntime` | Dev/test                | Nothing (Bun.spawn) |
| `DockerRuntime`       | Staging, single machine | Docker Engine       |
| `K8sRuntime`          | Production, multi-node  | Kubernetes cluster  |

`LocalProcessRuntime` and `DockerRuntime` are convenience boundaries for
trusted hosts. `SandboxRunner` refuses them by default. Production untrusted
execution requires `K8sRuntime`, a gVisor/Kata `RuntimeClass`, and a dedicated
sandbox node pool.

## Quick Start

```typescript
import { containerStep, LocalProcessRuntime } from "@promin/container";
import { createWorker, InMemoryStepQueue, MapStepRegistry } from "@promin/workflow/distributed";

const runtime = new LocalProcessRuntime();

const handler = containerStep({
  spec: {
    image: "my-ml-image:latest",
    command: ["python", "train.py"],
    memoryLimit: "4g",
    timeoutMs: 300_000,
  },
  runtime,
});
const registry = new MapStepRegistry();
registry.register({ stepName: "train-model", handler });

const worker = createWorker({
  stepQueue: new InMemoryStepQueue(), // the shared step queue
  registry,
  capabilities: ["gpu"], // claims steps declared with { needs: ["gpu"] }
});
void worker.start();
```

## I/O Protocol

Containers receive input and produce output via a simple file protocol:

```
Environment variables:
  PIPELINE_INPUT_PATH    → /pipeline/input.json  (or /pipeline/input/input.json on K8s)
  PIPELINE_OUTPUT_PATH   → /pipeline/output.json (or /pipeline/output/output.json on K8s)
  PIPELINE_STEP_NAME     → step name
  PIPELINE_WORKFLOW_ID   → workflow ID

Container reads input:
  input.json = { "input": ..., "prev": ..., "deps": {...}, "workflowId": "...", "stepName": "...", "attempt": 1 }

Container writes output:
  output.json = { "result": "any JSON value" }

If no output file: stdout is parsed as JSON (or returned as string).
```

Any language can implement a container step:

```python
# train.py
import json, os

with open(os.environ["PIPELINE_INPUT_PATH"]) as f:
    ctx = json.load(f)

model = train(ctx["prev"]["data"])

with open(os.environ["PIPELINE_OUTPUT_PATH"], "w") as f:
    json.dump({"accuracy": model.score, "path": "s3://models/latest"}, f)
```

## Runtimes

### LocalProcessRuntime

Runs commands as local subprocesses. No Docker needed. For dev and testing.

```typescript
import { LocalProcessRuntime } from "@promin/container";

const runtime = new LocalProcessRuntime();

const result = await runtime.run({
  spec: {
    image: "", // not used
    command: ["python", "train.py"],
    env: { MODEL_TYPE: "xgboost" },
    timeoutMs: 60_000,
  },
  input: JSON.stringify({ data: [1, 2, 3] }),
  stepName: "train",
  workflowId: "wf-1",
});

console.log(result.exitCode); // 0
console.log(result.output); // parsed from PIPELINE_OUTPUT_PATH
console.log(result.durationMs);
```

### DockerRuntime

Runs containers via `docker run` CLI. Volume-mounts a temp directory for I/O.

```typescript
import { containerStep, DockerRuntime } from "@promin/container";
import { MapStepRegistry } from "@promin/workflow/distributed";

const runtime = new DockerRuntime({
  network: "workflows", // Docker network
  extraArgs: ["--gpus", "all"], // pass-through args
});

const handler = containerStep({
  spec: {
    image: "openai/whisper:latest",
    command: ["python", "-m", "whisper", "--input", "/pipeline/input.json"],
    memoryLimit: "8g",
    cpuLimit: "4",
    timeoutMs: 600_000,
  },
  runtime,
});
const registry = new MapStepRegistry();
registry.register({ stepName: "transcribe", handler });
```

### K8sRuntime

Creates Kubernetes Jobs. Input mounted via ConfigMap, output read from pod logs.

```typescript
import { containerStep, K8sRuntime } from "@promin/container";
import { MapStepRegistry } from "@promin/workflow/distributed";

const runtime = new K8sRuntime({
  namespace: "ml-workflows",
  runtimeClassName: "gvisor",
  nodeSelector: { "nvidia.com/gpu": "true" },
  imagePullSecrets: ["registry-creds"],
  ttlAfterFinished: 3600,
});

// Retry, timeout and onFailure belong to the step's definition
// (`.step("train-model", fn, { retry, onFailure })`); the coordinator applies
// them to the container step exactly as to an in-process one.
const handler = containerStep({
  spec: {
    image: "my-registry.com/ml-trainer:v2",
    command: ["python", "train.py"],
    memoryLimit: "16Gi",
    cpuLimit: "8",
    ephemeralStorageLimit: "20Gi",
    gpu: true,
    timeoutMs: 3600_000,
  },
  runtime,
});
const registry = new MapStepRegistry();
registry.register({ stepName: "train-model", handler });
```

## Mixed Workflow — In-Process + Container Steps

Same workflow, some steps local, some containerized:

```typescript
import { containerStep, DockerRuntime } from "@promin/container";
import {
  createWorkflowRunner,
  InMemoryWorkflowStorage,
  RoutingStepExecutor,
  workflow,
} from "@promin/workflow";
import {
  createWorker,
  InMemoryStepQueue,
  MapStepRegistry,
  StepQueueExecutor,
} from "@promin/workflow/distributed";
import { succeed } from "@spilne/perfect-core";

const storage = new InMemoryWorkflowStorage();
const stepQueue = new InMemoryStepQueue();

const processVideo = workflow<{ videoId: string }>({ name: "process-video" })
  .step("download", ({ input }) => succeed({ path: `/tmp/${input.videoId}.mp4` })) // local
  .step("transcribe", { dependsOn: ["download"] }, () => succeed({ text: "" }), { needs: ["gpu"] }) // → GPU worker
  .step("summarize", { dependsOn: ["transcribe"] }, ({ deps }) => succeed(deps.transcribe.text)) // local
  .build();

// "transcribe" goes through the step queue; every other step runs in-process.
const runner = createWorkflowRunner({
  storage,
  stepExecutor: new RoutingStepExecutor({
    remote: new StepQueueExecutor({ stepQueue, storage }),
    remoteSteps: ["transcribe"],
    storage,
  }),
});

// GPU worker runs the container step.
const handler = containerStep({
  spec: {
    image: "openai/whisper:latest",
    command: ["python", "-m", "whisper"],
  },
  runtime: new DockerRuntime(),
});
const gpuRegistry = new MapStepRegistry();
gpuRegistry.register({ stepName: "transcribe", handler });
const gpuWorker = createWorker({
  stepQueue,
  registry: gpuRegistry,
  capabilities: ["gpu"],
});
void gpuWorker.start();

await runner.run({
  workflow: processVideo,
  workflowId: "video-1",
  input: { videoId: "abc" },
});
```

## Untrusted sandboxes

Sandbox jobs require CPU, memory, ephemeral-storage, and wall-clock limits.
They run non-root with a read-only filesystem, no service-account token, no
host namespaces, and all capabilities dropped. Each session gets a
default-deny `NetworkPolicy`; an optional `sessionEndpoint` selector opens one
TCP destination. Cancellation deletes the Job with zero grace, terminating the
pod's complete process tree.

`SandboxRunner` adds digest-pinned images, bounded duplicate suppression,
per-namespace quotas, TTLs, session credential injection, and credential-free
lifecycle audit. It uses an in-memory coordinator by default for local and
single-process use. Production hosts should provide a durable
`SandboxCoordinator`; the reference host uses Postgres so session IDs and
namespace quotas are shared across restarts and replicas. Session IDs are
rejected for the configured replay window and are not authorization keys.
`createSandboxRunnerFetchHandler` is the narrow authenticated boundary used by
the separately deployed runner service.

## Coding workspaces

`@promin/container/workspace` runs the sandboxes of `CodingWorkspace` (`@promin/agent`) as plain Kubernetes pods, one per task. Commands go through the Kubernetes API, so a sandbox has no network, no credentials and no agent process inside.

```typescript
import { CodingWorkspace, createWorkspaceTools } from "@promin/agent";
import { KubernetesSandboxHost } from "@promin/container/workspace";
import { PostgresWorkspaceStore } from "@promin/postgres/agent";

const workspace = new CodingWorkspace({
  id: taskId,
  epoch: lease.epoch, // grows with every owner, so an old worker is refused
  store: new PostgresWorkspaceStore({ db }),
  blobs: new PostgresBlobStore({ db }),
  host: new KubernetesSandboxHost({ kubeConfig, namespace: "sandboxes" }),
});
await workspace.open();
const tools = createWorkspaceTools({ workspace });
```

The image holds the repository in `/workspace/repo`, owned by user 1000, with its packages installed. It needs `sh`, `git`, `flock`, `timeout` and `setsid`. The worker's service account needs `create`, `get` and `delete` on `pods`, and `create` and `get` on `pods/exec`, in the sandbox namespace only.

### Without an image per repository

A shared volume can hold the repositories instead, so that a new commit needs a `git fetch` and no image build. Sandboxes mount it read-only and borrow the git objects from it. What an agent changes stays in its own sandbox.

```typescript
const directory = "/workspace/repo";
const workspace = new CodingWorkspace({
  // ...
  directory,
  setup: sharedRepositorySetup({
    mirror: "/shared/app.git",
    commit,
    directory,
    install: "bun install --frozen-lockfile --offline",
  }),
  host: new KubernetesSandboxHost({
    kubeConfig,
    namespace: "sandboxes",
    scratchPath: "/workspace",
    sharedVolumes: [
      { mountPath: "/shared", source: { persistentVolumeClaim: { claimName: "repos" } } },
    ],
  }),
});
```

The volume must be readable from every node (`ReadOnlyMany` or `ReadWriteMany`: EFS, Filestore, NFS). Create the mirror with `git clone --mirror` and refresh it with `git fetch` from one job. Set `gc.auto 0` in it: running workspaces read its objects, so none may be removed under them.

|            | Image per repository                 | Shared volume                                |
| ---------- | ------------------------------------ | -------------------------------------------- |
| New commit | build and push an image              | `git fetch`                                  |
| Packages   | installed already                    | installed in every new sandbox, from a cache |
| Needs      | a registry                           | storage that many nodes can read             |
| Best for   | large repositories and slow installs | many, or often changing, repositories        |

The cluster test runs only when you name a disposable local cluster: see `src/lib/tests/kubernetes-sandbox-host.cluster.test.ts`.
