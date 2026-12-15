---
title: Distributed Workflow Execution
description: "Run workflow steps on workers through a step queue: coordinator, workers, delivery guarantees, scanners."
---

<!-- @embed packages/workflow/src/lib/distributed/README.md -->

# Distributed execution

`@promin/workflow/distributed` runs workflow steps on a fleet of workers. A
**distributed runner** (the coordinator) drives each run exactly like the
in-process runner — DAG waves, run lock, retries, compensation, deadlines —
but hands step bodies to a **step queue**; **workers** claim tasks, run the
handler they registered for the step, and settle the task with its outcome.
The coordinator reads the settled task and writes the step row itself. Sleep
and signal waits are resumed by **scanners**.

```
                                   step rows, attempt rows
           ┌────────────────────────────┐  (fenced by the run lock)  ┌─────────────────┐
 run() ───►│ DistributedWorkflowRunner  │───────────────────────────►│ WorkflowStorage │
           │ (coordinator, any number)  │  sleep / signal / child    └─────────────────┘
           └──────┬──────────────▲──────┘  steps in-process
          enqueue │              │ get: the settled outcome
           ┌──────▼──────────────┴──┐
           │       StepQueue        │
           └──────┬──────────────▲──┘
            claim │              │ complete / fail (fenced by the claim token)
           ┌──────▼──────────────┴──┐
           │ workers (createWorker) │  handlers by step name, capabilities, versions;
           └────────────────────────┘  no storage access
```

## Setup

```typescript
import { InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import {
  createDistributedWorkflowRunner,
  createWorker,
  InMemoryStepQueue,
  MapStepRegistry,
} from "@promin/workflow/distributed";
import { succeed } from "@spilne/perfect-core";

// Shared by every process: one storage and one queue (Postgres, Redis, SQLite, or remote).
const storage = new InMemoryWorkflowStorage();
const stepQueue = new InMemoryStepQueue();

// The definition. Under the distributed runner the step bodies here are not
// called: each ordinary step becomes a queue task named after the step. Its
// options (`needs`, `retry`, `timeoutMs`, `onFailure`, ...) still apply.
const processVideo = workflow<{ videoId: string }>({ name: "process-video", version: "1" })
  .step("download", ({ input }) => succeed({ path: `/tmp/${input.videoId}.mp4` }))
  .step("transcribe", ({ prev }) => succeed({ text: `text of ${prev.path}` }), {
    needs: ["gpu"],
    retry: { maxRetries: 2 },
    timeoutMs: 600_000,
  })
  .build();

// Coordinator process.
const coordinator = createDistributedWorkflowRunner({ storage, stepQueue });
void coordinator.startLoop(); // leader-elected sweep: recovery + dead-worker requeue

// Worker process (GPU box): hosts both steps, offers the "gpu" capability.
const registry = new MapStepRegistry();
registry.register({
  stepName: "download",
  handler: async (ctx) => ({ path: `/tmp/${(ctx.input as { videoId: string }).videoId}.mp4` }),
});
registry.register({
  stepName: "transcribe",
  // ctx.prev / ctx.deps are what the inline body gets: here the "download" result.
  handler: async (ctx) => ({ text: `text of ${(ctx.prev as { path: string }).path}` }),
});
const worker = createWorker({
  stepQueue,
  registry,
  capabilities: ["gpu"],
  supportedVersions: ["1"],
  concurrency: 4,
});
void worker.start(); // resolves only once the worker stops

const result = await coordinator.run({
  workflow: processVideo,
  workflowId: "video-abc",
  input: { videoId: "abc" },
});
console.log(result); // { text: "text of /tmp/abc.mp4" }

await worker.stop({ timeoutMs: 10_000 });
await coordinator.stopLoop();
```

The same `Workflow` runs unchanged on `createWorkflowRunner` (in-process,
the step bodies run) or `createDistributedWorkflowRunner` (the registered
handlers run). To dispatch only some steps, keep the in-process runner and
pass `stepExecutor: new RoutingStepExecutor({ remote: new StepQueueExecutor({ stepQueue, storage }), remoteSteps: ["transcribe"], storage })`.

### What runs where

- **On the coordinator:** the orchestration (waves, run lock and heartbeat,
  workflow retry, compensation, deadlines, cancel checks) and the
  `.sleep()`, `.waitForSignal()` and `.subworkflow()` steps: sleep and
  signal steps only record their suspension, and a subworkflow step drives
  its child run there (the child's ordinary steps go to the queue).
  `compensate` callbacks run here, from the definition.
- **On workers:** every other step, including `.journaled()`, `.guard()`,
  `.tripwire()`, parallel branches (task `"<block>.<label>"`) and `.map()`
  transforms (`"<head>.map"`). The worker runs the handler registered under
  that name; a step with no registered handler on any worker stays pending
  until its wait times out.
- **Step policies come from the definition, as inline.** A dispatched
  step's `retry`, `timeoutMs` and `onFailure` behave as they do in-process.
  Each attempt is one queue task carrying the runner's attempt number. The
  worker enforces `timeoutMs` on the attempt: it fails it with
  `StepTimeoutError` and aborts `ctx.signal`. The coordinator retries per
  `retry` (backoff on its clock), then applies `onFailure` (`skip`,
  `fallback`). As inline, both act on typed failures only. A handler error
  with a `_tag` (an `Eff` failure, a tagged throw, the timeout) reaches
  `retry.when` and `fallback` as a `QueuedStepError` with the same `_tag`
  and message. An untagged throw or rejection, or a dead-lettered task, is
  a defect: it fails the step without retry or `onFailure`, like a rejected
  `.step()` body. Attempt rows record every attempt, with the worker's
  id as `executorId`.
- **Registrations have no policies.** `register({ stepName, handler })`
  takes no `retry` / `onFailure`. Worker middleware (`retryMiddleware`,
  `timeoutMiddleware`, your own) acts inside one attempt: what it retries or
  times out is invisible to the coordinator, and the definition's
  `timeoutMs` bounds the attempt, middleware included. `needs`, `priority`,
  `queue`, `skipWhen`, `compensate` and the workflow-level `retry` stay with
  the coordinator. A run adopted without its definition (the stub rebuilt
  from the stored DAG) has no step policies, so register the definition in
  `registry`.
- **Routing** happens inside the queue's claim: a worker only claims tasks
  whose step name is in its registry, whose `needs` (from `StepOptions.needs`)
  are a subset of its `capabilities`, and whose workflow version is in its
  `supportedVersions` (unversioned tasks always pass). A task a worker can't
  run is never claimed, so it never blocks the tasks behind it.
- **Order:** higher `priority` first (0–10, default 5), FIFO within a
  priority. **Concurrency keys** (`queue` on the workflow or a step) cap how
  many tasks with the same `(scope, key)` run at once across every claimer.

## Delivery guarantees

**Step bodies are executed at least once.** The queue hands a pending task to
one claimer at a time, and a worker's only writes — the task's heartbeat and
its `complete` / `fail` — are fenced by its claim token. A handler can still
run more than once for the same step:

| How a step runs twice                                                                                                        | Why                                                                                                                                                                                          |
| ---------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| The worker crashes, stalls or is partitioned after the handler's side effect and before it settles the task                  | The task has no fresh heartbeat for `workerTimeoutMs` (or its worker is declared dead); the coordinator's sweep requeues it and another worker runs it again.                                |
| The handler is still running when the claim is lost                                                                          | The heartbeat returns `false`: the worker aborts `ctx.signal` (`TaskLeaseLostError`) and skips the commit — but work the handler already did stays done, and the new claimant does it again. |
| The worker's `complete()` / `fail()` call fails (network, queue outage)                                                      | The task stays claimed, goes stale and is redelivered; the handler runs again.                                                                                                               |
| `worker.stop({ timeoutMs })` gives unfinished tasks back                                                                     | They are `release()`d and claimed by another worker at once; their handlers are aborted, not undone.                                                                                         |
| A step retry (the definition's `retry`, `retryMiddleware`), a workflow retry, `force`, or a resume after a coordinator crash | The handler runs again (each retry enqueues a new task with the next attempt number).                                                                                                        |
| The coordinator crashes after taking a settled outcome (`consume`) and before writing the step row                           | The outcome is in neither storage nor an unconsumed task, so the coordinator that adopts the run dispatches the step again. A task that settles while no coordinator waits is not re-run.    |
| A step wait times out while its task is still `pending`                                                                      | The step fails with `StepWaitTimeoutError`, but the task stays queued (a pending task can't be recalled) and may still run later.                                                            |

Make handlers idempotent (an idempotency key derived from
`ctx.workflowId` + `ctx.stepName`, an upsert, a check-before-write) and
pass `ctx.signal` to everything that accepts one.

What fencing does guarantee:

- **One live claim per task.** `claim` hands a pending task to a single
  claimer and mints a fresh `claimToken`; `heartbeat`, `complete`, `fail` and
  `release` are rejected (return `false`) for any other token, so a stale
  worker can't settle a task someone else now owns. The token check and the
  write are one atomic operation in every queue: one SQL `UPDATE`
  (Postgres, SQLite), one Lua script (Redis), one synchronous step
  (in-memory), and the same call on the server's queue for remote workers.
- **A stale worker never lands a step row.** Workers write no storage — the
  worker API (`createWorkerApiHandler`) has no storage methods either. The
  coordinator that dispatched the attempt reads the settled task (`get`)
  and writes the step row and attempt rows itself, fenced by its run lock
  (see [Storage → Fencing](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/storage/README.md#fencing)). A worker
  that lost its claim — reclaimed after a stall, given back on stop, failed
  by the wait deadline — is rejected by the queue whether it commits before
  or after the new claimant, so its outcome reaches neither the task nor a
  row, and the current claimant's outcome stands. This holds for every
  storage and queue combination (in-memory, Postgres, Redis, SQLite,
  `@promin/workflow-remote`): the guarantee comes from the queue's fenced
  settle plus the run lock, not from the storage knowing about claims.
- **Storage and queue agree.** A step row is written only from a settled
  task, with the outcome its last claimant reported, so storage never shows
  an outcome the queue doesn't hold.
- **Adoption takes a settled outcome instead of re-running.** A task keeps
  its `(workflowId, stepName)` slot until the coordinator consumes its
  outcome. When a coordinator crashes and the task settles before another
  one adopts the run, the adopter's dispatch gets that task back from
  `enqueue` and records its outcome, attempt number and worker, so the
  handler runs once across the crash. Reuse is bounded to the dispatch it
  belongs to: the coordinator consumes every outcome as it reads it, so
  the next attempt of a retry gets a new task; a task carries its run
  number, so a fresh run (`startFreshRun`, `force` on an ended run,
  continue-as-new) never takes an earlier run's outcome; and
  `runner.resume({ fromStep })` snapshots leftover outcomes by task ID
  (`StepQueue.settledTaskIds`) and consumes those IDs after the fenced reset.
  A delayed cleanup therefore cannot consume a new task for the same step.
  Storage also advances a counter for each reset step in the same write.
  If the coordinator stops before cleanup, the next coordinator checks the
  task’s generation against that counter and discards older outcomes.
  Direct `resetSteps` calls skip immediate cleanup but advance the same counters.
  Custom executors that hold outcomes must implement `prepareDiscardSettled`
  and preserve `StepExecutionRequest.generation` across dispatch and recovery.
  PostgreSQL installations need migration `0020_step_generations` before
  running the updated coordinator.
- **Poison tasks are dead-lettered.** Each claim counts a delivery
  (`release` does not). Once a task has been delivered `maxDeliveries` times
  (default 10), the next `requeueStuck` marks it failed with
  `poisoned: exceeded N deliveries` instead of requeueing it, and the
  coordinator fails the step.
- **Bounded waits.** The coordinator waits for a queued step's outcome for at
  most `stepWaitTimeoutMs` (default 24 h, `Infinity` to disable). After that
  the step fails with `StepWaitTimeoutError` and a still-running task is
  failed in the queue, so its worker loses the claim (a still-pending task
  stays queued). A deleted or terminal run ends the wait with
  `StepWaitAbandonedError`.
- **Enqueue is idempotent** on `(workflowId, stepName)` while a task for the
  pair is unconsumed (pending, running, or settled and not consumed), so
  two coordinators that both decide a step is ready create one task, and a
  coordinator that adopts a run waits on the task its predecessor left —
  or, if it already settled, takes its outcome.

## Step queue (contract v2)

```typescript
import { InMemoryStepQueue } from "@promin/workflow/distributed";

const queue = new InMemoryStepQueue({ maxDeliveries: 5 });

await queue.enqueue({
  workflowId: "wf-1",
  stepName: "send-email",
  input: { to: "a@example.com" },
  deps: { render: { html: "<p>hi</p>" } }, // the step's declared dependencies only
  dependsOn: ["render"], // their order: ctx.prev is the first
  timeoutMs: 30_000, // the definition's per-attempt timeout, enforced by the worker
  needs: ["smtp"],
  priority: 8,
  attempt: 1,
  concurrencyScope: "send-email",
  concurrencyKey: "tenant-42",
  concurrencyLimit: 2, // at most 2 running per tenant, across all workers
});

const [task] = await queue.claim({
  workerId: "mailer-1", // recorded as claimedBy; dead-worker requeue keys on it
  limit: 10,
  capabilities: ["smtp"],
  stepNames: ["send-email"],
  versions: ["2"],
});
if (task) {
  const claim = { taskId: task.id, claimToken: task.claimToken ?? "" };
  const settled = await queue.complete({ ...claim, result: { sent: true }, durationMs: 12 });
  if (!settled) console.log("claim lost: another worker owns the task now");
}

const { requeued, deadLettered } = await queue.requeueStuck({ mode: "stale", olderThanMs: 30_000 });
await queue.requeueStuck({ mode: "worker", workerId: "mailer-1" });
await queue.purge({ completedBefore: new Date(Date.now() - 86_400_000) });
console.log(requeued, deadLettered, await queue.get("missing-id"));
```

| Method                                                                                 | Semantics                                                                                                                                                                                                                |
| -------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `enqueue(params)`                                                                      | Idempotent on `(workflowId, stepName)` until the task is consumed. Carries `deps` / `dependsOn`, `timeoutMs`, `attempt`, `run`, `needs`, `priority`, `version`, `metadata` and the concurrency key.                      |
| `consume({ taskId })` / `consumeSettled({ workflowId, stepNames })`                    | Mark a settled task's outcome as taken (`consumedAt`), freeing its slot; `false` / not counted for a pending, running or already consumed task. Coordinator-side only.                                                   |
| `claim({ workerId, limit, capabilities?, stepNames?, versions? })`                     | Routing runs inside the claim (SQL `WHERE`, Lua, or in-process). Each claimed task is `running`, has a fresh `claimToken`, `claimedBy = workerId` and `deliveries + 1`. Tasks whose concurrency key is full are skipped. |
| `heartbeat` / `complete` / `fail`                                                      | Fenced by `claimToken`, atomically; return `false` when the claim is no longer current. `complete` records the result (and `stepMetadata`), `fail` the message and the error's `errorTag`.                               |
| `release({ taskId, claimToken })`                                                      | Back to `pending` in place, no delivery counted, concurrency slot freed.                                                                                                                                                 |
| `requeueStuck({ mode: "worker", workerId } \| { mode: "stale", olderThanMs }, lease?)` | Returns `{ requeued, deadLettered }`. With a `lease`, the sweep rejects with `StaleLeaseError` (and changes nothing) unless the lease is still current, checked in the same transaction or script.                       |
| `get(taskId)` / `purge({ completedBefore })` / `metrics({ since })`                    | Read one task (claim, settled outcome, dead-letter fields) — how the coordinator learns an outcome; delete terminal tasks; windowed counts and latency.                                                                  |

Implementations: `InMemoryStepQueue`, `PgStepQueue` (`@promin/postgres`),
`RedisStepQueue` (`@promin/redis`), `SqliteStepQueue` (`@promin/sqlite`) and
`RemoteStepQueue` (`@promin/workflow-remote`, the worker subset over HTTP).
The in-memory, Postgres, Redis and SQLite queues run `stepQueueTestSuite`
from `@promin/workflow/testing`.

### Rate-limit and concurrency groups, with fairness

A step opts into a named group, shared by every step and workflow that names it
(an LLM provider key, a vendor API). The queue enforces it across all workers,
in the claim itself:

```typescript
workflow<{ tenantId: string }>({ name: "summarize" })
  .step("call-llm", handler, {
    queue: {
      group: {
        name: "openai", // the shared key
        maxConcurrent: 4, // at most 4 tasks of the group running at once
        maxStarts: 60, // at most 60 claims ...
        windowMs: 60_000, // ... per sliding minute
        fairnessKey: (ctx) => (ctx.input as { tenantId: string }).tenantId,
      },
    },
  })
  .build();
```

`workflow({ queue: { group } })` gives every step a default group (its
`fairnessKey` takes the workflow input); a step's own `queue.group` wins. A
step-level `queue` with only a `group` leaves the workflow's
`concurrencyLimit` in force. `maxStarts` and `windowMs` go together; limits are
positive integers; a group with no limits only schedules fairly.

- **Deferred, not failed.** A task its group holds back stays `pending`: no
  delivery, no retry attempt, no `StepWaitTimeoutError` clock reset (the wait
  counts toward `stepWaitTimeoutMs`). It is claimed when the group has room.
- **Visible.** `getStatus().waitingOn` lists it as `&#123; kind: "step-queue", groupName,
reason: "concurrency" | "rate", until? &#125;` (`until` = when the rate window frees a
  slot), and the tracer reports `stepThrottled` / `stepThrottleEnd` (and the
  OpenTelemetry adapter an event and a span). The waits come from
  `StepQueue.throttled({ workflowId })`, computed from current queue state, so any
  process sharing the queue answers; Zorya's run detail derives waits from stored
  rows only and does not show them.
- **Fair.** Among the pending tasks of a group, claim order is priority first,
  then round-robin across `fairnessKey`s (a key's n-th queued task ranks behind
  every other key's n-th) counting what a key already has running, then age. One
  tenant with a thousand queued tasks gets one slot per round, and a key already
  using the group yields to one that is not. Tasks without a key keep plain
  priority / FIFO order. Round-robin only: there are no per-key weights.
- **Start counting.** A start is a claim. `release()` gives its start back, as does a
  `requeueStuck` that puts the task back for another delivery (a dead-lettered task
  keeps its start). Finished tasks count until they leave the window, so `purge` only
  tasks older than the longest `windowMs`.
- **Limits come from the task.** Each task is admitted against the limits it was
  enqueued with; tasks of one group should agree on them.
- **A throttled group never blocks the others.** Claim skips held-back groups
  without spending candidate slots on them, so ungrouped tasks and other groups
  behind a throttled backlog still claim.
- `RemoteStepQueue` workers get all of this through the server-side claim;
  `throttled` is coordinator-side (not on the worker wire).

## Workers

`createWorker(config)` returns a `WorkflowWorker` (`start()`, `stop()`,
`workerId`).

- **Claim loop.** Claims up to `concurrency` tasks per poll
  (`pollIntervalMs`). When a claim fills every free slot, each settling task
  wakes the loop to claim again at once. A failing claim is reported to
  `onError({ phase: "claim" })` and retried with capped exponential backoff
  (`maxErrorBackoffMs`, default 30 s); it never ends the loop.
- **Handler context — the inline one.** `ctx.input` is the workflow input.
  `ctx.prev` is the result of the step's first declared dependency (the input
  for a root step) and `ctx.deps` the results of its declared dependencies
  only, by name — the `prev` and `deps` the inline body gets (a
  `.parallel()` join gets its branches as `"<block>.<label>"`). Only
  those results travel on the task. `ctx.attempt` is the runner's attempt
  number; `ctx.workflowId`, `ctx.stepName` and `ctx.signal` complete it.
- **One attempt, then settle.** Each task is one attempt: the handler runs
  through the middleware, bounded by the task's `timeoutMs`, and the worker
  settles the task — `complete` with the value, or `fail` with the message
  and the error's `_tag`. That is all it writes; it needs no storage.
- **Heartbeats and lease loss.** Each running task is heartbeated every
  `heartbeatIntervalMs` (default 5 s). A heartbeat that returns `false` aborts
  `ctx.signal` with `TaskLeaseLostError`, stops heartbeating, fires
  `hooks.onLeaseLost` and skips settling the task. A heartbeat that throws
  is only reported (`phase: "heartbeat"`); the next one may succeed.
- **Heartbeat details.** A handler may call `ctx.heartbeat(details)` with
  JSON-compatible progress (a cursor, a page token). The latest value rides
  the next lease heartbeat (so it is sent at most every `heartbeatIntervalMs`
  and a crash loses at most that much progress) and is stored with the task
  atomically with the lease extension (`StepQueue.heartbeat({ details })`;
  `null` clears, no `details` keeps). When the task is redelivered — its
  lease lapsed, its worker was declared dead, or it was released — the next
  attempt reads them as `ctx.lastHeartbeatDetails` (`undefined` on a first
  delivery) and resumes from there. A heartbeat that finds the claim gone
  stores nothing, so a stalled worker cannot overwrite the new holder's
  progress. A retry of the step after a failure is a new task and starts
  without details; steps run inline by the runner (no queue) have no lease
  to keep them with.
- **Graceful stop.** `stop()` stops claiming and waits for running tasks.
  `stop({ timeoutMs })` waits at most that long, then `release()`s the
  unfinished tasks (another worker claims them at once) and aborts their
  handlers with `WorkerStoppingError`; their outcomes are dropped.
- **Errors never crash the process.** Settle, hook, release and task errors
  are reported through `onError` (`phase`: `commit`, `hook`, `release`,
  `task`).
- `taskFilter` is an extra post-claim check; rejected tasks are released.
  Prefer `capabilities`, the registry and `supportedVersions`, which route
  inside the claim.

```typescript
import {
  createWorker,
  InMemoryStepQueue,
  loggingMiddleware,
  MapStepRegistry,
  timeoutMiddleware,
  type WorkerMiddleware,
} from "@promin/workflow/distributed";

declare function fetchReport(url: string, signal: AbortSignal): Promise<string>;

const registry = new MapStepRegistry();
registry.register({
  stepName: "fetch-report",
  // ctx.signal aborts on the step's timeoutMs, lease loss and stop.
  handler: (ctx) => fetchReport(String(ctx.input), ctx.signal),
});

const tracing: WorkerMiddleware = async ({ task, ctx, next }) => {
  const started = performance.now();
  try {
    return await next(ctx);
  } finally {
    console.log(task.stepName, performance.now() - started);
  }
};

const worker = createWorker({
  stepQueue: new InMemoryStepQueue(),
  registry,
  middleware: [timeoutMiddleware({ ms: 30_000 }), loggingMiddleware(), tracing],
  hooks: { onLeaseLost: (task) => console.warn("lost", task.id) },
  onError: (event) => console.error(event.phase, event.error),
});

process.on("SIGTERM", () => {
  void worker.stop({ timeoutMs: 15_000 }).then(() => process.exit(0));
});
```

Hooks (`beforeStep`, `afterStep`, `onError`, `onLeaseLost`) observe;
middleware (`timeoutMiddleware`, `retryMiddleware`, `loggingMiddleware`,
`metricsMiddleware`, your own) wraps the handler inside one attempt and may
change that attempt's outcome. The step's own `retry`, `timeoutMs` and
`onFailure` come from its definition (see
[What runs where](#what-runs-where)).

## The coordinator

`createDistributedWorkflowRunner(config)` returns a `DistributedWorkflowRunner`:
a `WorkflowRunner` (`run`, `runSafe`, `start`, `handle`, `resume`,
`subscribe`, `getStatus`, `recover`) plus `submit`, `waitForResult`,
`startLoop` and `stopLoop`.

- **Many coordinators.** Any instance can `run` / `submit` a workflow; the
  run lock decides who drives it. `run()` on a run another instance drives,
  and `waitForResult()` through suspensions, are settled by one shared result
  poller (`resultPollIntervalMs`).
- **Leader election.** Only the leader runs the background sweep. The default
  `SingleLeader` always wins (one coordinator). With several, pass a
  `LeaseLeaderElection` over a `LeaderLeaseStore` with key
  `coordinatorLeaderKey({ namespace })`; its lease **fences the sweep's queue
  writes** (`requeueStuck({ lease })`), so an instance that lost leadership
  while paused cannot requeue anything. A stale lease makes the leader stand
  down; `stopLoop()` releases it.
- **Dead workers.** Every `pollIntervalMs` the leader requeues tasks of
  workers the `workerRegistry` reports dead (no heartbeat for
  `workerTimeoutMs`) and tasks with no activity for `workerTimeoutMs`.
- **Orphan-only recovery.** On becoming leader, and then every
  `recoveryIntervalMs` (default 60 s), the leader adopts runs nobody drives:
  `pending`, `running` or `compensating` runs whose lock is free or expired
  and that have not been updated for `orphanGraceMs`. It prefers the
  definition from `registry`, else rebuilds a stub from the DAG stored with
  the run (`buildStubWorkflow`), whose sleep / signal steps can only resume.
  Suspended runs are never adopted — the scanners resume them when due.
  A pass adopts at most `maxAdoptionsPerSweep` runs (default 500); the next
  pass, one poll later, continues after the last run adopted, so a backlog of
  orphans is adopted in bounded steps instead of starting every run at once.
- **Retention.** With `retention` set, the leader also sweeps ended runs and
  old step-queue tasks every `retention.intervalMs` (default 1 h), in the
  background with its own time budget, so a long sweep never delays the
  dead-worker requeue. See "Retention" in the durable README.
- **Errors.** A failing sweep, adoption or storage check is reported to
  `onError({ source })` and backed off; nothing there stops the coordinator.

```typescript
import { InMemoryWorkflowStorage } from "@promin/workflow";
import {
  coordinatorLeaderKey,
  createDistributedWorkflowRunner,
  InMemoryStepQueue,
  InMemoryWorkerRegistry,
} from "@promin/workflow/distributed";
import { InMemoryLeaderLeases, LeaseLeaderElection } from "@promin/workflow/scheduler";

const leases = new InMemoryLeaderLeases(); // PgLeaderLeaseStore / RedisLeaderLeaseStore / SqliteLeaderLeaseStore in production
const coordinator = createDistributedWorkflowRunner({
  storage: new InMemoryWorkflowStorage(),
  stepQueue: new InMemoryStepQueue({ leaderLeases: leases }),
  workerRegistry: new InMemoryWorkerRegistry(),
  leaderElection: new LeaseLeaderElection({
    store: leases,
    key: coordinatorLeaderKey({ namespace: "prod" }),
    instanceId: "coordinator-a",
    ttlMs: 10_000,
  }),
  pollIntervalMs: 1_000,
  workerTimeoutMs: 30_000,
  stepWaitTimeoutMs: 6 * 60 * 60 * 1000,
  onError: (event) => console.error(event.source, event.error),
});
void coordinator.startLoop();
```

## Scanners

`createSleepScanner` resumes runs whose sleep (or signal deadline) is due;
`createSignalScanner` resumes runs whose awaited signal has been delivered.
They query storage with keyset paging (`listDueTimers`,
`listSignalWakeups`: `pageSize` rows per read after an id cursor, so a scan
of 100 000 due runs is a thousand bounded reads, never one big one), end a
sweep after `maxRunsPerSweep` runs (default 1000) and continue the backlog in
the next sweep from where it stopped, resume with bounded concurrency
(`resumeConcurrency`, default 10), skip runs they are already resuming,
report a workflow name and version `resolveWorkflow` doesn't know once, and
back off on storage errors. `resolveWorkflow({ workflowName, version })`
gets the version the run was created with: return that version's definition
(or one carrying it in `previousVersions`), never the newest one. With several instances, gate each scanner with a
`LeaseLeaderElection` on `scannerLeaderKey({ scanner: "sleep" | "signal", namespace })`;
without one every instance scans (safe — the run lock admits one driver —
but wasteful).

```typescript
import { createWorkflowRunner, InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import { createSignalScanner, createSleepScanner } from "@promin/workflow/distributed";
import { succeed } from "@spilne/perfect-core";

const storage = new InMemoryWorkflowStorage();
const runner = createWorkflowRunner({ storage });
const reminder = workflow<{ userId: string }>({ name: "reminder" })
  .sleep("wait", 3_600_000)
  .step("remind", ({ input }) => succeed(input.userId))
  .build();
const definitions = new Map([[reminder.name, reminder]]);

const sleeps = createSleepScanner({
  storage,
  runner,
  resolveWorkflow: ({ workflowName }) => definitions.get(workflowName),
  scanIntervalMs: 5_000,
});
const signals = createSignalScanner({
  storage,
  runner,
  resolveWorkflow: ({ workflowName }) => definitions.get(workflowName),
});
void sleeps.start();
void signals.start();
// on shutdown:
await Promise.all([sleeps.stop(), signals.stop()]);
```

The signal scanner is also what wakes a parent parked on a child workflow:
the child's end is delivered as a reserved signal (see
[child wake-up](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/README.md#subworkflows-and-child-wake-up)).

**Wake mode.** A process that doesn't host the workflow code (a server whose
workers drive runs) passes `wake` instead of `runner` + `resolveWorkflow`:
each due run — with its stored `version` — is handed to `wake(run)`, which
typically enqueues it on a `WorkflowStartQueue` for a worker that hosts that
version. A journaled signal wait's entry is still completed first. A run
stays due until its driver resumes it, so later scans hand it over again:
`wake` must be idempotent per `workflowId` (the start queue is).

```typescript
import { InMemoryWorkflowStorage } from "@promin/workflow";
import { createSleepScanner, InMemoryWorkflowStartQueue } from "@promin/workflow/distributed";

const starts = new InMemoryWorkflowStartQueue();
const wakeups = createSleepScanner({
  storage: new InMemoryWorkflowStorage(),
  wake: async (run) => {
    await starts.enqueue({ ...run }); // one record per run: re-scans change nothing
  },
});
void wakeups.start();
```

## Wakeups

Every loop above polls. Pass a `Wakeups` (`wakeups` on `createWorker`,
`createDistributedWorkflowRunner` and `createSignalScanner`; on the queue and
storage that raise the events) and a wake cuts the current wait short: a task
enqueued, released or requeued wakes workers (`"steps"`), a task settling wakes
the coordinator waiting on that task (`"results"`, keyed by task id), a signal
delivery wakes the signal scanner (`"signals"`). Wakes are hints that may be
lost, late or repeated, and senders never fail on them, so polling stays the
correctness path and the intervals stay your worst-case latency.
`InMemoryWakeups` works within one process (`new InMemoryStepQueue({ wakeups })`);
`PgWakeups` in `@promin/postgres` uses LISTEN/NOTIFY across processes. Another
store implements the two-method `Wakeups` interface (`notify`, `onWake`) and
calls `notifyQuietly` where it makes work; the loops need no change.

## Time

Workers, the coordinator, its step waits and result poller, the scanners,
the worker registry, the start queue and every poll loop run on the
injected `clock` (`WallClock`). Tests pass one `FakeWallClock` to all of
them and drive heartbeats, stale sweeps and scans with `clock.advance(ms)`,
waiting on `clock.pendingCount()` or an observable condition before each
advance — never on a fixed real-time sleep.

## Also here

- `InMemoryWorkerRegistry` (and the Postgres / SQLite / remote registries):
  worker rows with heartbeats, `detectDead`, `gc`.
- Workflow advertisements (`InMemoryWorkflowAdvertisementRegistry` and its
  Postgres / SQLite versions): workers advertise the workflows and versions
  they host and re-advertise periodically; an advertisement not refreshed
  within `ttlMs` (default 60 s) drops out of `list` / `distinct`, and
  `prune()` deletes it. Postgres stamps and expires on the database clock.
- The start queue (`InMemoryWorkflowStartQueue`, `PgWorkflowStartQueue`,
  `SqliteWorkflowStartQueue`) for worker-driven runs: a worker that hosts a
  workflow claims a start and drives the whole run with
  `createWorkflowRunner`. One record per run — `enqueue` of a run already
  queued returns `{ created: false }`, so wake-ups, recovery sweeps and
  retried triggers are idempotent; an enqueue that lands while a worker
  holds the start marks it `requeued`, and that claim's `complete` puts
  it back to pending instead of removing it, so a wake-up or resume during
  a drive is never lost. Claims filter by name and version inside the claim
  (a start of version `v` only goes to a worker listing `v`, or listing no
  versions) and carry a `claimToken`; `heartbeat`, `complete` and
  `release({ delayMs })` are fenced by it. A `claimId` makes a claim call
  idempotent: a resend gets the starts it claimed. A claim not heartbeated
  within `reclaimAfterMs` (default 120 s — the runner's default lock
  lease) goes back to pending; Postgres stamps and expires claims on the
  database clock. Complete a start only once its run has ended or
  suspended; release it when the run stopped short (its lock is held
  elsewhere, the worker is stopping). A start names the run, not its input:
  the worker drives it with `run({ useStoredInput: true })`, which reads
  the input stored on the run, so a large input is kept and sent once.
  `list({ limit })` returns the oldest `limit` records (default 100).
  `enqueue` answers `claimable: true` only when it left a start claimable
  now that was not before (a new record, or a delay it cleared) — the cue
  for telling workers.
- `StepQueueExecutor` / `RoutingStepExecutor`: queue-backed steps from an
  in-process runner.

<!-- @end -->
