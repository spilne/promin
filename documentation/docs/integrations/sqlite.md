---
title: SQLite
description: "SQLite backends for workflows: workflow storage, step queue, scheduler storage and leases, registries."
---

<!-- @embed packages/sqlite/README.md -->

# @promin/sqlite

SQLite backends for `@promin/workflow` — workflow storage, step queue, scheduler storage and leader leases, worker registry, workflow advertisements and the start queue — plus agent and eval stores and a few local primitives (`SqliteQueue`, `SqliteRateLimiter`, `SqliteThrottle`). For single-node services, desktop and edge apps, CLIs and tests: one file, no server.

Every store takes a `SqliteDatabase`: any driver with `run`, `query(...).get/all/run` and `transaction`. `bun:sqlite`'s `Database` satisfies it as is. Stores are built with `Store.make({ db, ... })`, which creates their tables in their final shape (`CREATE TABLE IF NOT EXISTS`); there are no migrations.

```typescript
import { Database } from "bun:sqlite";
import { createWorkflowRunner, workflow } from "@promin/workflow";
import { SqliteWorkflowStorage } from "@promin/sqlite";
import { succeed } from "@spilne/perfect-core";

const db = new Database("workflows.db");
db.run("PRAGMA journal_mode = WAL");

const storage = SqliteWorkflowStorage.make({ db });
const runner = createWorkflowRunner({ storage });

const hello = workflow<{ name: string }>({ name: "hello" })
  .step("greet", ({ input }) => succeed(`hello ${input.name}`))
  .build();

await runner.run({ workflow: hello, workflowId: "hello-1", input: { name: "ada" } });
```

## What it implements

| `@promin/workflow` contract     | Class                                 |
| ------------------------------- | ------------------------------------- |
| `WorkflowStorage`               | `SqliteWorkflowStorage`               |
| `StepQueue`                     | `SqliteStepQueue`                     |
| `SchedulerStorage`              | `SqliteSchedulerStorage`              |
| `LeaderLeaseStore`              | `SqliteLeaderLeaseStore`              |
| `WorkerRegistry`                | `SqliteWorkerRegistry`                |
| `NamespaceRegistry`             | `SqliteNamespaceRegistry`             |
| `WorkflowAdvertisementRegistry` | `SqliteWorkflowAdvertisementRegistry` |
| `WorkflowStartQueue`            | `SqliteWorkflowStartQueue`            |

There is no SQLite state-machine storage or version registry; use the
in-memory ones or Postgres / Redis.

| Entrypoint             | What                                                           |
| ---------------------- | -------------------------------------------------------------- |
| `@promin/sqlite`       | workflow stores and the local primitives                       |
| `@promin/sqlite/agent` | agent stores (needs `@promin/agent`)                           |
| `@promin/sqlite/evals` | eval run/dataset stores and registries (needs `@promin/evals`) |

```sh
bun add @promin/sqlite @promin/workflow                 # workflow storage only
bun add @promin/sqlite @promin/agent                    # + @promin/sqlite/agent
bun add @promin/sqlite @promin/agent @promin/evals      # + @promin/sqlite/evals
```

`@promin/agent` and `@promin/evals` are optional peer dependencies: the
package root never loads them, so a workflow-only install stays free of the
agent and eval stacks.

Agent stores (`@promin/agent` contracts, from `@promin/sqlite/agent`) include `SqliteMemoryStore`
(`appendMessages` takes an `idempotencyKey`, so a re-run thread turn never
duplicates history) and `SqlitePendingApprovalStore`, the durable index of
tool-call approvals thread turns are suspended on, keyed by
(namespace, thread, tool call), with the decision and approver recorded on
the row.

Workflow storage capabilities: `journal`, `stepAttempts`, `stepCheckpoint`, `stepProgress`
(a `step_progress` column, added to older tables on open),
`compensationLedger`, `resetSteps`, `summaries`, `countWorkflows`,
`cancelStale` (one-statement stale termination for `recover()`),
`dueTimers`, `signalWakeups` and `orphanedRuns`. Not supported: `tripwire`
(a `.tripwire()` step fails with `TripwireStorageMissingError`) and the push
event capabilities (`runEvents`, `stepStartedEvents`; the runner polls).

## Notes

- **Atomicity.** Every fenced write checks the fence token inside the
  write's transaction; batches, `startFreshRun`, `checkpointStep` and purge
  are one transaction each. Fence tokens come from one shared counter row, so
  two storage instances on the same file never hand out the same token.
- **Clock.** Lock, lease and claim expiry are computed from the injected
  `clock` (`WallClock`, default `SystemWallClock`), not from SQLite's clock.
  Processes sharing a file must share a host clock (they do, on one machine).
- **Concurrency.** SQLite serializes writers. Use WAL mode and keep each
  process to one connection; several processes on one file coordinate through
  SQLite's file locks, but there is no network distribution.
- **Step queue.** `claim` runs in one transaction with routing (step names,
  versions, capabilities) applied before the claim, concurrency keys, step
  groups (rate limit, concurrency and fair claim order; the five `group_*` /
  `fairness_key` columns are added to older tables on open),
  `claimedBy`, deliveries and dead-lettering — the full contract from
  [Distributed execution](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/distributed/README.md#step-queue-contract-v2).
  A claim reads the head of each open lane (plain tasks, one lane per
  concurrency key, one per step group fairness key; the generated `lane`
  column and its partial indexes are added to older tables on open, so it
  needs SQLite 3.31 or later) and merges them in claim order. A key or group
  that is full is not read at all, so claim cost follows the number of open
  lanes, never the throttled backlog or the settled history. Tasks of one
  group or concurrency key are assumed to carry the same limits.
  `SqliteStepQueue` has no lease store, so `requeueStuck({ lease })` is not
  fenced by the lease.
- **Scheduler.** Leases live in `<prefix>_leases` with a single-statement
  compare-and-set on the injected clock; the epoch check runs inside the
  `commitPoll` transaction.

```typescript
import { Database } from "bun:sqlite";
import { SqliteSchedulerStorage, SqliteStepQueue } from "@promin/sqlite";
import { DurableScheduler } from "@promin/workflow/scheduler";

const db = new Database("app.db");
const stepQueue = SqliteStepQueue.make({ db, maxDeliveries: 5 });
const scheduler = new DurableScheduler({ storage: SqliteSchedulerStorage.make({ db }) });
await scheduler.register({ id: "hourly", cron: "0 * * * *" });
console.log(await stepQueue.metrics({ since: new Date(0) }));
```

<!-- @end -->
