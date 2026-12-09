---
title: Durability contract
description: "Crash semantics with evidence: what promin guarantees when a process dies, stalls or is redeployed, a chaos run, benchmarks per storage backend and database sizing."
---

<!-- @embed packages/workflow/durability.md -->

# Durability contract

What promin guarantees when a process dies, stalls, is redeployed or is
simply not running, and what it does not. Every statement links to the code
that implements it and the tests that check it. Measured evidence (a chaos
run that kills a worker and the server, benchmarks per storage backend, and
database growth per run) is published on the documentation site's
_Durability contract_ page, from
[`benchmarks/durability/results/`](https://github.com/spilne/promin/blob/main/benchmarks/durability/results).

Terms: a **run** is one execution of a workflow under a `workflowId`. Its
**driver** is the process executing it (an in-process `WorkflowRunner`, a
`ZoryaWorker`, or a coordinator dispatching steps to queue workers). A
**step** is a node of the workflow DAG; a **journaled activity** is one
`ctx.activity(...)` call inside a `.journaled()` step. **Checkpointing** a
step means writing its outcome to storage.

## Summary

| Failure                                   | Guaranteed                                                                                                                                                            | Not guaranteed                                                                                                                                                  |
| ----------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Process dies mid-step                     | Checkpointed steps never run again; the run resumes from the first unfinished step once its lock lease expires and something re-drives it.                            | The interrupted step's body runs again (at-least-once). Nothing re-drives the run unless recovery, a scanner or Zorya is running.                               |
| Driver stalls past its lease              | Every storage write it makes after losing the lock is rejected (`FenceTokenMismatchError`); storage holds the new driver's outcome only.                              | Its step body keeps running and its external side effects happen. Fencing rejects writes; it cannot stop code.                                                  |
| Crash inside a journaled activity         | A completed activity is never re-run. An interrupted one is re-run only if marked `idempotent`; otherwise the step fails with `AmbiguousActivityOutcome`.             | That an interrupted, non-idempotent activity did or did not take effect. An operator (or the agent's model) has to check.                                       |
| Agent process dies mid-turn               | Finished model and tool calls replay from the journal. An interrupted model call is re-sent. An interrupted non-idempotent tool is reported to the model, not re-run. | That a re-sent model call is not billed twice. The outcome of the interrupted non-idempotent tool.                                                              |
| Scheduler down across several occurrences | When it is back, the newest `max(1, maxCatchUp)` missed occurrences fire, oldest first. Redelivered ticks keep their `tickNumber`, so tick-derived run ids dedupe.    | That older missed occurrences fire (they are skipped; `backfill` replays a range). Exactly-once delivery of a tick.                                             |
| Deploy with runs in flight                | A run resumes on the definition of the version it was created with, or fails loudly (`WorkflowVersionMismatchError`). Workers only claim versions they host.          | Replay of a journaled body whose activities changed shape (`JournalNonDeterminismError`). That a worker still hosts an old version: its runs wait in the queue. |
| Run suspended on a sleep, signal or child | The wake time, signal deadline and delivered signals are stored; any process can resume the run.                                                                      | That anything resumes it: run the sleep and signal scanners (Zorya runs them for you).                                                                          |
| Retention                                 | Only ended runs past their policy are deleted, each exactly once, with everything stored for them; running and suspended runs are never touched.                      | Any deletion without a configured policy: runs are kept forever by default.                                                                                     |

The rest of this page states each row precisely.

## Durability is the storage's durability

Promin writes every checkpoint, journal entry and lock through
`WorkflowStorage`, and its guarantees hold for what the storage keeps:

- `InMemoryWorkflowStorage` loses everything when the process exits. It is
  for tests and single-process tools.
- Postgres keeps an acknowledged write when the server crashes, with the
  default `fsync = on` and `synchronous_commit = on`.
- Redis keeps writes across a crash only with AOF persistence
  (`appendonly yes`, `appendfsync everysec` loses at most about a second).
  The default RDB snapshots can lose every write since the last snapshot.
- SQLite in WAL mode with `synchronous = NORMAL` never corrupts the file
  and survives an application crash, but a power loss or OS crash can lose
  the last transactions; use `synchronous = FULL` when that matters.

A write the storage lost is, to promin, a write that never happened: the
step it belonged to runs again on recovery.

## Process death mid-step

A step's outcome is written once its body settles: the result (or failure),
its attempt rows and a read of the run's status, in one call where the
storage supports `checkpointStep`
([`runner/step-checkpoint.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/runner/step-checkpoint.ts)).
Until that write lands, storage has no record that the body ran.

- **What resumes.** A re-driven run loads its stored steps and skips every
  completed one; the step whose outcome was not written runs again from the
  start. Steps of a parallel wave settle and checkpoint independently, so a
  crash re-runs only the branches that had not written their outcome.
- **When it can resume.** A run is driven under a lease lock
  (`lock: { durationMs, heartbeatIntervalMs }`, default 120 s / 30 s,
  [`runner/orchestrate.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/runner/orchestrate.ts),
  [`with-lock.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/with-lock.ts)). A dead driver stops
  heartbeating, and another driver can take the run once the lease expires.
- **Who resumes it.** Nothing, unless something is running that looks for
  orphans: `runner.recover(RecoveryStrategy...resumeRecent())` at startup
  ([`runner/recovery.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/runner/recovery.ts)), the
  distributed coordinator's orphan adoption (runs not updated for
  `orphanGraceMs`), or Zorya (an in-process `LocalWorkflows` recovery loop,
  or `QueuedWorkflows` re-queueing the run's start for a worker; a start
  whose worker stops heartbeating is reclaimable after `reclaimAfterMs`,
  default 120 s). Re-running the same `workflowId` yourself also resumes it.
- **Storage outages.** Checkpoint and terminal writes are retried 3 times
  (250 ms base backoff). If the write still fails, the run stops with
  `CheckpointError` as it stands: no compensation, no `failWorkflow`, no
  workflow retry. Recovery re-drives it later and the unsaved step runs
  again.
- **Step attempt rows record settled attempts.** An attempt interrupted by a
  crash writes no attempt row, so attempt history cannot show a re-execution
  that a crash caused. Count side effects in the step body if you need that
  (the chaos run below does).

Tests: [`runner/tests/storage-failures.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/runner/tests/storage-failures.test.ts)
("a checkpoint write that keeps failing": the unsaved step runs again once
storage recovers), [`runner/tests/recovery.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/runner/tests/recovery.test.ts)
("resumes 10k runs with at most `concurrent` in flight, each exactly once"),
and across real processes on Postgres,
[`zorya/e2e/worker-runs.e2e.ts`](https://github.com/spilne/promin/blob/main/packages/zorya/e2e/worker-runs.e2e.ts) ("a worker
killed mid-run: another worker resumes the run and completes it", "Zorya
killed and restarted mid-run: the worker's writes ride it out").

## A stalled driver loses its lease: fencing

`tryLock` returns a fence token that increases with every new holder, and
every write a driver makes carries it
([`storage/fencing.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/storage/fencing.ts), [Storage →
Fencing](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/storage/README.md#fencing)). The backend checks
the token in the same operation as the write: one SQL statement or
transaction holding the lock row (Postgres, against the server's `NOW()`),
one Lua script (Redis), one transaction (SQLite), one synchronous step
(in-memory). The check passes only while the token is the current one **and
its lease has not expired**, whether or not another driver took the run
yet.

- **Guaranteed.** A driver that paused (GC, a partition, a laptop lid) past
  its lease cannot save a step result, append a journal entry, complete,
  fail or suspend the run, or extend its lock: each write is rejected with
  `FenceTokenMismatchError` and changes nothing, and the runner stops with
  `WorkflowLockLostError` at its next wave. The new driver's outcome is the
  one storage holds. `lock.maxHoldMs` bounds how long one driver may hold a
  run, so even a handler that never settles eventually lets the lease lapse.
- **Not guaranteed.** The stale driver's code keeps running until it
  notices, and anything it does outside storage (an HTTP call, an email, a
  payment) happens. Make step bodies idempotent: derive an idempotency key
  from `workflowId` + step name, upsert, or check before writing.
- **Queue workers are fenced twice.** A distributed worker writes no
  storage; it settles its queue task with a claim token the queue checks
  atomically, and the coordinator writes the step row from the settled task
  under its own run lock
  ([Distributed → Delivery guarantees](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/distributed/README.md#delivery-guarantees)).
- **Zorya workers** drive runs against the server's storage over
  `/rpc/storage`; every write carries the run lock's token and is checked by
  the server's storage the same way.
- Unfenced writes exist on purpose: operator actions, signal delivery and
  the scanners write without a token.

Tests: [`zombie-worker-test-suite.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/zombie-worker-test-suite.ts)
("a stalled step cannot save its result or end the run once another worker
took the run", "a stalled journaled activity cannot record its result once
another worker took the run"), run against every backend:
[in-memory](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/tests/zombie-worker.test.ts),
[Postgres](https://github.com/spilne/promin/blob/main/packages/postgres/src/lib/tests/zombie-worker.test.ts),
[Redis](https://github.com/spilne/promin/blob/main/packages/redis/src/lib/tests/zombie-worker.test.ts),
[SQLite](https://github.com/spilne/promin/blob/main/packages/sqlite/src/lib/tests/zombie-worker.test.ts);
[`runner/tests/storage-failures.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/runner/tests/storage-failures.test.ts)
("lost lock").

## The exact cases where a step body runs twice

Steps are **at-least-once**. A plain step body (and each `mapOver` element)
runs more than once when:

1. **The driver dies after the body ran and before its outcome was
   checkpointed.** The next driver runs it again.
2. **A checkpoint write keeps failing** (`CheckpointError`). The run stops;
   when it is re-driven the step runs again.
3. **The driver loses its lock while the body runs** (stall past the lease,
   failed heartbeats for a whole lease, `lock.maxHoldMs` reached). The new
   driver runs the step while the old body may still be running.
4. **A step attempt times out** (`timeoutMs`, `defaultStepTimeoutMs`). The
   attempt's `ctx.signal` aborts and the step fails with `StepTimeoutError`,
   but a Promise body that ignores the signal keeps running in the
   background; with `retry`, the next attempt can run alongside it.
5. **On purpose:** a step `retry`, a workflow-level `retry`, `force: true`
   on an ended run, or `runner.resume({ fromStep })`.

When steps are dispatched to queue workers, additionally
([Distributed → Delivery guarantees](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/distributed/README.md#delivery-guarantees)):

6. **A worker crashes, stalls or is partitioned** after the body's side
   effect and before it settles the task; the coordinator requeues the task
   after `workerTimeoutMs` and another worker runs it.
7. **The worker's `complete()` / `fail()` call fails**; the task goes stale
   and is redelivered.
8. **`worker.stop({ timeoutMs })` gives unfinished tasks back**; another
   worker claims them while the first body is being aborted, not undone.
9. **The coordinator crashes after taking a settled outcome and before
   writing the step row**; the adopting coordinator dispatches the step
   again.
10. **A step wait times out while its task is still pending**
    (`stepWaitTimeoutMs`); the step fails, the task stays queued and may
    still run later.

A step body never runs twice because of a redelivered start, a scanner
waking a run twice, or two drivers racing for one run: the run lock admits
one driver, and a completed step is answered from storage.

Evidence: the chaos run on the documentation page kills a worker with
`SIGKILL` mid-run and counts, from a log each step body appends to when it
starts, the bodies that started twice. They are exactly the steps the killed
worker was executing.

## Journaled activities: at most once, or reported ambiguous

An activity writes a pending journal row, runs its function, then completes
the row with the result
([`journaled-ctx-activity.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/journaled-ctx-activity.ts)).
The pending write is fenced, so a driver that lost its lock never starts the
function.

- A **completed** activity returns its recorded value on every replay and
  never runs again (unless a compensation rolled it back and the step is
  retried).
- A **pending** row on replay means a driver died (or lost its lock) between
  starting the function and recording its result. The engine cannot know
  whether the side effect happened:
  - by default the step fails with `AmbiguousActivityOutcome`, carrying the
    workflow, step, activity name and index, for an operator to resolve;
    `retry`, `onFailure` and compensation do not act on it;
  - with `idempotent: true` the function runs again.
- An activity that **failed** past its own `retry` is journaled as a
  failure; once that failure escapes the step body, the attempt's recorded
  failures are discarded so the next step attempt runs them again.
- A replayed body must yield the same activities in the same order
  (`JournalNonDeterminismError` otherwise); `payloadHash: true` also checks
  their inputs.

Tests: [`tests/journaled-two-phase.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/tests/journaled-two-phase.test.ts)
("leaves a pending row and throws AmbiguousActivityOutcome on replay",
"re-runs the activity on replay and completes the pending row"),
[`tests/journaled-unwind-policy.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/tests/journaled-unwind-policy.test.ts)
("AmbiguousActivityOutcome halts without running compensations").

## Agent crash mid-turn

Every agent turn (`agentAction`, and every `LocalAgent` thread turn) is a
durable workflow whose side effects are journaled activities: the model
call of each step (`think-<n>`), each tool call
(`tool-<name>-<n>-<toolCallId>`), approvals, hooks and the transcript
appends ([`agent-action.ts`](https://github.com/spilne/promin/blob/main/packages/agent/src/lib/agent-action.ts),
[Engine contract](https://github.com/spilne/promin/blob/main/packages/agent/README.md#engine-contract)). When the turn is
recovered:

- **Finished model and tool calls replay** from the journal: the model is
  not asked again and the tool does not run again. Control flow reads only
  journaled values, so the replay takes the recorded path even if tools or
  approval policies changed meanwhile.
- **An interrupted model call is sent again.** Model calls are idempotent
  activities; you pay for the tokens twice.
- **An interrupted tool call is not re-run** unless the tool is
  `idempotent: true`. The model receives an error tool result instead:
  _"Tool outcome unknown: the process stopped while this tool was running,
  and the tool is not marked idempotent, so it was not run again. It may or
  may not have taken effect — check before retrying."_ The turn then
  continues normally. An `idempotent: true` tool runs again with the same
  `ctx.toolCallId`; pass it downstream as the idempotency key.
- **History is never lost or duplicated.** The user message and the turn's
  output are appended to the thread's `MemoryStore` with idempotency keys
  derived from the turn's workflow id, so a recovered turn (or a send
  retried with the same `turnKey`) writes each message once.
- Every other activity (hooks, approval bookkeeping) is idempotent and runs
  again if a crash interrupted it.

Tests: [`agent/src/lib/tests/agent-action-replay.test.ts`](https://github.com/spilne/promin/blob/main/packages/agent/src/lib/tests/agent-action-replay.test.ts)
("re-runs an LLM call interrupted by a crash and finishes the turn", "does
not re-run a non-idempotent tool; the model hears the outcome is unknown",
"re-runs an idempotent tool with the same toolCallId"),
[`agent/src/lib/agent/tests/local-agent-durable-turn.test.ts`](https://github.com/spilne/promin/blob/main/packages/agent/src/lib/agent/tests/local-agent-durable-turn.test.ts).

## Missed cron ticks

`DurableScheduler` (and Zorya's embedded scheduler loop) computes due ticks
from each schedule's stored fire state
([`scheduler/durable-scheduler.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/scheduler/durable-scheduler.ts)):

- **Catch-up after downtime.** The missed occurrences after the last fire
  are due, and the newest `max(1, maxCatchUp)` of them fire, oldest first —
  for cron, RRULE and interval schedules alike. `maxCatchUp` defaults to 0:
  only the most recent missed occurrence fires and **older ones are
  skipped**. A schedule that never fired fires once immediately.
- **Backfill.** `backfill({ scheduleId, from, to })` emits ticks for the
  cron or RRULE occurrences in `[from, to)` (not for interval schedules).
  Its ticks get new tick numbers after the current count, so a backfill over
  occurrences that already fired starts new runs for them.
- **At-least-once delivery.** A poll emits ticks first and commits the fire
  state only after the consumer pulled past them; a crash, an early stop or a
  failed commit redelivers the same ticks **with the same `tickNumber`**.
  Derive the run id from the tick (`scheduleTickRunId(tick)`,
  `<scheduleId>.<incarnation>.<tickNumber>`) and a redelivered tick finds
  the existing run instead of starting another. Zorya's scheduler does this,
  and commits a schedule only after every one of its ticks was dispatched.
- **Fenced leadership.** Only the holder of a leader lease polls, and its
  commit is fenced on the lease epoch (`StaleLeaseError`): a leader that
  paused past its lease may still emit the ticks it planned (the new leader
  redelivers them under the same numbers, so they dedupe), but it can never
  commit stale fire state, so tick numbers never skip or regress.
- Deleting and recreating a schedule starts a new `incarnation` with
  `tickNumber` 0, so its run ids never collide with the old ones.

Tests: [`scheduler/tests/durable-scheduler.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/scheduler/tests/durable-scheduler.test.ts)
("cron, rrule and interval all fire the newest maxCatchUp missed
occurrences", "maxCatchUp 0 fires only the most recent missed occurrence",
"a consumer that stops mid-batch loses nothing: unacknowledged ticks are
redelivered", "a failed commit is reported and its ticks are redelivered
with the same tickNumber"), [`scheduler/scheduler-storage-test-suite.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/scheduler/scheduler-storage-test-suite.ts)
("a stale lease can't commit — nothing is written — while the current lease
can", run against every scheduler backend).

## Deploys with runs in flight

A run stores the `version` of the definition that created it
([Versioning](https://github.com/spilne/promin/blob/main/packages/workflow/versioning.md)).

- **Strict (default).** Resuming a stored run with a definition of another
  version fails with `WorkflowVersionMismatchError`; nothing runs.
- **Drain.** `onVersionMismatch: "drain"` with `previousVersions: [v1]`, or a
  `WorkflowVersionRegistry` given to the runner, resumes each run on the
  definition of its stored version while new runs use the latest.
- **Patches.** `ctx.patched(name)` inside a journaled body branches on the
  running definition's `patches`, for small changes after an activity.
  Adding, removing, renaming or reordering activities or DAG steps changes
  the replay shape and needs a new version (`JournalNonDeterminismError`
  otherwise).
- **Workers.** Queue workers claim only tasks whose version is in their
  `supportedVersions`; Zorya workers advertise the (name, version) pairs
  they host and claim only those starts and wake-ups
  ([`distributed/workflow-start-queue.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/distributed/workflow-start-queue.ts)).
  A run whose version no live worker hosts is not failed: its start waits
  in the queue until a worker hosting that version claims it.
- Scanners resolve a due run by the version it was created with
  (`resolveWorkflow({ workflowName, version })`), never the newest one.

Tests: [`tests/workflow-version.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/tests/workflow-version.test.ts)
("throws WorkflowVersionMismatchError on version mismatch"),
[`tests/version-drain-compensation.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/tests/version-drain-compensation.test.ts),
[`zorya/e2e/worker-runs.e2e.ts`](https://github.com/spilne/promin/blob/main/packages/zorya/e2e/worker-runs.e2e.ts) ("a rolling
deploy: each run is driven by a worker hosting its version").

## Suspended runs: sleeps, signals and children

A run that sleeps, waits for a signal or waits for a child is suspended in
storage and holds no lock and no process
([Sleep and signals](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/README.md#sleep-and-signals)).

- The wake time and a signal's deadline are computed on the step's first
  execution and stored; resuming early never moves them. Signals are stored
  values (last delivery wins), so a signal delivered before the wait starts
  is not lost; events (`ctx.waitForEvent`) are buffered and deduplicated by
  event id.
- **Nothing resumes a suspended run by itself.** `createSleepScanner`
  (default scan every 10 s) resumes runs whose sleep or signal deadline is
  due, and `createSignalScanner` (every 5 s, cut short by `Wakeups` when
  configured) resumes runs whose signal arrived; a child's end wakes its
  parent through the signal scanner
  ([Scanners](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/distributed/README.md#scanners)). Zorya runs both
  (every 1 s for worker-driven runs, 2 s in-process) and hands due runs to a
  worker hosting their version. Without scanners, re-running the
  `workflowId` resumes it.
- A scanner that wakes a run twice is harmless: the run lock admits one
  driver and completed steps are not re-run. Their latency is the scan
  interval in the worst case.

Tests: [`distributed/tests/sleep-scanner.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/distributed/tests/sleep-scanner.test.ts),
[`distributed/tests/scanner-wake.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/distributed/tests/scanner-wake.test.ts),
[`tests/child-wake.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/tests/child-wake.test.ts),
[`zorya/e2e/worker-runs.e2e.ts`](https://github.com/spilne/promin/blob/main/packages/zorya/e2e/worker-runs.e2e.ts) ("sleeps,
signals and child workflows resume on workers").

## Retention

Runs, their steps, journals, signals, attempts and streams stay until
something deletes them; **nothing is deleted by default.**

- `RetentionSweeper` (or the distributed runner's `retention` option)
  applies per-class ages (`completed`, `failed`, `cancelled`), per-workflow
  overrides and `keepAtLeast`
  ([Retention](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/README.md#retention),
  [`retention-sweeper.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/retention-sweeper.ts)). It
  never deletes a run that has not ended, a cancelled run still owing its
  rollback, a child whose parent still runs, or a parent with a running
  child, and its guarded `purgeRuns` re-checks each run atomically, so any
  number of sweepers delete each run exactly once. In-memory, SQLite,
  Postgres and Redis storage support it.
- Zorya deletes ended runs older than `retention.maxAgeMs` when configured,
  in bounded batches, from one leader in a cluster.
- Redis storage can also expire completed runs natively
  (`retention.completedTtlMs`).
- Not swept: step-queue tasks unless the sweeper is given the queue and a
  `stepQueue` age, and the dead-letter sink (`workflow({ dlq })`), which is
  yours.

Tests: [`tests/retention-sweeper.test.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/tests/retention-sweeper.test.ts)
("never deletes a run that was resumed after it was listed", "several
sweepers over one storage delete every run exactly once"), and the
retention section of the storage conformance suite every backend runs
([`storage-test-suite.ts`](https://github.com/spilne/promin/blob/main/packages/workflow/src/lib/durable/storage-test-suite.ts)).

<!-- @end -->

## Evidence: chaos run

`bun run chaos:zorya` ([`packages/zorya/e2e/chaos.ts`](https://github.com/spilne/promin/blob/main/packages/zorya/e2e/chaos.ts))
starts Postgres in a testcontainer (or uses `DATABASE_URL`), one Zorya host
process and two worker processes, and triggers `N` runs (default 200) that
mix two-step runs with a slow second step, durable sleeps, signal waits and
parent runs with a sleeping child. Half-way through the triggers it kills
one worker with `SIGKILL`; at three quarters it kills the Zorya host with
`SIGKILL` and restarts it. It then waits for every run and checks that each
one completed with the result its input implies, that every step of every
run completed, and that no run was restarted from scratch. Each step body
appends a line to a log when it starts, so the run also counts the bodies
that started more than once: the at-least-once re-executions, all of them
steps the killed worker was executing. The machine-readable summary is
[`chaos.json`](https://github.com/spilne/promin/blob/main/benchmarks/durability/results/chaos.json);
`CHAOS_OUT=benchmarks/durability/results bun run chaos:zorya` regenerates
it and the table below.

<!-- @embed benchmarks/durability/results/chaos.md -->

Run 2026-12-09 with `bun run chaos:zorya` on Apple M2 Max (12 cores), Bun 1.4.4, PostgreSQL 17.11.

| | |
| --- | --- |
| Topology | 1 Zorya host (Postgres stores) + 2 worker processes, 20 runs in flight per worker |
| Runs started | 200 (50 two-step, 50 durable sleep, 50 signal wait, 50 parent + child) |
| Processes killed | worker chaos-w1 (SIGKILL after 101 triggers); zorya host (SIGKILL after 151 triggers) |
| Runs completed with the expected result | 200 / 200 |
| Lost runs (stuck or failed) | 0 |
| Runs restarted from scratch | 0 |
| Step bodies that ran more than once | 12 (in 12 runs) |
| Runs finished by the surviving worker after the kill | 26 |
| Consistency check | passed |
| Duration | 13.5 s |

<!-- @end -->

## Benchmarks

`bun run bench:durability` ([`benchmarks/durability/`](https://github.com/spilne/promin/tree/main/benchmarks/durability))
runs the same workflows through `createWorkflowRunner` on each storage
backend (in-memory, SQLite, and Postgres and Redis in testcontainers, so
Docker must be running), then the distributed-worker benchmark
(`bun run bench:zorya`), then the database sizing below. It writes
[`durability.json`](https://github.com/spilne/promin/blob/main/benchmarks/durability/results/durability.json)
with every percentile, the environment and the backend versions, and
renders the tables on this page. `--quick` takes smaller samples,
`--backends=memory,sqlite` skips Docker, `--no-workers` and `--no-sizing`
skip those parts.

Read the numbers as the cost the engine and the storage add per run: step
bodies do nothing, every write is a durable checkpoint, and Postgres and
Redis run in Docker on the same laptop (on macOS, Docker's virtualized disk
makes each Postgres commit's `fsync` expensive, which dominates its
latency). Signal and sleep resume measure delivering the signal and
re-driving the run in-process; a deployment that relies on the scanners adds
up to one scan interval, or less with `Wakeups`.

<!-- @embed benchmarks/durability/results/durability.md -->

Measured 2026-12-09 on commit `33dd92cd` with `bun run bench:durability`. These numbers describe one machine; compare runs on the same hardware, not across machines.

| Environment |  |
| --- | --- |
| CPU | Apple M2 Max, 12 cores, 96 GB RAM |
| OS | Darwin 23.6.0 (arm64) |
| Runtime | Bun 1.4.4 |
| Docker | 27.4.0 |
| memory | Bun 1.4.4: InMemoryWorkflowStorage, single process |
| sqlite | SQLite 3.43.2 (bun:sqlite): file on local disk, journal_mode=WAL, synchronous=NORMAL |
| postgres | PostgreSQL 17.11: postgres:17-alpine in Docker, default fsync/synchronous_commit, pool 20 |
| redis | Redis 7.4.12: redis:7-alpine in Docker, image defaults (RDB snapshots, no AOF), one connection |

Each latency scenario runs 300 workflows one after another (after 20 warm-up runs) through `createWorkflowRunner` in one process; step bodies do no work. Cells are p50 / p95 / p99 in milliseconds.

| Scenario | memory | sqlite | postgres | redis |
| --- | ---: | ---: | ---: | ---: |
| linear workflow, 3 steps: start to complete | 0.04 / 0.07 / 0.12 | 0.47 / 1.60 / 5.30 | 11.8 / 15.2 / 21.4 | 3.86 / 5.51 / 7.16 |
| same, step-attempt rows off | 0.03 / 0.04 / 0.09 | 0.50 / 1.67 / 4.43 | 11.8 / 15.5 / 21.3 | 4.05 / 7.08 / 8.96 |
| wide DAG: 1 step + 10 parallel branches | 0.07 / 0.10 / 0.17 | 1.11 / 5.01 / 7.51 | 14.7 / 19.9 / 26.1 | 5.18 / 8.10 / 12.6 |
| mapOver, 100 elements | 0.28 / 0.40 / 1.70 | 6.54 / 11.3 / 14.2 | 25.7 / 36.6 / 45.1 | 8.41 / 14.4 / 19.5 |
| journaled step, 0 activities | 0.02 / 0.03 / 0.07 | 0.29 / 0.88 / 4.09 | 10.1 / 13.9 / 17.0 | 3.45 / 5.95 / 7.81 |
| journaled step, 10 activities | 0.04 / 0.05 / 0.10 | 0.71 / 3.86 / 4.64 | 33.4 / 47.8 / 56.8 | 10.4 / 14.8 / 20.7 |
| signal resume: deliver signal + resume to complete | 0.03 / 0.04 / 0.10 | 0.26 / 0.45 / 4.37 | 9.81 / 13.6 / 19.9 | 3.51 / 5.65 / 7.05 |
| sleep resume: resume a due sleep to complete | 0.05 / 0.23 / 0.35 | 0.31 / 1.24 / 4.07 | 8.61 / 15.0 / 25.3 | 2.93 / 4.62 / 5.94 |
| journaled activity overhead, per activity (p50) | 0.002 | 0.04 | 2.33 | 0.69 |
| throughput, 3-step runs/s (2000 runs, 50 in flight) | 42,183 | 1,927 | 630 | 3,238 |

Distributed workers (`bun run bench:zorya`): one in-process Zorya server on in-memory stores, `ZoryaWorker`s over real HTTP and WebSocket connections, trivial 2-step runs. Start latency is trigger request sent to first step running.

| Fleet | Mode | Start p50 ms | Start p99 ms | Runs/s | Claims/trigger |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 workers x 10 | polling | 533 | 990 | 3,183 | 0.5 |
| 4 workers x 10 | wakeups | 0.84 | 2.60 | 3,359 | 3.0 |

<!-- @end -->

`bun run bench:durability:smoke` runs the quick scenarios on in-memory and
SQLite (add `--backends=...,postgres,redis` for the others) against limits
about ten times the numbers above, and exits non-zero when one is exceeded.
It is a separate command, not part of `bun run ci`, because it is
timing-sensitive. The engine-level micro-benchmarks stay in
`bun run bench:workflow` and the Postgres round-trip counts in
[`postgres-workflow-storage.bench.ts`](https://github.com/spilne/promin/blob/main/packages/postgres/src/lib/postgres-workflow-storage.bench.ts).

## Database sizing

The sizing part of `bun run bench:durability` runs each workload into a
fresh Postgres database and a fresh SQLite file, measures every table's
rows and bytes (`pg_total_relation_size`, SQLite's `dbstat`) against the
empty schema, compacts (`VACUUM FULL`, `VACUUM`) and measures again, and
finally deletes every run with a `RetentionSweeper` and counts what is
left.

<!-- @embed benchmarks/durability/results/sizing.md -->

Measured 2026-12-09 on commit `33dd92cd` with `bun run bench:durability`; PostgreSQL 17.11 and SQLite 3.43.2 (bun:sqlite). Payloads are a few bytes; add your own inputs and results (stored as JSON text) on top.

| Backend | Workload | Runs | Rows / run | Bytes / run, as written | Bytes / run, compacted | Rows left after retention |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| postgres | run of a 3-step linear workflow | 1,000 | 7 | 2,294 | 1,524 | 0 |
| postgres | run of one journaled step, 0 activities | 1,000 | 3 | 1,507 | 852 | 0 |
| postgres | run of one journaled step, 10 activities | 1,000 | 13 | 4,399 | 2,875 | 0 |
| postgres | agent turn: model -&gt; 1 tool call -&gt; model answer (agentAction) | 200 | 11 | 9,421 | 7,455 | 0 |
| sqlite | run of a 3-step linear workflow | 1,000 | 4 | 1,458 | 1,413 | 0 |
| sqlite | run of one journaled step, 0 activities | 1,000 | 2 | 782 | 717 | 0 |
| sqlite | run of one journaled step, 10 activities | 1,000 | 12 | 2,593 | 2,208 | 0 |
| sqlite | agent turn: model -&gt; 1 tool call -&gt; model answer (agentAction) | 200 | 10 | 9,175 | 8,888 | 0 |

| Backend | Bytes per journaled activity, as written | Compacted |
| --- | ---: | ---: |
| postgres | 289 | 202 |
| sqlite | 181 | 149 |

Where the postgres bytes go (per run, as written):

| Table | linear3 | journaled0 | journaled10 | agentTurn |
| --- | ---: | ---: | ---: | ---: |
| `wf_step_attempts` | 3.0 rows, 754 B | 1.0 rows, 344 B | 1.0 rows, 352 B | 1.0 rows, 1,638 B |
| `wf_workflows` | 1.0 rows, 745 B | 1.0 rows, 745 B | 1.0 rows, 721 B | 1.0 rows, 1,925 B |
| `wf_workflow_steps` | 3.0 rows, 623 B | 1.0 rows, 270 B | 1.0 rows, 287 B | 1.0 rows, 1,475 B |
| `wf_workflow_locks` | 0.0 rows, 172 B | 0.0 rows, 147 B | 0.0 rows, 123 B | 0.0 rows, 82 B |
| `wf_activity_journal` | - | - | 10.0 rows, 2,916 B | 8.0 rows, 4,301 B |

Where the sqlite bytes go (per run, as written):

| Table | linear3 | journaled0 | journaled10 | agentTurn |
| --- | ---: | ---: | ---: | ---: |
| `promin_wf` | 1.0 rows, 1,094 B | 1.0 rows, 635 B | 1.0 rows, 635 B | 1.0 rows, 4,219 B |
| `promin_wf_attempts` | 3.0 rows, 365 B | 1.0 rows, 147 B | 1.0 rows, 152 B | 1.0 rows, 2,130 B |
| `promin_wf_journal` | - | - | 10.0 rows, 1,806 B | 8.0 rows, 2,826 B |

<!-- @end -->

How to use these numbers:

- **Per run**, plan for one run row, one step row and one attempt row per
  step (Postgres; SQLite keeps steps inside the run row), one journal row
  per journaled activity, plus your payloads. Inputs, step results and
  activity results are stored as JSON text, so a 2 KB step result adds
  about 2 KB to that step's row (Postgres compresses large values with
  TOAST). An agent turn stores the model's messages and tool results in its
  journal, so its size follows the conversation, not the engine.
- **As written vs compacted.** Postgres updates a run row several times per
  run, so a table holds dead row versions until vacuum reclaims them;
  autovacuum keeps steady-state size near the "as written" column, and
  space freed by retention is reused rather than returned to the OS. SQLite
  reuses free pages the same way unless you `VACUUM`.
- **Retention bounds growth.** Nothing is deleted by default. With a
  `RetentionSweeper` (or Zorya's `retention.maxAgeMs`), the stored volume is
  roughly runs per day × retention days × bytes per run; the sweep deletes a
  run with all of its rows (no rows were left in any table after the sweep
  above). Run it at least daily so each sweep stays small, and size
  `batchSize` (default 500) so one batch is a short transaction.
- **Indexes that matter on Postgres.** `wf_workflows` carries the partial
  indexes the background loops scan: `wf_workflows_retention_idx`
  (`completed_at, workflow_id` over ended runs, which the retention sweep
  pages by), `wf_workflows_active_idx` (pending, running and compensating
  runs: orphan recovery) and `wf_workflows_suspended_idx`;
  `wf_workflow_steps` has partial indexes on `wake_at` and
  `signal_timeout_at` for the sleep scanner and on waiting signals for the
  signal scanner; `wf_activity_journal` indexes pending sleeps and pending
  signal waits. Keep them: without them the scanners and the retention
  sweep scan whole tables. On a very large existing table, create
  `wf_workflows_retention_idx` `CONCURRENTLY` before running migration
  `0002_retention_index`.
- **Step attempts** are one row per executed attempt (roughly a third of a
  plain run's bytes on Postgres) and are what the dashboard shows as attempt
  history; they are written only when the storage supports them and are
  deleted with the run.
