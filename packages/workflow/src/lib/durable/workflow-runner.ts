// ---------------------------------------------------------------------------
// WorkflowRunner — public facade of the orchestration engine.
//
// `DefaultWorkflowRunner` resolves which definition drives a run, then hands
// it to the orchestration loop in `runner/orchestrate.ts`. The engine itself
// lives under `runner/`:
//
//   workflow-observer      handles, status snapshots, polling event stream
//   recovery               RecoveryStrategy + startup sweep
//   definition-resolver    registry / version-drain resolution
//   orchestrate            continue-as-new, lock, retry, terminal transitions
//   dag-executor           wave loop (inline-wave / executor-wave /
//                          remote-dispatch, step-checkpoint)
//   compensation, dlq, idempotency, hooks
//   step-executor          StepExecutor contract + InProcessStepExecutor
//   step-policies          per-step timeout / retry / onFailure
//
// Step bodies run inline or through a pluggable `StepExecutor`, so
// in-process handlers, queue-dispatched workers and remote workers share one
// orchestration codepath. This module re-exports the engine's public pieces
// so existing imports keep working.
// ---------------------------------------------------------------------------

import { SystemWallClock, type WallClock } from "../shared/wall-clock.ts";
import type { TaggedError } from "../shared/tagged-error.ts";
import type {
  Workflow,
  WorkflowHandle,
  WorkflowHooks,
  WorkflowStatusInfo,
} from "./durable-pipeline.ts";
import { hasCapability, type FenceGuard, type WorkflowStorage } from "./workflow-storage.ts";
import type { WorkflowFailure, WorkflowRunEvent, WorkflowState } from "./workflow-state.ts";
import { failureOf } from "./workflow-failure.ts";
import {
  StepError,
  WorkflowError,
  WorkflowDeadlineError,
  StepTimeoutError,
  RunSecurityContextConflictError,
  WorkflowLockError,
  WorkflowLockLostError,
  WorkflowTripwireError,
  TripwireStorageMissingError,
  WorkflowVersionMismatchError,
} from "./durable-pipeline-error.ts";
import type { WorkflowSuspendedError, WorkflowTimeoutError } from "./durable-pipeline-error.ts";
import type { WorkflowVersionRegistry } from "./workflow-version-registry.ts";
import { normalizeRunSecurityContext, type RunSecurityContext } from "./run-security-context.ts";
import { prepareSettledCleanup, type StepExecutor } from "./runner/step-executor.ts";
import { emitTrace, type WorkflowTracer } from "./workflow-tracer.ts";
import { recoverWorkflows, type RecoveryResult, type RecoveryStrategy } from "./runner/recovery.ts";
import { resolveRunDefinition } from "./runner/definition-resolver.ts";
import { orchestrationContextFor, type RunLockOptions } from "./runner/orchestration-context.ts";
import { decodeWorkflowResult, runWorkflowOrchestration } from "./runner/orchestrate.ts";
import {
  createWorkflowHandle,
  pollWorkflowEvents,
  toStatusInfo,
} from "./runner/workflow-observer.ts";

export {
  InProcessStepExecutor,
  type StepExecutionRequest,
  type StepExecutionResult,
  type StepExecutor,
} from "./runner/step-executor.ts";
export {
  RoutingStepExecutor,
  type RoutingStepExecutorConfig,
} from "./runner/routing-step-executor.ts";
export type { StepAttemptFailure } from "./runner/step-body.ts";
export {
  RecoveryStrategy,
  RecoveryStrategyBuilder,
  recoverWorkflows,
  type RecoveryResult,
  type StaleTerminationAction,
} from "./runner/recovery.ts";
export {
  orchestrationContextFor,
  type OrchestrationRuntime,
  type RunLockOptions,
  type WorkflowOrchestrationContext,
} from "./runner/orchestration-context.ts";
export { runWorkflowOrchestration } from "./runner/orchestrate.ts";
export type { DagExecutionContext } from "./runner/dag-context.ts";
export { executeWorkflowDag } from "./runner/dag-executor.ts";
export {
  compensateWorkflow,
  compensationOrder,
  type CompensatableStep,
  type CompensationReport,
} from "./runner/compensation.ts";
export { publishDlqRecord } from "./runner/dlq.ts";
export { getIdempotencyTtl } from "./runner/idempotency.ts";

/** Lease of the lock `resume` holds while it resets steps: one storage round trip or two. */
const RESUME_RESET_LOCK_MS = 30_000;

export type WorkflowRunSafeError =
  | Error
  | WorkflowError
  | StepError
  | WorkflowLockError
  | WorkflowSuspendedError
  | WorkflowTimeoutError
  | StepTimeoutError
  | WorkflowDeadlineError
  | WorkflowTripwireError
  | TripwireStorageMissingError
  | TaggedError;

/**
 * What `run` rejects with and `runSafe` returns as `error` for a workflow
 * with typed errors `E`: one of `E` (a step's typed failure, rethrown as
 * is), an engine error, or a defect. `E` is listed first so it shows in
 * hovers; the rest (`WorkflowRunSafeError`) stays because an annotation can
 * widen `E` away (see `Workflow`). Narrow with `instanceof` or `_tag`.
 */
export type WorkflowRunError<E extends TaggedError = never> = E | WorkflowRunSafeError;

/**
 * `runSafe`'s result for a workflow with output `Output` and typed errors `E`.
 * On failure, `failure` is the structured `WorkflowFailure` of `error` (tag,
 * message, failed step and attempt, `cause`), the same shape status, the DLQ
 * and the hooks report.
 */
export type WorkflowRunSafeResult<Output, E extends TaggedError = never> =
  | { data: Output; error: null; failure?: undefined }
  | { data: null; error: WorkflowRunError<E>; failure: WorkflowFailure };

/** `WorkflowRunnerRunParams` for a given definition (the `{ workflow }` shape). */
export type WorkflowRunParamsFor<W> = Omit<
  Extract<WorkflowRunnerRunParams, { readonly workflow: unknown }>,
  "workflow" | "input"
> & {
  readonly workflow: W;
  readonly input: W extends Workflow<infer Input, unknown, infer _Error> ? Input : never;
};

/** Registry lookup is intentionally untyped because the definition is resolved at runtime. */
type WorkflowRunnerRegistryRunParams = Extract<WorkflowRunnerRunParams, { readonly name: string }>;

/**
 * Params for `WorkflowRunner.run` / `runSafe`. Two shapes:
 *
 * - `{ workflow, ... }` — run a specific definition directly. The runner
 *   uses the workflow's internal orchestration config + its own storage.
 * - `{ name, version?, ... }` — resolve via the runner's registry, then run.
 *   Implements version-drain-resume: if a prior run exists in storage under
 *   a different version, the matching definition from the registry drives
 *   the resume.
 */
export type WorkflowRunnerRunParams =
  | {
      readonly workflow: Workflow<unknown, unknown>;
      readonly workflowId: string;
      readonly input: unknown;
      /**
       * Skip the idempotency cache, and run a workflow whose stored run already
       * ended (completed, failed, cancelled, tripwire) as a fresh run instead of
       * answering with that outcome.
       */
      readonly force?: boolean;
      /** Optional namespace used for workflow creation and idempotency-key scoping. */
      readonly namespace?: string;
      /** Per-run metadata merged over metadata declared by the workflow. */
      readonly metadata?: Readonly<Record<string, unknown>>;
      /** Stable actor/effective references persisted on first creation. */
      readonly securityContext?: RunSecurityContext;
      /**
       * Per-call dedup key. The runner first looks up an existing workflow
       * by `(namespace, workflow.name, idempotencyKey)`; if a non-expired match
       * exists, the run redirects to that workflow's id and the supplied
       * `workflowId` is ignored. On miss, the new workflow is created with
       * the key attached. Solves the auto-mint case where the caller can't
       * encode dedup intent into a fresh UUID workflowId.
       */
      readonly idempotencyKey?: string;
      /**
       * How long the key resolves to this run (ms). Required when
       * `idempotencyKey` is set; ignored otherwise. After expiry the key
       * is reclaimable by a future call (the workflow row is untouched —
       * only the `(name, key)` mapping lapses).
       */
      readonly idempotencyKeyTTL?: number;
      /**
       * Abandon the run: once aborted, it stops at its next safe point as on
       * a lost lock (rejecting with `WorkflowLockLostError`) and releases the
       * run lock, leaving the run in flight for another driver. Work a step
       * already did stays done.
       */
      readonly signal?: AbortSignal;
      /**
       * Drive the stored run with the input stored on it; `input` is
       * ignored. For a driver of runs created elsewhere (a worker claiming
       * a queued start), so it needn't carry the input. Never creates a
       * run: with none stored it rejects with `WorkflowRunNotFoundError`.
       */
      readonly useStoredInput?: boolean;
      /**
       * W3C `traceparent` of the request starting or resuming the run; the
       * tracer's `runStart` carries it. With a tracer, a run created by this
       * call stores it as `metadata.traceparent`, so a later resume (another
       * process, after a sleep) joins the same trace.
       */
      readonly traceparent?: string;
    }
  | {
      readonly name: string;
      readonly version?: string;
      readonly workflowId: string;
      readonly input: unknown;
      /**
       * Skip the idempotency cache, and run a workflow whose stored run already
       * ended (completed, failed, cancelled, tripwire) as a fresh run instead of
       * answering with that outcome.
       */
      readonly force?: boolean;
      /** Optional namespace used for workflow creation and idempotency-key scoping. */
      readonly namespace?: string;
      /** Per-run metadata merged over metadata declared by the workflow. */
      readonly metadata?: Readonly<Record<string, unknown>>;
      /** See the `{ workflow }` shape. */
      readonly securityContext?: RunSecurityContext;
      readonly idempotencyKey?: string;
      readonly idempotencyKeyTTL?: number;
      /** See the `{ workflow }` shape. */
      readonly signal?: AbortSignal;
      /** See the `{ workflow }` shape. */
      readonly useStoredInput?: boolean;
      /** See the `{ workflow }` shape. */
      readonly traceparent?: string;
    };

/**
 * Params for `WorkflowRunner.start`: everything `run` takes, with the
 * input and output typed by the workflow when it is passed directly.
 */
export type WorkflowRunnerStartParams<
  Input = unknown,
  Output = unknown,
  E extends TaggedError = never,
> =
  | (Omit<
      Extract<WorkflowRunnerRunParams, { readonly workflow: unknown }>,
      "workflow" | "input"
    > & {
      readonly workflow: Workflow<Input, Output, E>;
      readonly input: Input;
    } & StartOnlyParams)
  | (Omit<Extract<WorkflowRunnerRunParams, { readonly name: string }>, "input"> & {
      readonly input: Input;
    } & StartOnlyParams);

interface StartOnlyParams {
  /** Observe the driver lifetime, including lock release, independently of its durable result. */
  readonly onDriverStarted?: (settled: Promise<void>) => void;
  /**
   * The caller created this run, still `pending`, for this very call:
   * drive it instead of rejecting it as already in flight.
   */
  readonly ownsPendingRun?: boolean;
}

/** What `start` learns from the run it launches. */
interface StartGate {
  /** The run's id (after idempotency-key resolution) and its definition. */
  onResolved: (run: { workflowId: string; workflow: Workflow<unknown, unknown> }) => void;
  /** The run holds its lock. */
  onLocked: () => void;
  ownsPendingRun?: boolean;
}

/** Config for `createWorkflowRunner` / `DefaultWorkflowRunner`. */
export interface WorkflowRunnerConfig {
  /**
   * Storage backend that backs every workflow the runner executes. Required
   * — the runner is useless without it.
   */
  readonly storage: WorkflowStorage;
  /**
   * Optional workflow registry. Enables `run({ name, ... })` to resolve
   * definitions by name + version, and drives version-drain-resume on
   * resumes.
   */
  readonly registry?: WorkflowVersionRegistry;
  /**
   * Workflow-level lifecycle hooks. Fired on workflow / step boundaries.
   * Overrides any hooks carried by the workflow's own `_definition`, for
   * the run itself and for the child workflows it starts.
   */
  readonly hooks?: WorkflowHooks;
  /**
   * Pluggable step executor. When provided, step bodies run through this
   * executor instead of the default inline Eff execution. Use
   * `InProcessStepExecutor` for in-process execution with explicit
   * storage/clock wiring, or `StepQueueExecutor` for queue-backed dispatch.
   * Version-drained runs and child workflows run through it too (rebound
   * via `StepExecutor.forWorkflow` when it is definition-bound). Defaults
   * to the inline pipeline when omitted.
   */
  readonly stepExecutor?: StepExecutor;
  /**
   * Time source + scheduler. Drives all orchestration-level time math —
   * workflow deadline, step duration tracking, retry backoff, poll waits,
   * heartbeat cadence via `withLock`. Default: real system clock. Tests
   * pass a `FakeWallClock` to advance time deterministically.
   */
  readonly clock?: WallClock;
  /**
   * Identifier of whatever entity is running this runner — a Zorya
   * worker, an in-process app, a script, the scheduler-loop, etc.
   * Stamped onto every `StepAttemptRecord` so the dashboard can answer
   * "which executor handled this step?". Optional; leave undefined and
   * the field stays empty in the audit trail.
   */
  readonly executorId?: string;
  /**
   * The run lock's lease. A driver that dies keeps its runs locked for up
   * to `durationMs` (default 120 s) after its last heartbeat (every
   * `heartbeatIntervalMs`, default 30 s); shorter leases hand orphaned runs
   * to another driver sooner at the cost of more heartbeat writes. Child
   * runs and version drains use the same lease.
   */
  readonly lock?: RunLockOptions;
  /**
   * Timeout (ms) for every plain, branch, match, map and parallel step that
   * sets no `timeoutMs`, across all workflows this runner drives. Without a
   * timeout a step handler that never settles holds the run forever: the
   * driver keeps heartbeating the lock, so recovery never reclaims it.
   * Recommended for production (pair it with `lock.maxHoldMs`); off by
   * default for backward compatibility. A workflow's `defaultStepTimeoutMs`
   * and a step's own `timeoutMs` win; `null` on a step opts it out. Child
   * runs and version drains inherit it.
   */
  readonly defaultStepTimeoutMs?: number | null;
  /**
   * Lifecycle tracer: run, step attempt, wait, child workflow, compensation,
   * lock and recovery events (see `WorkflowTracer`). Child runs and version
   * drains inherit it. A tracer that throws never affects a run. Without
   * one the engine does no tracing work.
   */
  readonly tracer?: WorkflowTracer;
  /**
   * Host admission check run under the workflow lock immediately before
   * user code executes. Version drains, recovery and child workflows inherit
   * it. Hosts may terminate the stored run and throw to refuse execution.
   */
  readonly runAdmissionGuard?: WorkflowRunAdmissionGuard;
}

export interface WorkflowRunAdmissionRequest {
  /** Fresh state of the run that is about to execute. */
  readonly state: WorkflowState;
  /** Fence held by this driver, when the backend supplies one. */
  readonly guard?: FenceGuard;
}

export type WorkflowRunAdmissionGuard = (
  request: WorkflowRunAdmissionRequest,
) => void | Promise<void>;

/** What `WorkflowRunner.subscribe` takes. */
export interface WorkflowSubscribeParams {
  readonly workflowId: string;
  /** Closes the event stream when aborted. */
  readonly signal?: AbortSignal;
  /** Polling only: how often to reload the run. Default: 500. */
  readonly pollIntervalMs?: number;
  /** Polling only: failed reads in a row before the stream rejects. Default: 10. */
  readonly maxConsecutiveErrors?: number;
}

/** What `WorkflowRunner.getStatus` takes. */
export interface WorkflowGetStatusParams {
  readonly workflowId: string;
  /** Include each step's result in the snapshot. Default: false. */
  readonly includeStepResults?: boolean;
}

/**
 * Runs a workflow end-to-end. Holds orchestration (DAG ready-set, lock,
 * heartbeat, retry, compensation, idempotency) and delegates step execution
 * to a `StepExecutor`.
 *
 * Two shapes:
 * - `run({ workflow, ... })` / `runSafe({ workflow, ... })` — drive a pure
 *   `Workflow` through the runner's configured storage.
 * - `run({ name, version?, ... })` — resolve via the configured registry.
 *
 * `start` returns a `WorkflowHandle` for fire-and-forget + polling.
 * `getStatus` reads the current state snapshot.
 */
export interface WorkflowRunner {
  /** Storage the runner writes workflow state to. */
  readonly storage: WorkflowStorage;
  /**
   * Exempt one exact, host-owned workflow object from the admission hook.
   * The exemption is identity-based: names, metadata and cloned/mutated
   * definitions cannot select it. Intended only for internal workflows
   * whose owner supplies an equivalent security boundary.
   */
  exemptInternalWorkflowFromRunAdmission?(workflow: Workflow<unknown, unknown>): void;
  /**
   * Install or replace the host admission guard. Optional for custom runner
   * implementations; hosts that require guarded execution must refuse a
   * runner that does not expose it.
   */
  setRunAdmissionGuard?(guard: WorkflowRunAdmissionGuard | undefined): void;
  /**
   * Run a workflow and throw on failure. For a `{ workflow }` call the result
   * is typed by the workflow's output, and it rejects with a
   * `WorkflowRunError<E>` of the workflow's typed errors.
   */
  run<Output, E extends TaggedError = never, Input = unknown>(
    params: WorkflowRunParamsFor<Workflow<Input, Output, E>>,
  ): Promise<Output>;
  run(params: WorkflowRunnerRegistryRunParams): Promise<unknown>;
  /**
   * Run a workflow and return `{ data, error }` instead of throwing. For a
   * `{ workflow }` call, `data` is the workflow's output and `error` a
   * `WorkflowRunError<E>` of its typed errors.
   */
  runSafe<Output, E extends TaggedError = never, Input = unknown>(
    params: WorkflowRunParamsFor<Workflow<Input, Output, E>>,
  ): Promise<WorkflowRunSafeResult<Output, E>>;
  runSafe(
    params: WorkflowRunnerRegistryRunParams,
  ): Promise<
    | { data: unknown; error: null }
    | { data: null; error: WorkflowRunSafeError; failure: WorkflowFailure }
  >;
  /**
   * Start a run and return a `WorkflowHandle` for async inspection. Takes
   * everything `run` takes (namespace, idempotency key, `force`, a
   * name-based definition). Resolves once the run holds its lock, so the
   * run has started when the handle comes back.
   *
   * Honors the workflow's `idempotency.onInFlight` policy when the run is
   * already in flight (pending, running, suspended or compensating, or its
   * lock is held): `"reject"` throws `WorkflowLockError`; `"join"` returns
   * a handle to that run without starting a second execution. The check
   * happens under the run's lock, so of two concurrent `start` calls only
   * one starts the run. A run that ends before taking the lock (an
   * idempotency-cache hit, a version mismatch) is reported by the handle.
   */
  start<Input = unknown, Output = unknown, E extends TaggedError = never>(
    params: WorkflowRunnerStartParams<Input, Output, E>,
  ): Promise<WorkflowHandle<Output, E>>;
  /**
   * Build a `WorkflowHandle` for a workflow that is *already running* — does
   * not enqueue or start anything. Useful when execution lives elsewhere
   * (a remote worker fleet, a separate coordinator process) and the caller
   * just wants to observe / signal / cancel a known `workflowId`.
   *
   * The returned handle is functionally identical to the one returned by
   * `start()`: same `status` / `signal` / `result` / `cancel` / `events`
   * surface, same polling/subscribe semantics under the hood.
   *
   * `result()` decodes the stored result through the codec of the last step
   * of `options.workflow`; without it, through `LosslessJsonCodec` (the
   * default workflow codec).
   */
  handle<Output = unknown>(
    workflowId: string,
    options?: { readonly workflow?: Workflow<any, Output, any> },
  ): WorkflowHandle<Output>;
  /**
   * Rewind a workflow to `fromStep` and continue executing. Resets that
   * step + everything downstream of it (transitively in the DAG) back to
   * pending; preserves all upstream completed step results so they are
   * not re-executed. Used as a debugging primitive for incident response:
   *
   *   "Step 47 failed because of a bad payload. Patch the payload, reset
   *    to step 47, and let the workflow continue from there."
   *
   * Requires the configured storage to implement `resetSteps`. Throws a
   * clear error if not. Throws `StepNotFoundError` if `fromStep` isn't
   * a step on the workflow's DAG.
   *
   * NOT a control-flow primitive — meant for one-off debugging /
   * recovery, not for normal application logic. For programmatic restart,
   * use `ctx.continueAsNew` (clean restart with fresh history) or
   * `runner.run` with `force: true` (full re-execute).
   */
  resume<Input = unknown, Output = unknown>(params: {
    readonly workflow: Workflow<Input, Output>;
    readonly workflowId: string;
    readonly fromStep: string;
  }): Promise<Output>;
  /**
   * Subscribe to live step/workflow-lifecycle events for a single run.
   * Returns an async iterable that yields every `WorkflowRunEvent` as it
   * happens and closes on the first terminal event
   * (`workflow-completed`, `workflow-failed`, `workflow-tripwire`) or when
   * the supplied `AbortSignal` fires.
   *
   * Works against every storage. When the configured storage implements
   * `subscribeToWorkflow` (e.g. InMemoryWorkflowStorage) the runner uses
   * the native push path; otherwise it
   * falls back to polling `loadWorkflow` on `pollIntervalMs` (default
   * 500ms) and synthesizing events from the step-state diff. User code
   * doesn't need to branch on the backend.
   */
  subscribe(params: WorkflowSubscribeParams): AsyncIterable<WorkflowRunEvent>;
  /**
   * Snapshot of a workflow's current status: active step, suspended reason,
   * per-step summary, timestamps. Returns `null` when the workflow doesn't
   * exist in storage. Intended for status endpoints / dashboards.
   */
  getStatus(params: WorkflowGetStatusParams): Promise<WorkflowStatusInfo<unknown> | null>;

  /**
   * Apply a `RecoveryStrategy` to the runner's storage — typically called once
   * at process startup to clean up stale runs and resume orphaned ones.
   *
   * Two phases, both optional (driven by the strategy):
   *
   * 1. **Terminate stale runs** (`cancelStale` / `failStale`): marks pending/
   *    running/suspended workflows whose `createdAt` is older than the
   *    configured threshold as `failed`. Uses a single bulk `UPDATE` when the
   *    storage supports `cancelStaleWorkflows` (e.g. `SqliteWorkflowStorage`);
   *    falls back to paginated per-row calls otherwise.
   *
   * 2. **Resume recent runs** (`resumeRecent`): lists the remaining
   *    pending / running / compensating workflows nobody is driving
   *    (keyset-paginated `listOrphanedRuns` when the storage has it, one page
   *    at a time as the pool drains), looks
   *    up their definition in the runner's registry, and runs each through
   *    `runSafe`, at most `resumeRecent({ concurrent })` at a time. A
   *    `compensating` run finishes its rollback. Requires the runner to have
   *    been configured with a `registry`; throws otherwise.
   *
   * @returns counts of terminated / resumed / skipped workflows, once every
   *   resumed run is accepted (a backlog larger than `concurrent` waits for
   *   earlier runs to finish); `settled` resolves when they have finished.
   */
  recover(strategy: RecoveryStrategy): Promise<RecoveryResult>;
}

/**
 * Default implementation. Uses the configured storage + registry to drive
 * `runWorkflowOrchestration` from a pure `Workflow` definition.
 */
export class DefaultWorkflowRunner implements WorkflowRunner {
  readonly storage: WorkflowStorage;
  private readonly registry?: WorkflowVersionRegistry;
  private readonly hooks?: WorkflowHooks;
  private readonly stepExecutor?: StepExecutor;
  private readonly clock: WallClock;
  private readonly executorId?: string;
  private readonly lock?: RunLockOptions;
  private readonly defaultStepTimeoutMs?: number | null;
  private readonly tracer?: WorkflowTracer;
  private runAdmissionGuard?: WorkflowRunAdmissionGuard;
  private readonly runAdmissionExemptions = new WeakSet<Workflow<unknown, unknown>>();

  constructor(config: WorkflowRunnerConfig) {
    this.storage = config.storage;
    this.registry = config.registry;
    this.hooks = config.hooks;
    this.stepExecutor = config.stepExecutor;
    this.clock = config.clock ?? SystemWallClock;
    if (config.executorId !== undefined) this.executorId = config.executorId;
    if (config.lock !== undefined) this.lock = config.lock;
    if (config.tracer !== undefined) this.tracer = config.tracer;
    if (config.runAdmissionGuard !== undefined) {
      this.runAdmissionGuard = config.runAdmissionGuard;
    }
    if (config.defaultStepTimeoutMs !== undefined) {
      this.defaultStepTimeoutMs = config.defaultStepTimeoutMs;
    }
  }

  setRunAdmissionGuard(guard: WorkflowRunAdmissionGuard | undefined): void {
    this.runAdmissionGuard = guard;
  }

  exemptInternalWorkflowFromRunAdmission(workflow: Workflow<unknown, unknown>): void {
    this.runAdmissionExemptions.add(workflow);
  }

  run<Output, E extends TaggedError = never, Input = unknown>(
    params: WorkflowRunParamsFor<Workflow<Input, Output, E>>,
  ): Promise<Output>;
  run(params: WorkflowRunnerRegistryRunParams): Promise<unknown>;
  run(params: WorkflowRunnerRunParams): Promise<unknown> {
    return this._run({ run: params });
  }

  /** `run`, reporting to `gate` (set by `start`). */
  private async _run(params: {
    run: WorkflowRunnerRunParams;
    gate?: StartGate;
    /** A public boundary already snapshotted and normalized the caller's context. */
    normalizedSecurityContext?: { readonly value: RunSecurityContext | undefined };
    /** Receives the failure of this run, for `runSafe`. */
    failureSink?: { failure?: WorkflowFailure };
  }): Promise<unknown> {
    const { gate, failureSink } = params;
    const runParams = params.run;
    const storage = this.storage;
    const { input, force, namespace, idempotencyKey, idempotencyKeyTTL } = runParams;
    const securityContext = (() => {
      if (params.normalizedSecurityContext !== undefined) {
        return params.normalizedSecurityContext.value;
      }
      // Snapshot the caller-controlled property before validation. A getter
      // must not supply one value to the undefined check and another to the
      // normalizer.
      const requested = runParams.securityContext;
      return requested === undefined ? undefined : normalizeRunSecurityContext(requested);
    })();

    // Per-call idempotency key: resolve to an existing workflowId before
    // dispatching. The supplied workflowId is the create-fallback when the
    // key is fresh; if it resolves, the caller's id is ignored. Key + TTL
    // flow into createWorkflow so a fresh create attaches the key
    // atomically — the partial-unique index resolves any concurrent-create
    // race by returning the canonical row in the conflict path.
    const workflowName = "workflow" in runParams ? runParams.workflow.name : runParams.name;
    const idempotencyExpiresAt =
      idempotencyKey && idempotencyKeyTTL !== undefined
        ? new Date(this.clock.currentTimeMs() + idempotencyKeyTTL)
        : undefined;
    let workflowId = runParams.workflowId;
    if (idempotencyKey) {
      if (idempotencyKeyTTL === undefined) {
        throw new Error(
          `WorkflowRunner.run: \`idempotencyKey\` requires \`idempotencyKeyTTL\`. ` +
            `Pass a TTL in milliseconds — there is no default.`,
        );
      }
      const hit = await storage.findWorkflowByIdempotencyKey({
        workflowName,
        ...(namespace !== undefined && { namespace }),
        idempotencyKey,
        now: this.clock.now(),
      });
      if (hit) workflowId = hit.workflowId;
    }

    // Name-based runs resolve through the registry, including
    // version-drain-resume onto the definition the run was created with.
    const workflow =
      "workflow" in runParams
        ? runParams.workflow
        : await resolveRunDefinition({
            registry: this.registry,
            storage,
            name: runParams.name,
            version: runParams.version,
            workflowId,
          });
    gate?.onResolved({ workflowId, workflow });

    return this._runWorkflow({
      workflow,
      storage,
      workflowId,
      input,
      force,
      ...(gate !== undefined && {
        onLocked: gate.onLocked,
        ownsPendingRun: gate.ownsPendingRun,
      }),
      ...(namespace !== undefined && { namespace }),
      ...(runParams.metadata !== undefined && { metadata: runParams.metadata }),
      ...(securityContext !== undefined && { securityContext }),
      ...(runParams.signal !== undefined && { signal: runParams.signal }),
      ...(runParams.useStoredInput === true && { useStoredInput: true }),
      ...(runParams.traceparent !== undefined && { traceparent: runParams.traceparent }),
      ...(failureSink !== undefined && { failureSink }),
      ...(idempotencyKey && idempotencyExpiresAt ? { idempotencyKey, idempotencyExpiresAt } : {}),
    });
  }

  runSafe<Output, E extends TaggedError = never, Input = unknown>(
    params: WorkflowRunParamsFor<Workflow<Input, Output, E>>,
  ): Promise<WorkflowRunSafeResult<Output, E>>;
  runSafe(
    params: WorkflowRunnerRegistryRunParams,
  ): Promise<
    | { data: unknown; error: null }
    | { data: null; error: WorkflowRunSafeError; failure: WorkflowFailure }
  >;
  async runSafe(
    params: WorkflowRunnerRunParams,
  ): Promise<
    | { data: unknown; error: null }
    | { data: null; error: WorkflowRunSafeError; failure: WorkflowFailure }
  > {
    // The failure is recorded per run, not looked up from the thrown error,
    // which concurrent runs may share.
    const failureSink: { failure?: WorkflowFailure } = {};
    try {
      const data = await this._run({ run: params, failureSink });
      return { data, error: null };
    } catch (error) {
      return {
        data: null,
        error: error as WorkflowRunSafeError,
        failure: failureSink.failure ?? failureOf(error),
      };
    }
  }

  async start<Input = unknown, Output = unknown, E extends TaggedError = never>(
    params: WorkflowRunnerStartParams<Input, Output, E>,
  ): Promise<WorkflowHandle<Output, E>> {
    // Validate before launching the background promise. Otherwise start's
    // lock/result race can turn a malformed or throwing caller-controlled
    // context into an ignored background failure and still return a handle
    // capable of observing another principal's stored result.
    const requestedSecurityContext = params.securityContext;
    const securityContext =
      requestedSecurityContext === undefined
        ? undefined
        : normalizeRunSecurityContext(requestedSecurityContext);
    let workflowId = params.workflowId;
    let onInFlight: "reject" | "join" =
      "workflow" in params ? (params.workflow.idempotency?.onInFlight ?? "reject") : "reject";
    let locked!: () => void;
    let startedWorkflow =
      "workflow" in params ? (params.workflow as Workflow<any, Output, any>) : undefined;
    const lockTaken = new Promise<void>((resolve) => (locked = resolve));

    // The run itself goes on in the background once it holds the lock; its
    // outcome is recorded in storage (and the DLQ / hooks), so the handle
    // reports it.
    const running = this._run({
      run: params as WorkflowRunnerRunParams,
      normalizedSecurityContext: { value: securityContext },
      gate: {
        onResolved: (run) => {
          workflowId = run.workflowId;
          onInFlight = run.workflow.idempotency?.onInFlight ?? "reject";
          startedWorkflow = run.workflow as Workflow<any, Output, any>;
        },
        onLocked: () => locked(),
        ownsPendingRun: params.ownsPendingRun,
      },
    });
    const settled = running.then(
      () => undefined,
      () => undefined,
    );
    params.onDriverStarted?.(settled);

    const first = await Promise.race([
      lockTaken.then(() => ({ error: undefined })),
      running.then(
        () => ({ error: undefined }),
        (error: unknown) => ({ error }),
      ),
    ]);
    if (first.error instanceof WorkflowLockLostError) throw first.error;
    if (first.error instanceof RunSecurityContextConflictError) throw first.error;
    if (first.error instanceof WorkflowLockError && onInFlight === "reject") throw first.error;
    return this.handle<Output>(workflowId, { workflow: startedWorkflow });
  }

  async resume<Input = unknown, Output = unknown>(params: {
    readonly workflow: Workflow<Input, Output>;
    readonly workflowId: string;
    readonly fromStep: string;
  }): Promise<Output> {
    const { workflow, workflowId, fromStep } = params;
    const storage = this.storage;

    if (!hasCapability(storage, "resetSteps")) {
      throw new Error(
        `WorkflowRunner.resume requires storage that implements resetSteps. ` +
          `Got ${storage.constructor.name}.`,
      );
    }

    // Validate fromStep exists on the DAG. Step-name lookup is on the
    // workflow's _definition (storage doesn't know topology).
    const def = workflow._definition;
    const fromStepDef = def.steps.find((s) => s.name === fromStep);
    if (!fromStepDef) {
      const known = def.steps.map((s) => s.name).join(", ");
      throw new Error(
        `Cannot resume "${workflowId}" — step "${fromStep}" not found on workflow ` +
          `"${workflow.name}". Known steps: ${known}.`,
      );
    }

    // Walk the DAG to compute the downstream set: every step whose
    // `dependsOn` reaches fromStep transitively. Reset the union of
    // {fromStep, downstream} so the runner re-executes from there.
    const downstream = new Set<string>([fromStep]);
    let grew = true;
    while (grew) {
      grew = false;
      for (const step of def.steps) {
        if (downstream.has(step.name)) continue;
        if (step.dependsOn.some((dep) => downstream.has(dep))) {
          downstream.add(step.name);
          grew = true;
        }
      }
    }

    // Reset under the run lock: a driver already executing the run would
    // otherwise have its steps reset under it. The lock is dropped before the
    // re-run, which takes it again; a driver that slips in between runs the
    // run from the reset state, and the re-run then joins its outcome.
    const lock = await storage.tryLock({ workflowId, lockDurationMs: RESUME_RESET_LOCK_MS });
    if (!lock.acquired) {
      throw new WorkflowLockError({
        workflowId,
        message: `Cannot resume "${workflowId}" from "${fromStep}" — another driver holds the run.`,
      });
    }
    const guard = lock.token !== undefined ? { fenceToken: lock.token } : undefined;
    let state: WorkflowState;
    try {
      // Resolve the authoritative identity while holding the run lock. A
      // mismatched definition must leave every persisted result untouched.
      const stored = await storage.loadWorkflow(workflowId);
      if (!stored) {
        throw new Error(`Cannot resume workflow "${workflowId}" — not found in storage.`);
      }
      if (stored.workflowName !== workflow.name) {
        throw new Error(
          `Cannot resume "${workflowId}" with workflow "${workflow.name}" — ` +
            `the stored run belongs to "${stored.workflowName}".`,
        );
      }
      if (stored.version !== workflow.version) {
        throw new WorkflowVersionMismatchError({
          workflowId,
          expected: workflow.version ?? "(none)",
          actual: stored.version ?? "(none)",
          message:
            `Workflow "${workflowId}" was created with version "${stored.version ?? "(none)"}" ` +
            `but current code is version "${workflow.version ?? "(none)"}".`,
        });
      }

      const stepNames = [...downstream];
      const discard = await prepareSettledCleanup({
        executor: this.stepExecutor,
        workflowId,
        stepNames,
      });
      await storage.resetSteps({ workflowId, stepNames, guard });
      await discard();
      state = stored;
    } finally {
      await storage.releaseLock({ workflowId, guard }).catch(() => {});
    }

    // Re-run without `force`: the reset left the run non-terminal, so it
    // executes from the reset state. If another driver slipped in after the
    // lock was dropped and finished the run, this call joins that outcome
    // (the result, or the stored failure) instead of archiving it and
    // executing the workflow a second time.
    return (await this.run({
      workflow,
      workflowId,
      input: state.input as Input,
    })) as Output;
  }

  handle<Output = unknown>(
    workflowId: string,
    options?: { readonly workflow?: Workflow<any, Output, any> },
  ): WorkflowHandle<Output> {
    return createWorkflowHandle<Output>({
      workflowId,
      storage: this.storage,
      clock: this.clock,
      decodeResult: (stored) =>
        decodeWorkflowResult({ steps: options?.workflow?._definition.steps, stored }),
      getStatus: (p) => this.getStatus({ ...p, workflowId }),
      subscribe: (opts) => this.subscribe({ ...opts, workflowId }),
    });
  }

  subscribe(params: WorkflowSubscribeParams): AsyncIterable<WorkflowRunEvent> {
    const { workflowId, ...options } = params;
    // Fast path: storage has native push support.
    if (hasCapability(this.storage, "runEvents")) {
      return this.storage.subscribeToWorkflow({ workflowId, ...options });
    }
    // Fallback: poll loadWorkflow, diff step-state map, synthesize events.
    // Works against any storage so user code doesn't have to branch on the
    // backend. Default cadence 500ms is a reasonable tradeoff between
    // perceived latency and read load — callers can dial it via
    // `pollIntervalMs`.
    return pollWorkflowEvents({ storage: this.storage, clock: this.clock, workflowId, options });
  }

  async getStatus(params: WorkflowGetStatusParams): Promise<WorkflowStatusInfo<unknown> | null> {
    const state = await this.storage.loadWorkflow(params.workflowId);
    if (!state) return null;
    const live = state.status === "pending" || state.status === "running";
    // A queued step a group holds back is on no step row; ask the executor.
    // A failed read must not fail the status call.
    const extraWaits =
      live && this.stepExecutor?.queuedWaits
        ? await this.stepExecutor.queuedWaits({ workflowId: params.workflowId }).catch(() => [])
        : [];
    return toStatusInfo({
      state,
      includeStepResults: params.includeStepResults ?? false,
      now: this.clock.now(),
      extraWaits,
    });
  }

  recover(strategy: RecoveryStrategy): Promise<RecoveryResult> {
    return recoverWorkflows({
      strategy,
      storage: this.storage,
      registry: this.registry,
      clock: this.clock,
      resume: (run) => {
        if (this.tracer !== undefined) {
          emitTrace(this.tracer, "recoveryReclaim", {
            workflowId: run.workflowId,
            workflowName: run.workflow.name,
            ...(run.workflow.version !== undefined && { version: run.workflow.version }),
            at: this.clock.now(),
          });
        }
        return this.runSafe(run);
      },
    });
  }

  private _runWorkflow(params: {
    workflow: Workflow<unknown, unknown>;
    storage: WorkflowStorage;
    workflowId: string;
    input: unknown;
    force?: boolean;
    namespace?: string;
    metadata?: Readonly<Record<string, unknown>>;
    securityContext?: RunSecurityContext;
    idempotencyKey?: string;
    idempotencyExpiresAt?: Date;
    /** Set by `start`: leave an in-flight run alone, and report taking the lock. */
    onLocked?: () => void;
    ownsPendingRun?: boolean;
    signal?: AbortSignal;
    useStoredInput?: boolean;
    traceparent?: string;
    failureSink?: { failure?: WorkflowFailure };
  }): Promise<unknown> {
    const ctx = orchestrationContextFor({
      workflow: params.workflow,
      ...(params.metadata !== undefined && { metadata: params.metadata }),
      runtime: {
        storage: params.storage,
        clock: this.clock,
        ...(this.stepExecutor !== undefined && { stepExecutor: this.stepExecutor }),
        ...(this.executorId !== undefined && { executorId: this.executorId }),
        ...(this.hooks !== undefined && { hooks: this.hooks }),
        ...(this.lock !== undefined && { lock: this.lock }),
        ...(this.tracer !== undefined && { tracer: this.tracer }),
        ...(this.runAdmissionGuard !== undefined && {
          runAdmissionGuard: this.runAdmissionGuard,
        }),
        runAdmissionExemptions: this.runAdmissionExemptions,
        ...(this.defaultStepTimeoutMs !== undefined && {
          defaultStepTimeoutMs: this.defaultStepTimeoutMs,
        }),
      },
    });
    return runWorkflowOrchestration(ctx, {
      workflowId: params.workflowId,
      input: params.input,
      force: params.force,
      namespace: params.namespace,
      ...(params.securityContext !== undefined && { securityContext: params.securityContext }),
      ...(params.onLocked !== undefined && { onLocked: params.onLocked, rejectInFlight: true }),
      ...(params.ownsPendingRun === true && { ownsPendingRun: true }),
      ...(params.signal !== undefined && { signal: params.signal }),
      ...(params.useStoredInput === true && { useStoredInput: true }),
      ...(params.traceparent !== undefined && { traceparent: params.traceparent }),
      ...(params.failureSink !== undefined && { failureSink: params.failureSink }),
      ...(params.idempotencyKey && params.idempotencyExpiresAt
        ? {
            idempotencyKey: params.idempotencyKey,
            idempotencyExpiresAt: params.idempotencyExpiresAt,
          }
        : {}),
    });
  }
}

/**
 * Convenience factory — `createWorkflowRunner(config)` mirrors how other
 * promin components construct their default implementation.
 */
export function createWorkflowRunner(config: WorkflowRunnerConfig): WorkflowRunner {
  return new DefaultWorkflowRunner(config);
}
