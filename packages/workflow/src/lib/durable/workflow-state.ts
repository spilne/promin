// ---------------------------------------------------------------------------
// Workflow & Step state types
// ---------------------------------------------------------------------------

import type { RunSecurityContext } from "./run-security-context.ts";

export type WorkflowStatus =
  | "pending"
  | "running"
  | "completed"
  | "failed"
  | "suspended"
  | "compensating"
  | "tripwire";

/** Every `WorkflowStatus`, in enum order. Use instead of hand-written lists. */
export const WORKFLOW_STATUSES: readonly WorkflowStatus[] = [
  "pending",
  "running",
  "completed",
  "failed",
  "suspended",
  "compensating",
  "tripwire",
];

/**
 * Statuses a run cannot leave through `completeWorkflow` / `failWorkflow` /
 * `tripwireWorkflow` / `cancelWorkflow`. Only `startFreshRun` and
 * `resetSteps` move a run out of one of these.
 */
export const TERMINAL_WORKFLOW_STATUSES: readonly WorkflowStatus[] = [
  "completed",
  "failed",
  "tripwire",
];

/** True when `status` is one of `TERMINAL_WORKFLOW_STATUSES`. */
export function isTerminalWorkflowStatus(status: WorkflowStatus): boolean {
  return status === "completed" || status === "failed" || status === "tripwire";
}

/**
 * What started a run's rollback, persisted beside its error (never inferred
 * from `errorTag`, which a failing step can set to any tag): `"failure"` for
 * a rollback after a failure, `"cancel"` for one answering a cancel. A run
 * carries `"cancel"` from `cancelWorkflow` on, so only a real cancellation
 * can be reopened for a cancel rollback, and it keeps it until a driver has
 * settled the cancel (rolled the run back, or found nothing to roll back):
 * a cancelled run still carrying `"cancel"` owes that, and recovery finds it
 * (`listOrphanedRuns`). `"cancel-settled"` is what the run's final
 * `failWorkflow` stores then (`FailWorkflowParams.compensationOrigin`); a
 * settled run is never reopened or listed again.
 */
export type CompensationOrigin = "failure" | "cancel" | "cancel-settled";

/** A cancelled run whose cancel no driver has settled yet: its rollback may be owed. */
export function owesCancelRollback(state: {
  readonly status: WorkflowStatus;
  readonly compensationOrigin?: CompensationOrigin;
}): boolean {
  return state.status === "failed" && state.compensationOrigin === "cancel";
}

/** `errorTag` `cancelWorkflow` stores on a cancelled run. */
export const CANCELLED_ERROR_TAG = "WorkflowCancelledError";

/** `error` `cancelWorkflow` stores on a cancelled run. */
export const CANCELLED_ERROR = "Cancelled";

/** True when a run is `failed` because it was cancelled. */
export function isCancelledRun(state: {
  readonly status: WorkflowStatus;
  readonly errorTag?: string;
}): boolean {
  return state.status === "failed" && state.errorTag === CANCELLED_ERROR_TAG;
}

/**
 * `errorTag` of a run an operator ended as failed (Zorya's mark-failed).
 * Store it with `failWorkflow({ errorTag: MARKED_FAILED_ERROR_TAG })`.
 */
export const MARKED_FAILED_ERROR_TAG = "WorkflowMarkedFailedError";

/** True when a run is `failed` because an operator marked it failed. */
export function isMarkedFailedRun(state: {
  readonly status: WorkflowStatus;
  readonly errorTag?: string;
}): boolean {
  return state.status === "failed" && state.errorTag === MARKED_FAILED_ERROR_TAG;
}

/**
 * True when a failed run's failure is a decision, not a crash: it was
 * cancelled or marked failed by an operator. A parent step that reaches
 * such a child again observes its stored failure; a child that failed by
 * itself is run again from scratch when its parent step is retried.
 */
export function isFinalFailedRun(state: {
  readonly status: WorkflowStatus;
  readonly errorTag?: string;
}): boolean {
  return isCancelledRun(state) || isMarkedFailedRun(state);
}

/**
 * The status fields of a run, as returned by `WorkflowStorage.loadWorkflowStatus`:
 * what the runner re-reads between waves to notice a cancel without loading
 * every step row.
 */
export interface WorkflowStatusSnapshot {
  readonly status: WorkflowStatus;
  readonly error?: string;
  readonly errorTag?: string;
}

export type CompensationStatus = "none" | "compensating" | "compensated" | "partial";

export type StepStatus =
  | "pending"
  | "running"
  | "completed"
  | "failed"
  | "skipped"
  | "sleeping"
  | "waiting_for_signal"
  | "compensated"
  | "compensation_failed";

export type StepType = "single" | "map" | "sleep" | "signal";

/**
 * Why this workflow run was started. Stored on the workflow row so the
 * dashboard can filter by source (e.g., "show only manual triggers") and
 * link runs back to whatever produced them without parsing workflow ids
 * or chasing through metadata. `runSourceId` is the id of the producer:
 *  - `"schedule"`  → the `scheduleId`
 *  - `"parent"`    → the parent workflow id
 *  - `"webhook"`   → the webhook name
 *  - `"agent"`     → the agent or thread id
 *  - `"manual"` / `"api"` → no source id (or an operator-supplied tag)
 *
 * String for ergonomics in app code; backends encode as a small int via
 * `RUN_SOURCE_CODES` so the on-disk footprint and index density match a
 * native enum column.
 */
export type RunSource = "manual" | "schedule" | "api" | "webhook" | "parent" | "agent";

export const RUN_SOURCE_CODES = {
  manual: 0,
  schedule: 1,
  api: 2,
  webhook: 3,
  parent: 4,
  agent: 5,
} as const satisfies Record<RunSource, number>;

const RUN_SOURCE_BY_CODE_MAP = new Map<number, RunSource>(
  Object.entries(RUN_SOURCE_CODES).map(([k, v]) => [v, k as RunSource]),
);

export function encodeRunSource(source: RunSource | undefined): number | null {
  if (source === undefined) return null;
  return RUN_SOURCE_CODES[source];
}

export function decodeRunSource(code: number | null | undefined): RunSource | undefined {
  if (code == null) return undefined;
  return RUN_SOURCE_BY_CODE_MAP.get(code);
}

/**
 * Why a run failed.
 *
 * - `tag`: `_tag` of the error that failed the run (a `StepError` from an
 *   executor reports the tag the executor saw); `"WorkflowCancelledError"`
 *   for a cancelled run; `UNTAGGED_FAILURE_TAG` for an untagged defect.
 * - `message`: the error's message, as stored in `error`.
 * - `stepName` / `attempt`: the failed step and the attempt it failed on,
 *   when a step failed the run.
 * - `cause`: the original error. In-process only: present on the failure
 *   `run`/`runSafe`, the hooks and the DLQ see, absent on one derived from
 *   stored state (an error does not survive a storage round trip).
 */
export interface WorkflowFailure {
  readonly tag: string;
  readonly message: string;
  readonly stepName?: string;
  readonly attempt?: number;
  readonly cause?: unknown;
}

/**
 * Where a step is between its settled writes, as `saveStepProgress` stores
 * it (and `WorkflowState.stepProgress` returns it): the one fact a step row
 * does not carry while the step is executing.
 *
 * - `running`: an attempt began at `at`; `holder` is who runs it (a worker
 *   id, or the run's `executorId`) when known.
 * - `backoff`: attempt `attempt` failed at `at` and the next one is due at
 *   `nextAttemptAt`.
 */
export interface StepProgress {
  readonly phase: "running" | "backoff";
  /** The attempt that is running, or that just failed. */
  readonly attempt: number;
  readonly at: Date;
  readonly nextAttemptAt?: Date;
  readonly holder?: string;
}

/** A `StepProgress` as stored: stamped with the run it was written for. */
export interface StoredStepProgress extends StepProgress {
  readonly run: number;
}

export interface WorkflowState<Input = unknown, Result = unknown> {
  readonly workflowId: string;
  readonly workflowName: string;
  readonly workflowType?: string;
  readonly parentWorkflowId?: string;
  readonly namespace?: string;
  /** Stable actor/effective references; authorization is always re-resolved by the host. */
  readonly securityContext?: RunSecurityContext;
  readonly status: WorkflowStatus;
  readonly version?: string;
  readonly run: number;
  readonly input: Input;
  readonly result?: Result;
  readonly error?: string;
  /**
   * `_tag` of the error that failed the run (`failWorkflow`'s `errorTag`),
   * `"WorkflowCancelledError"` for a cancelled run. Absent when the run is
   * not `failed` or the error carried no tag.
   */
  readonly errorTag?: string;
  /**
   * What started the run's rollback (`beginCompensation`'s `origin`), or
   * `"cancel"` on a run `cancelWorkflow` ended. Absent on a run never rolled
   * back or cancelled. See `CompensationOrigin`.
   */
  readonly compensationOrigin?: CompensationOrigin;
  /**
   * Structured reason attached when the workflow ended via a `.tripwire()`
   * step. Present only when `status === "tripwire"`. Opaque payload — the
   * shape is whatever the tripwire step's `reason(prev)` returned.
   */
  readonly tripwire?: unknown;
  /**
   * What kicked this run off (`"schedule"`, `"manual"`, …). See `RunSource`.
   * Stored as a small int on disk for index density.
   */
  readonly runSource?: RunSource;
  /** Producer id corresponding to `runSource`. See `RunSource` for shape. */
  readonly runSourceId?: string;
  readonly metadata?: Record<string, unknown>;
  readonly steps: Record<string, StepState>;
  /** Reset count per step in this run. Missing entries are generation zero. */
  readonly stepGenerations?: Readonly<Record<string, number>>;
  /**
   * Latest `saveStepProgress` record of each step, by step name, stamped with
   * the run it was written for. May hold entries of an earlier run or of steps
   * that have since settled: read it through `deriveWaitingOn`, which discards
   * those. Absent when nothing was recorded.
   */
  readonly stepProgress?: Record<string, StoredStepProgress>;
  readonly workflowAttempt?: number;
  readonly compensationStatus?: CompensationStatus;
  readonly createdAt: Date;
  readonly startedAt?: Date;
  readonly updatedAt: Date;
  readonly completedAt?: Date;
}

/**
 * Lightweight workflow header returned by `listWorkflowSummaries`. Contains
 * every field needed for list-view UIs (status badges, timing columns, filter
 * facets) but omits the large blob fields — `steps`, `input`, `result`,
 * `error` — so the query can skip deserialising those JSON columns entirely.
 *
 * Every `WorkflowState` satisfies this type, so in-memory backends can
 * trivially implement `listWorkflowSummaries` by delegating to `listWorkflows`.
 */
export interface WorkflowSummary {
  readonly workflowId: string;
  readonly workflowName: string;
  readonly workflowType?: string;
  readonly namespace?: string;
  readonly status: WorkflowStatus;
  readonly version?: string;
  readonly run: number;
  readonly runSource?: RunSource;
  readonly runSourceId?: string;
  readonly metadata?: Record<string, unknown>;
  readonly createdAt: Date;
  readonly startedAt?: Date;
  readonly updatedAt: Date;
  readonly completedAt?: Date;
}

/** Summary of a single workflow run — used by loadRunHistory. */
export interface WorkflowRunSummary {
  readonly run: number;
  readonly version?: string;
  readonly status: WorkflowStatus;
  readonly result?: unknown;
  readonly error?: string;
  /** Tripwire reason — present only when `status === "tripwire"`. */
  readonly tripwire?: unknown;
  readonly steps: Record<string, StepState>;
  readonly createdAt: Date;
  readonly startedAt?: Date;
  readonly completedAt?: Date;
}

export interface StepState {
  readonly stepName: string;
  readonly run: number;
  readonly status: StepStatus;
  readonly dependsOn: string[];
  readonly stepType: StepType;
  readonly result?: unknown;
  readonly error?: string;
  /**
   * `_tag` of the error that failed the step (`saveStepFailure`'s
   * `errorTag`). For a `StepError` reported by an executor, the original
   * error's tag. Absent when the step is not `failed` or the error had no tag.
   */
  readonly errorTag?: string;
  readonly startedAt?: Date;
  readonly completedAt?: Date;
  readonly durationMs?: number;
  readonly attempt: number;
  readonly tasks?: StepTaskState[];
  readonly wakeAt?: Date;
  readonly signalName?: string;
  readonly signalTimeoutAt?: Date;
  /**
   * JSON Schema snapshot the suspend point waited on, written by
   * `ctx.validatedSignal(sig)` / `ctx.approval(id)` from
   * `sig.schema.jsonSchema`. The server reads this before delivering
   * any inbound payload and rejects 400 if the payload doesn't match
   * (POST /api/runs/:id/signal + the public signal-token complete
   * route). Stays `undefined` for plain `ctx.signal()` callers — those
   * keep the existing pass-through semantics. Persisted on the suspend
   * record (not on the journal entry) so a SignalType definition
   * change between suspend and delivery doesn't retro-break workflows
   * already waiting.
   */
  readonly signalJsonSchema?: unknown;
  readonly compensationStatus?: "pending" | "compensated" | "compensation_failed";
  readonly compensationError?: string;
  readonly compensatedAt?: Date;
  /**
   * Step-kind-specific audit data written at execution time and
   * queryable directly from storage. Today:
   *   - `.match()` writes `{ matchCase, matchMode }` so prod debugging
   *     ("why did this workflow route to express?") doesn't require
   *     re-running the selector against `prev`.
   * Future step kinds (subworkflow child id, branch direction, guard
   * failure label, state-machine transition) will extend the shape.
   * Stays `undefined` for steps that don't produce audit data.
   */
  readonly metadata?: Record<string, unknown>;
}

/** `StepState.metadata` key naming a completed step whose body did not produce its result. */
export const STEP_OUTCOME_METADATA_KEY = "stepOutcome";

/**
 * Why a completed step's result is not the body's own: `skipped` (`skipWhen`
 * matched, the body never ran) or `fallback` (the last attempt failed and
 * `onFailure` supplied the value).
 */
export type StepOutcomeMarker = "skipped" | "fallback";

/**
 * True for a completed step that a saga rollback leaves alone: it was
 * skipped, or its result is an `onFailure` fallback, so there is no effect
 * of its own to undo.
 */
export function isCompensationExempt(step: StepState): boolean {
  const marker = step.metadata?.[STEP_OUTCOME_METADATA_KEY];
  return marker === "skipped" || marker === "fallback";
}

/**
 * `step` without its compensation-ledger fields (`compensationStatus`,
 * `compensationError`, `compensatedAt`). For storages that keep step rows
 * as documents: `resetSteps` clears the ledger with it, and a ledger write
 * replaces the previous entry.
 */
export function withoutCompensationLedger(step: StepState): StepState {
  const {
    compensationStatus: _status,
    compensationError: _error,
    compensatedAt: _at,
    ...rest
  } = step;
  return rest;
}

export interface StepTaskState {
  readonly taskIndex: number;
  readonly status: StepStatus;
  readonly input?: unknown;
  readonly result?: unknown;
  readonly error?: string;
  readonly startedAt?: Date;
  readonly completedAt?: Date;
  readonly attempt: number;
}

export interface SignalState {
  readonly signalName: string;
  readonly payload: unknown;
  readonly deliveredAt: Date;
}

// ---------------------------------------------------------------------------
// Run-scoped workflow events
// ---------------------------------------------------------------------------

/**
 * Event emitted by `WorkflowStorage.subscribeToWorkflow()` for a specific
 * workflow run. Subscribers receive these as they happen so UIs / CLIs can
 * stream live progress without polling `loadWorkflow`.
 *
 * Emission points:
 *   - `notifyStepStarted` → `step-started` (runner calls this before each
 *     local step body runs; storages without the method emit nothing for
 *     this event)
 *   - `saveStepResult` → `step-completed`
 *   - `saveStepFailure` → `step-failed`
 *   - `completeWorkflow` → `workflow-completed` (terminal — stream closes)
 *   - `failWorkflow` → `workflow-failed` (terminal — stream closes)
 *   - `tripwireWorkflow` → `workflow-tripwire` (terminal — stream closes)
 *
 * The runner's polling fallback (used when the storage lacks native push)
 * can only synthesize completion events from step-row transitions, so
 * `step-started` is only observable on the push path.
 */
export type WorkflowRunEvent =
  | { readonly type: "step-started"; readonly stepName: string; readonly at: Date }
  | {
      readonly type: "step-completed";
      readonly stepName: string;
      readonly result: unknown;
      readonly durationMs: number;
      readonly at: Date;
    }
  | {
      readonly type: "step-failed";
      readonly stepName: string;
      readonly error: string;
      readonly at: Date;
    }
  | { readonly type: "workflow-completed"; readonly result: unknown; readonly at: Date }
  | { readonly type: "workflow-failed"; readonly error: string; readonly at: Date }
  | {
      readonly type: "workflow-tripwire";
      readonly stepName: string;
      readonly reason: unknown;
      readonly at: Date;
    };

// ---------------------------------------------------------------------------
// Step attempt history
// ---------------------------------------------------------------------------

// ---------------------------------------------------------------------------
// Dead letter queue record
// ---------------------------------------------------------------------------

export interface FailedWorkflowRecord {
  readonly workflowId: string;
  readonly workflowName: string;
  readonly input: unknown;
  readonly error: string;
  /** The structured failure (tag, step, attempt); `error` stays for compatibility. */
  readonly failure?: WorkflowFailure;
  readonly failedAt: Date;
  readonly steps: Record<string, StepState>;
  readonly compensatedSteps: string[];
  readonly failedCompensations: { stepName: string; error: string }[];
  readonly metadata?: Record<string, unknown>;
}

// ---------------------------------------------------------------------------
// Step attempt history
// ---------------------------------------------------------------------------

export type StepAttemptType = "execution" | "compensation";

export interface StepAttemptRecord {
  readonly workflowId: string;
  readonly stepName: string;
  readonly attempt: number;
  readonly type: StepAttemptType;
  readonly status: "completed" | "failed";
  readonly result?: unknown;
  readonly error?: string;
  readonly durationMs: number;
  readonly startedAt: Date;
  readonly completedAt: Date;
  /**
   * ID of the entity that processed this attempt — a Zorya worker, an
   * in-process runner, an embedded test harness, etc. Generic naming so
   * non-worker contexts (in-process `runner.run(...)`, scheduler-loop
   * dispatch, scripted tools) can populate it too. Stamped from
   * `WorkflowRunnerConfig.executorId` when the runner has one.
   * Use for operational queries like "which executor handled the failed
   * retry of order-123's charge step?" or per-executor error rates
   * across a rolling deploy.
   */
  readonly executorId?: string;
}

/** Advance each reset step exactly once, retaining unrelated steps in this run. */
export function nextStepGenerations(
  previous: WorkflowState["stepGenerations"] | null,
  stepNames: readonly string[],
): Record<string, number> {
  const generations = new Map(Object.entries(previous ?? {}));
  for (const name of new Set(stepNames)) generations.set(name, (generations.get(name) ?? 0) + 1);
  return Object.fromEntries(generations);
}
