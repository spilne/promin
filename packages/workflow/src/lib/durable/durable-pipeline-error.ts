import type { StepWait } from "./step-waits.ts";
import { TaggedError } from "@spilne/perfect-core";

/**
 * A lazy child's `load` (`LazyChildWorkflow`) answers that the child's
 * definition is gone for good — its version was removed, its backend
 * changed, it was disabled. The call fails with it and a run of the child
 * left in flight is cancelled. Any other error from `load` is taken as
 * transient: nothing is journaled and the parent retries later.
 */
export class ChildWorkflowGoneError extends TaggedError("ChildWorkflowGoneError")<{
  readonly message: string;
}>() {}

/** A workflow-level error (e.g., cycle detected, invalid DAG). */
export class WorkflowError extends TaggedError("WorkflowError")<{
  readonly workflowId: string;
  readonly message: string;
}>() {}

/**
 * A step-level execution error. On the executor path it stands in for an
 * error that could not cross the executor boundary; `errorTag` keeps the
 * original error's `_tag` when the executor reported it.
 */
export class StepError extends TaggedError("StepError")<{
  readonly workflowId: string;
  readonly stepName: string;
  readonly message: string;
  readonly errorTag?: string;
  readonly cause?: unknown;
}>() {}

/**
 * A stored run ended `failed`. Raised by `WorkflowHandle.result()`, which
 * reads the outcome back from storage: `stepName` is the step whose row is
 * `failed`, when there is one, `message` the stored error, and `errorTag`
 * the `_tag` of the error that failed the run, as stored with it (for a
 * `StepError` from an executor, the tag the executor reported).
 */
export class WorkflowFailedError extends TaggedError("WorkflowFailedError")<{
  readonly workflowId: string;
  readonly stepName?: string;
  /** Attempt the failed step failed on. */
  readonly attempt?: number;
  readonly message: string;
  readonly errorTag?: string;
}>() {}

/**
 * The run was cancelled (`handle.cancel()` / `storage.cancelWorkflow`).
 * Raised by the run that was executing when the cancel landed (at the next
 * wave boundary), by a later attempt to run the cancelled workflow again,
 * and by `WorkflowHandle.result()`.
 */
export class WorkflowCancelledError extends TaggedError("WorkflowCancelledError")<{
  readonly workflowId: string;
  readonly message: string;
}>() {}

/**
 * A durable write the run depends on (a step checkpoint, a terminal status
 * write) still failed after its retries. The step body's outcome is not
 * lost but not saved either, so the run stops without compensation and
 * without `failWorkflow`: the row stays `running`, and recovery re-drives
 * it once its lock expires. A step whose result was not saved runs again
 * then (at-least-once).
 */
export class CheckpointError extends TaggedError("CheckpointError")<{
  readonly workflowId: string;
  /** The storage call that failed (`saveStepResult`, `completeWorkflow`, ...). */
  readonly operation: string;
  readonly stepName?: string;
  readonly message: string;
  readonly cause: unknown;
}>() {}

/**
 * The run's workflow lock was lost while it was executing: a heartbeat found
 * the lock held under another fence token, or no heartbeat succeeded for a
 * whole lock duration. The run stops at the next wave boundary without
 * compensation or terminal writes; the new holder re-drives it from
 * storage.
 */
export class WorkflowLockLostError extends TaggedError("WorkflowLockLostError")<{
  readonly workflowId: string;
  readonly message: string;
  readonly cause?: unknown;
}>() {}

/**
 * A driver held a run's lock for longer than `lock.maxHoldMs`. Carried as the
 * `cause` of the `WorkflowLockLostError` the run stops with: the heartbeat
 * stopped extending the lease, so the lock expires and recovery can reclaim
 * the run (a handler that never settles would otherwise keep it forever).
 */
export class WorkflowMaxHoldExceededError extends TaggedError("WorkflowMaxHoldExceededError")<{
  readonly workflowId: string;
  readonly maxHoldMs: number;
  readonly message: string;
}>() {}

/** A storage backend error. */
export class StorageError extends TaggedError("StorageError")<{
  readonly message: string;
  readonly cause?: unknown;
}>() {}

/** Could not acquire a lock on the workflow (already running elsewhere). */
export class WorkflowLockError extends TaggedError("WorkflowLockError")<{
  readonly workflowId: string;
  readonly message: string;
}>() {}

/**
 * A mutating call carried a fence token that doesn't match the current
 * lock holder. Thrown when a stale worker (whose lock expired + was picked
 * up by someone else) tries to commit state after the fact.
 *
 * Expected during normal operation when clocks skew or a step runs long
 * enough to miss its heartbeat; the orchestration should abandon the
 * write and exit — the new holder re-drives the workflow from storage.
 */
export class FenceTokenMismatchError extends TaggedError("FenceTokenMismatchError")<{
  readonly workflowId: string;
  readonly expected: string;
  readonly provided: string;
  readonly message: string;
}>() {}

/** Workflow is suspended (sleeping or waiting for signal). Not a failure — expected state. */
export class WorkflowSuspendedError extends TaggedError("WorkflowSuspendedError")<{
  readonly workflowId: string;
  readonly stepName: string;
  readonly reason: "sleep" | "signal" | "event";
  /** The awaited event, for `reason: "event"`. */
  readonly eventName?: string;
  readonly eventKey?: string;
  /**
   * What the step is parked on. Set by journaled suspends; a `ctx.parallel`
   * collects its branches' waits from here to write the step row once.
   */
  readonly waits?: ReadonlyArray<StepWait>;
  readonly message: string;
}>() {}

/**
 * Signal that the workflow body is requesting a "continue-as-new" — terminate
 * the current execution and start a fresh run under the same workflowId with
 * new input. Thrown by `ctx.continueAsNew(input)` inside a journaled step
 * body. The runner catches it, calls `storage.startFreshRun({ workflowId })`,
 * and re-runs the workflow from scratch with the carried input.
 *
 * Not a failure — the original execution terminates cleanly. Compensations
 * do NOT run (continue-as-new is a clean restart, not rollback).
 */
export class WorkflowContinueAsNewError extends TaggedError("WorkflowContinueAsNewError")<{
  readonly workflowId: string;
  readonly nextInput: unknown;
  readonly message: string;
}>() {}

/** Signal wait timed out. */
export class WorkflowTimeoutError extends TaggedError("WorkflowTimeoutError")<{
  readonly workflowId: string;
  readonly stepName: string;
  readonly message: string;
}>() {}

/** A step exceeded its configured activity timeout. */
export class StepTimeoutError extends TaggedError("StepTimeoutError")<{
  readonly workflowId: string;
  readonly stepName: string;
  readonly timeoutMs: number;
  readonly message: string;
}>() {}

/** The entire workflow exceeded its configured global deadline. */
export class WorkflowDeadlineError extends TaggedError("WorkflowDeadlineError")<{
  readonly workflowId: string;
  readonly timeoutMs: number;
  readonly message: string;
}>() {}

/**
 * A run (or one step) spent more than its declared budget (`workflow({ budget })`).
 * `scope` is `"run"` for the workflow-wide cap, `"step"` for a per-step cap
 * (then `stepName` names the step). Never retried; the run fails and its
 * compensation runs as for any failure.
 */
export class WorkflowBudgetExceededError extends TaggedError("WorkflowBudgetExceededError")<{
  readonly workflowId: string;
  readonly scope: "run" | "step";
  readonly limit: "maxTokens" | "maxCostUsd";
  readonly max: number;
  readonly used: number;
  readonly stepName?: string;
  readonly message: string;
}>() {}

/** Workflow version mismatch — stored version differs from code version. */
export class WorkflowVersionMismatchError extends TaggedError("WorkflowVersionMismatchError")<{
  readonly workflowId: string;
  readonly expected: string;
  readonly actual: string;
  readonly message: string;
}>() {}

/** A caller tried to attach a different identity to an existing durable run. */
export class RunSecurityContextConflictError extends TaggedError(
  "RunSecurityContextConflictError",
)<{
  readonly workflowId: string;
  readonly message: string;
}>() {}

/**
 * `run({ useStoredInput: true })` found no stored run to drive: the caller
 * drives runs created elsewhere and never creates one (it has no input).
 */
export class WorkflowRunNotFoundError extends TaggedError("WorkflowRunNotFoundError")<{
  readonly workflowId: string;
  readonly message: string;
}>() {}

/** A guard precondition failed — the step should not execute. */
export class GuardError extends TaggedError("GuardError")<{
  readonly workflowId: string;
  readonly stepName: string;
  readonly message: string;
}>() {}

/**
 * A journaled activity was replayed while its journal row is still in the
 * `pending` phase — the worker that started it crashed between the pending
 * write and the completion write, so we don't know whether the side effect
 * ran. Thrown for non-idempotent activities (the default) so the workflow
 * halts and the operator can inspect the external system before resuming.
 *
 * Opt in to automatic re-run by passing `idempotent: true` in
 * `ActivityOptions`, which suppresses this error and re-runs the activity.
 */
export class AmbiguousActivityOutcome extends TaggedError("AmbiguousActivityOutcome")<{
  readonly workflowId: string;
  readonly stepName: string;
  readonly activityIndex: number;
  readonly activityName: string;
  readonly message: string;
}>() {}

/**
 * Marker for errors that MUST NOT be retried by the activity retry loop.
 * Intended for business-logic failures (validation errors, "not found",
 * "already exists", policy violations) that won't succeed on retry. When a
 * step body throws a TerminalError inside `ctx.activity(..., { retry: ... })`,
 * the retry loop exits immediately and the activity is journaled as Failure.
 *
 * Throw from user code like `throw new TerminalError({ message: "..." })`.
 */
export class TerminalError extends TaggedError("TerminalError")<{
  readonly message: string;
  readonly cause?: unknown;
}>() {}

/**
 * Marker for errors that SHOULD be retried by the activity retry loop —
 * forces retry even when a user-supplied `retryable` predicate would reject.
 * Useful for transient infra failures (timeouts, 5xx responses, connection
 * drops) the retry loop should always take another shot at.
 */
export class RetryableError extends TaggedError("RetryableError")<{
  readonly message: string;
  readonly cause?: unknown;
}>() {}

/**
 * A `.tripwire()` step fired — the workflow ended early with a structured
 * reason. Not a failure; an intentional short-circuit. `reason` carries the
 * payload returned by the tripwire step's `reason(prev)` function.
 *
 * Thrown from `run()` so callers who want typed access to the reason can
 * check `error instanceof WorkflowTripwireError`. Callers that prefer a
 * non-throwing interface use `runSafe()` and inspect `.error`.
 */
export class WorkflowTripwireError extends TaggedError("WorkflowTripwireError")<{
  readonly workflowId: string;
  readonly stepName: string;
  readonly reason: unknown;
  readonly message: string;
}>() {}

/**
 * A `.tripwire()` step fired but the configured `WorkflowStorage` does not
 * implement `tripwireWorkflow`. Surfaces the capability gap at the fire
 * site instead of silently corrupting state or falling back to `failed`.
 */
export class TripwireStorageMissingError extends TaggedError("TripwireStorageMissingError")<{
  readonly workflowId: string;
  readonly stepName: string;
  readonly message: string;
}>() {}

/**
 * A `.dowhile()` / `.dountil()` loop exceeded its configured maximum
 * iteration count without the exit condition being satisfied. Default cap
 * is 100 iterations; override with the `maxIterations` option. Thrown as a
 * step failure so the surrounding workflow retry / compensation policy
 * applies.
 */
export class LoopLimitExceededError extends TaggedError("LoopLimitExceededError")<{
  readonly workflowId: string;
  readonly stepName: string;
  readonly maxIterations: number;
  readonly message: string;
}>() {}
