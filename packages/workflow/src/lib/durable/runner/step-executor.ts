// ---------------------------------------------------------------------------
// StepExecutor — the pluggable "run a single step body" boundary, plus the
// in-process implementation. When a runner is configured with an executor,
// the DAG executor hands every ready step to it (in-process, queue-
// dispatched, remote worker) instead of running the body inline. The shape
// is request/response.
// ---------------------------------------------------------------------------

import { SystemWallClock, type WallClock } from "../../shared/wall-clock.ts";
import type { StepDefinition, StepRuntime, Workflow } from "../durable-pipeline.ts";
import type {
  WorkflowContinueAsNewError,
  WorkflowSuspendedError,
} from "../durable-pipeline-error.ts";
import type { StepProgress } from "../workflow-state.ts";
import type { WorkflowStorage } from "../workflow-storage.ts";
import type { WorkflowWait } from "../workflow-waits.ts";
import type { OrchestrationRuntime } from "./orchestration-context.ts";
import { runChildWorkflow } from "./orchestrate.ts";
import { errorMessage, runStepBody, type StepAttemptFailure } from "./step-body.ts";

export interface StepExecutionRequest {
  readonly workflowId: string;
  readonly stepName: string;
  readonly input: unknown;
  /**
   * The run's results so far, by step name (codec-encoded). In-process
   * executors hand it to the step's body; an executor that ships the step
   * elsewhere sends only the step's declared dependencies (`dependsOn` of
   * `definition`).
   */
  readonly prevResults: Record<string, unknown>;
  /** Durable reset count for this step within the current run. */
  readonly generation?: number;
  readonly attempt: number;
  /**
   * The step's definition, as the runner drives it: its `dependsOn`, its
   * `codec` and its `timeoutMs` / `retry` / `onFailure` policies. Set by the
   * runner; never serialized. Executors that run the step body elsewhere
   * (the step queue) apply the policies around their remote attempts, so
   * a step behaves as it does inline. `InProcessStepExecutor` uses the
   * definition it is bound to.
   */
  readonly definition?: StepDefinition;
  /** Capabilities the step requires — forwarded to capability-aware workers. */
  readonly needs?: readonly string[];
  readonly priority?: number;
  /**
   * W3C `traceparent` of the step attempt's span, when the runner has a
   * tracer that provides one. Queue-backed executors store it with the
   * task (`StepTask.metadata.traceparent`) so the worker can join the trace.
   */
  readonly traceparent?: string;
  /**
   * Version of the definition driving the run. Forwarded to the step queue
   * so version-pinned workers (`supportedVersions`) only claim their own.
   */
  readonly version?: string;
  /**
   * Resolved per-task concurrency cap, computed by the coordinator from
   * the workflow / step queue config (step-level wins over workflow-level).
   * Forwarded to the step queue so `claim()` can enforce against currently-
   * running tasks with the same `(scope, key)` tuple.
   */
  readonly concurrencyKey?: string;
  readonly concurrencyScope?: string;
  readonly concurrencyLimit?: number;
  /**
   * Resolved rate-limit / concurrency group (see `StepGroupOption`),
   * forwarded to the step queue, which enforces it across workers.
   */
  readonly group?: {
    readonly groupName: string;
    readonly groupMaxConcurrent?: number;
    readonly groupMaxStarts?: number;
    readonly groupWindowMs?: number;
    readonly fairnessKey?: string;
  };
  /**
   * In-process runtime of the run that issued the request: clock, fence
   * guard, child runner, stored step row, version and patches. Set by the
   * runner; never serialized, so queue-backed executors ignore it and
   * `InProcessStepExecutor` falls back to its own config without it.
   */
  readonly runtime?: StepRuntime;
  /**
   * Aborted when another step of the same wave fails. Advisory: the runner
   * still waits for this step's result and records whatever it reports,
   * so an executor that stops early reports the step as failed. The in-process
   * executor hands it to the step body as `ctx.signal` (a body that ignores it
   * runs to completion); a queued task cannot be recalled.
   */
  readonly signal?: AbortSignal;
  /**
   * Reports what the step is doing between its settled writes: call it when
   * an attempt starts running (`holder`: who runs it; the runner's `executorId` when left out) and when a failed
   * attempt goes into retry backoff. Advisory and fire-and-forget: it never
   * throws, and an executor that does not call it only loses the run's
   * `activity` / `retry-backoff` entries in `waitingOn`. Set by the runner on
   * storage that records progress (`stepProgress`); never serialized.
   */
  readonly progress?: (progress: StepProgress) => void;
}

/**
 * Fields an executor reports for a step that settled (completed or
 * failed). All optional: a minimal executor reports none of them.
 */
interface StepExecutionReport {
  readonly metadata?: Record<string, unknown>;
  /**
   * Who ran the last attempt (a worker id), for its attempt row. Default:
   * the runner's own `executorId`.
   */
  readonly executorId?: string;
  /** Attempt number of the last invocation. Default: the request's `attempt`. */
  readonly attempt?: number;
  /** Attempts that failed before the last one (or including it, when `onFailure` absorbed it), oldest first. */
  readonly failedAttempts?: readonly StepAttemptFailure[];
}

/**
 * How a step settled, as reported by a `StepExecutor`. `kind` tells a
 * failure apart from control flow: `"suspended"` (the step is sleeping or
 * waiting for a signal) and `"continue-as-new"` unwind the run without
 * failing it. A failure without `kind` is a failure.
 */
export type StepExecutionResult =
  | (StepExecutionReport & {
      readonly ok: true;
      readonly kind?: "completed";
      /** Codec-encoded result. */
      readonly result: unknown;
    })
  | (StepExecutionReport & {
      readonly ok: false;
      readonly kind?: "failed";
      /** Error message. */
      readonly error: string;
      /** `_tag` of the original error, when it had one. */
      readonly errorTag?: string;
      /**
       * The original error, from executors that run in-process. Never
       * serialized; when set, the run fails with it exactly as the inline
       * path would.
       */
      readonly cause?: unknown;
    })
  | {
      readonly ok: false;
      readonly kind: "suspended";
      readonly reason: "sleep" | "signal" | "event";
      readonly message?: string;
      /** The original `WorkflowSuspendedError`, from in-process executors. */
      readonly cause?: unknown;
    }
  | {
      readonly ok: false;
      readonly kind: "continue-as-new";
      /** Input of the next run. */
      readonly nextInput: unknown;
      readonly message?: string;
      /** The original `WorkflowContinueAsNewError`, from in-process executors. */
      readonly cause?: unknown;
    };

/** Refuse a legacy bulk discard before any checkpoint can be cleared. */
export async function prepareSettledCleanup(params: {
  readonly executor?: StepExecutor;
  readonly workflowId: string;
  readonly stepNames: readonly string[];
}): Promise<() => Promise<void>> {
  const { executor, workflowId, stepNames } = params;
  if (executor?.prepareDiscardSettled) {
    return executor.prepareDiscardSettled({ workflowId, stepNames });
  }
  if (executor?.discardSettled) {
    throw new Error(
      `Cannot resume "${workflowId}" safely. Implement prepareDiscardSettled on the step executor.`,
    );
  }
  return async () => {};
}

export interface StepExecutor {
  /**
   * Run a single step body and return its terminal result. Implementations
   * are responsible for applying step-level retry (since the policy is owned
   * by the step definition, which `req.definition` carries), per-step
   * timeout, and onFailure strategy, with the inline semantics —
   * the runner only decides *when* to invoke `executeStep` based on the DAG
   * ready-set, workflow-level retry, compensation, etc.
   *
   * Errors should be surfaced as `{ ok: false, error }` rather than thrown,
   * and suspension / continue-as-new as `{ ok: false, kind }`, so the
   * runner's state machine can branch uniformly across in-process and
   * remote executors. A thrown error is treated as the step's failure
   * (a thrown suspension or continue-as-new keeps its meaning).
   */
  executeStep(req: StepExecutionRequest): Promise<StepExecutionResult>;
  /**
   * Executors bound to one definition (like `InProcessStepExecutor`)
   * return an executor for `workflow` with the same configuration. The
   * runner calls it when the executor drives a different definition: a
   * version-drained run or a child workflow. Definition-agnostic
   * executors (queue-backed) leave it out and are reused as-is.
   */
  forWorkflow?(workflow: Workflow<unknown, unknown>): StepExecutor;
  /**
   * Snapshot outcomes without mutating them. Only invoke the returned cleanup
   * after the fenced reset succeeds. It must never discard a replacement task.
   */
  prepareDiscardSettled?(params: {
    readonly workflowId: string;
    readonly stepNames: readonly string[];
  }): Promise<() => Promise<void>>;
  /** @deprecated Implement prepareDiscardSettled for safe resume. */
  discardSettled?(params: {
    readonly workflowId: string;
    readonly stepNames: readonly string[];
  }): Promise<void>;
  /**
   * Waits of a live run that no step row records: a queued step its
   * rate-limit / concurrency group is holding back (`kind: "step-queue"`).
   * `getStatus` merges them into `waitingOn`. Queue-backed executors read
   * them from the shared queue, so any process answers.
   */
  queuedWaits?(params: { readonly workflowId: string }): Promise<WorkflowWait[]>;
}

/**
 * Runs a single step body in-process: applies per-step timeout, retry, and
 * onFailure strategy, then returns the encoded result. Used by the
 * distributed worker so each worker node executes only the steps it claims
 * from the queue, without running the full orchestration loop.
 *
 * Step bodies get the request's `runtime` when the runner supplies one.
 * Without it (a worker running a claimed task), they get this executor's
 * clock, the bound definition's version and patches, and a child runner on
 * this executor's storage and clock; storage writes are then unfenced.
 *
 * Never throws for a step's own outcome: suspension and continue-as-new are
 * reported by `kind`, and failures (defects included) carry the original
 * error as `cause` plus its `errorTag`.
 */
export class InProcessStepExecutor implements StepExecutor {
  private readonly workflow: Workflow<unknown, unknown>;
  private readonly storage: WorkflowStorage;
  private readonly clock: WallClock;
  private readonly singleAttempt: boolean;
  /** The workflow's steps by name, built on first use. */
  private stepsByName: Map<string, StepDefinition> | undefined;

  constructor(config: {
    workflow: Workflow<unknown, unknown>;
    storage: WorkflowStorage;
    /** Time source for step retry backoff. Default: `SystemWallClock`. */
    clock?: WallClock;
    /**
     * Run exactly one attempt per request, under the step's `timeoutMs`
     * only: no `retry`, no `onFailure`. For a queue worker that runs a
     * claimed task's attempt while the coordinator that enqueued it applies
     * retry and `onFailure` across attempts. Default: false.
     */
    singleAttempt?: boolean;
  }) {
    this.workflow = config.workflow;
    this.storage = config.storage;
    this.clock = config.clock ?? SystemWallClock;
    this.singleAttempt = config.singleAttempt ?? false;
  }

  forWorkflow(workflow: Workflow<unknown, unknown>): StepExecutor {
    if (workflow === this.workflow) return this;
    return new InProcessStepExecutor({
      workflow,
      storage: this.storage,
      clock: this.clock,
      singleAttempt: this.singleAttempt,
    });
  }

  async executeStep(req: StepExecutionRequest): Promise<StepExecutionResult> {
    this.stepsByName ??= new Map(this.workflow._definition.steps.map((s) => [s.name, s]));
    const bound = this.stepsByName.get(req.stepName);
    if (!bound) {
      return {
        ok: false,
        kind: "failed",
        error: `Step "${req.stepName}" not found in workflow "${this.workflow.name}"`,
      };
    }

    // The runner's definition carries the resolved default timeout; the
    // bound one is the raw registration.
    const withTimeout: StepDefinition =
      bound.timeoutMs === undefined && req.definition?.timeoutMs !== undefined
        ? { ...bound, timeoutMs: req.definition.timeoutMs }
        : bound;
    const stepDef: StepDefinition = this.singleAttempt
      ? { ...withTimeout, retry: undefined, onFailure: undefined }
      : withTimeout;
    const runtime = this.runtimeFor(req);
    const clock = runtime.clock ?? this.clock;
    const body = await runStepBody({
      stepDef,
      workflowId: req.workflowId,
      clock,
      firstAttempt: req.attempt,
      ...(req.runtime?.signal && { retrySignal: req.runtime.signal }),
      ...(req.progress !== undefined && {
        onAttemptStart: ({ attempt, startedAt }) =>
          req.progress!({ phase: "running", attempt, at: startedAt }),
        onRetryScheduled: ({ attempt, at }) =>
          req.progress!({ phase: "backoff", attempt, at: clock.now(), nextAttemptAt: at }),
      }),
      ...((req.signal ?? runtime.signal) !== undefined && {
        signal: (req.signal ?? runtime.signal)!,
      }),
      execute: ({ attempt, metadataRef, signal }) =>
        stepDef.execute({
          ...runtime,
          clock,
          input: req.input,
          results: req.prevResults,
          workflowId: req.workflowId,
          storage: this.storage,
          attemptRef: { current: attempt },
          metadataRef,
          ...(req.runtime?.signal && { runSignal: req.runtime.signal }),
          signal,
        }),
    });

    switch (body.kind) {
      case "completed":
        return {
          ok: true,
          result: body.result,
          metadata: body.metadata,
          attempt: body.attempt,
          failedAttempts: body.failedAttempts,
        };
      case "failed": {
        const errorTag = (body.error as { _tag?: unknown } | null | undefined)?._tag;
        return {
          ok: false,
          kind: "failed",
          error: errorMessage(body.error),
          ...(typeof errorTag === "string" && { errorTag }),
          cause: body.error,
          metadata: body.metadata,
          attempt: body.attempt,
          failedAttempts: body.failedAttempts,
        };
      }
      case "suspended": {
        const suspended = body.error as WorkflowSuspendedError;
        return {
          ok: false,
          kind: "suspended",
          reason: suspended.reason,
          message: suspended.message,
          cause: body.error,
        };
      }
      case "continue-as-new": {
        const next = body.error as WorkflowContinueAsNewError;
        return {
          ok: false,
          kind: "continue-as-new",
          nextInput: next.nextInput,
          message: next.message,
          cause: body.error,
        };
      }
    }
  }

  /** The request's runtime, or this executor's own when the runner sent none. */
  private runtimeFor(req: StepExecutionRequest): StepRuntime {
    if (req.runtime) return req.runtime;
    const def = this.workflow._definition;
    const runtime: OrchestrationRuntime = { storage: this.storage, clock: this.clock };
    return {
      clock: this.clock,
      ...(this.workflow.version !== undefined && { workflowVersion: this.workflow.version }),
      ...(def.patches !== undefined && { patches: def.patches }),
      runChild: (child) =>
        runChildWorkflow({ runtime, parentWorkflowId: req.workflowId, ...child }),
    };
  }
}
