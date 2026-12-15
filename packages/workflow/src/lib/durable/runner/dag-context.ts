// ---------------------------------------------------------------------------
// DAG execution types — the context the DAG executor and its waves run
// against, the settled wave, and the executor's result union, plus
// the per-step runtime both waves hand to step bodies.
// ---------------------------------------------------------------------------

import type { WallClock } from "../../shared/wall-clock.ts";
import type {
  RunChildWorkflow,
  StepDefinition,
  StepRuntime,
  WorkflowHooks,
  WorkflowQueueConfig,
} from "../durable-pipeline.ts";
import { addUsage, ZERO_USAGE, type UsageTotals, type WorkflowBudget } from "../budget.ts";
import type { WorkflowMetadataRef } from "../step-definition.ts";
import type { StepState, WorkflowStatusSnapshot } from "../workflow-state.ts";
import type { FenceGuard, WorkflowStorage } from "../workflow-storage.ts";
import type { WorkflowTraceRef, WorkflowTracer } from "../workflow-tracer.ts";
import type { StepOutcome } from "./step-checkpoint.ts";
import type { StepExecutor } from "./step-executor.ts";

/**
 * Slice of the workflow-runtime state the DAG executor needs. A strict
 * subset of the broader orchestration context so callers that only want
 * to drive the DAG (without the surrounding lock / retry / compensation
 * loop) don't need to construct unused fields.
 */
export interface DagExecutionContext {
  readonly storage: WorkflowStorage;
  readonly steps: ReadonlyArray<StepDefinition>;
  readonly hooks?: WorkflowHooks;
  readonly timeoutMs?: number;
  /** The workflow's budget (`workflow({ budget })`). */
  readonly budget?: WorkflowBudget;
  /**
   * Receives the run's usage (sum of its step rows) whenever the DAG executor
   * folds in a settled step; read by the run-end trace.
   */
  readonly usageRef?: { current?: UsageTotals };
  /**
   * Workflow name + workflow-level queue config — needed to derive a
   * task's `(concurrencyScope, concurrencyKey, concurrencyLimit)` triple
   * at enqueue time. The DAG context is the lowest layer that still has
   * both the input under run and the workflow-level config in scope.
   */
  readonly workflowName?: string;
  readonly workflowQueue?: WorkflowQueueConfig<unknown>;
  /**
   * Fence guard for mutating writes. Captured by the orchestration loop
   * after `tryLock` and threaded into every `saveStepResult` /
   * `saveStepFailure` / `saveStepAttempt` call so a stale holder that
   * wakes up past lock expiry is rejected by the backend. `undefined`
   * on backends without fencing or when the caller is running a
   * sub-DAG outside a lock.
   */
  readonly guard?: FenceGuard;
  /**
   * Pluggable step executor. When set, step bodies run through this executor
   * instead of the inline Eff execution. `undefined` preserves the existing
   * in-process path.
   */
  readonly stepExecutor?: StepExecutor;
  /** Time source. Drives deadline checks and step durations. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
  /**
   * Identifier of the executor running this DAG execution. Stamped on each
   * `StepAttemptRecord` so the audit trail attributes the attempt to who
   * actually ran it (worker id, in-process pid, etc.). Threaded down from
   * `WorkflowOrchestrationContext.executorId`.
   */
  readonly executorId?: string;
  /** The run number (`WorkflowState.run`) being driven. */
  readonly run?: number;
  readonly stepGenerations?: Readonly<Record<string, number>>;
  /**
   * Version of the definition driving this run. Handed to steps
   * (`ExecuteParams.workflowVersion`) and stamped on executor requests
   * (`StepExecutionRequest.version`) so version-pinned workers filter on it.
   */
  readonly workflowVersion?: string;
  /** Patch names active in the definition driving this run (`ExecuteParams.patches`). */
  readonly patches?: readonly string[];
  /** Runs a child workflow of this run on its runtime (`ExecuteParams.runChild`). */
  readonly runChild?: RunChildWorkflow;
  /**
   * Aborted once the run's lock is lost (`LockContext.signal`). The DAG
   * executor stops at the next wave boundary, and executor waves pass it on
   * to their steps' `StepExecutionRequest.signal`.
   */
  readonly signal?: AbortSignal;
  /** Lifecycle tracer; with it set, `traceRef` identifies the run its events belong to. */
  readonly tracer?: WorkflowTracer;
  readonly traceRef?: WorkflowTraceRef;
}

/**
 * The runtime fields of `ExecuteParams` for one step of a wave: the run's
 * clock, fence guard, child runner, version and patches, plus the step's
 * stored row as of the last load of the run and the run's metadata.
 */
export function stepRuntimeFor(params: {
  readonly ctx: DagExecutionContext;
  readonly clock: WallClock;
  readonly stepStates: Readonly<Record<string, StepState>>;
  readonly stepName: string;
  readonly workflowMetadata?: WorkflowMetadataRef;
  /** Usage of the run's settled steps (`WaveParams.usageByStep`). */
  readonly usageByStep?: ReadonlyMap<string, UsageTotals>;
}): StepRuntime {
  const { ctx, clock } = params;
  let priorRunUsage: UsageTotals | undefined;
  if (ctx.budget !== undefined && params.usageByStep !== undefined) {
    for (const [name, usage] of params.usageByStep) {
      if (name !== params.stepName) priorRunUsage = addUsage(priorRunUsage ?? ZERO_USAGE, usage);
    }
  }
  return {
    clock,
    ...(ctx.budget !== undefined && { budget: ctx.budget }),
    ...(priorRunUsage !== undefined && { priorRunUsage }),
    ...(ctx.signal !== undefined && { signal: ctx.signal }),
    stepState: params.stepStates[params.stepName] ?? null,
    ...(params.workflowMetadata !== undefined && { workflowMetadata: params.workflowMetadata }),
    ...(ctx.guard !== undefined && { guard: ctx.guard }),
    ...(ctx.runChild !== undefined && { runChild: ctx.runChild }),
    ...(ctx.workflowVersion !== undefined && { workflowVersion: ctx.workflowVersion }),
    ...(ctx.patches !== undefined && { patches: ctx.patches }),
    ...(ctx.run !== undefined && { run: ctx.run }),
  };
}

/**
 * A settled wave: one checkpointed outcome per ready step, in ready order.
 * Every step settles before the wave returns; a failing step never cuts
 * its siblings short.
 */
export interface WaveOutcome {
  readonly outcomes: StepOutcome[];
  /**
   * The run's status as read by the wave's checkpoint writes, when every
   * step's checkpoint read it (`null`: the run was not found), so the next
   * wave can skip its own status read. Absent when any step's checkpoint
   * did not read it.
   */
  readonly runStatus?: WorkflowStatusSnapshot | null;
}

/** Inputs shared by both wave implementations. */
export interface WaveParams {
  readonly ctx: DagExecutionContext;
  readonly workflowId: string;
  readonly input: unknown;
  readonly readySteps: StepDefinition[];
  /**
   * Decoded results of completed steps, keyed by step name. The run's own
   * map, shared by every step of the wave and never copied: steps read it,
   * and only the DAG executor adds to it, between waves.
   */
  readonly results: Record<string, unknown>;
  /** Tracks attempt numbers per step — shared across workflow retries so counters keep incrementing. */
  readonly stepAttempts: Map<string, number>;
  readonly clock: WallClock;
  /** Stored step rows as of the run's last load, keyed by step name. */
  readonly stepStates: Readonly<Record<string, StepState>>;
  /** The run's metadata, when the run was loaded (see `StepRuntime.workflowMetadata`). */
  readonly workflowMetadata?: WorkflowMetadataRef;
  /**
   * Each ready step's pending `step-started` notice (never rejects).
   * A step's outcome is not written before its notice settles, so the
   * notice reaches subscribers first. `undefined` when the storage has no
   * `notifyStepStarted`.
   */
  readonly stepStarted?: ReadonlyMap<string, Promise<void>>;
  /**
   * Usage stored by the run's settled steps (earlier waves and the stored
   * rows), by step name. Only read when the workflow has a budget.
   */
  readonly usageByStep?: ReadonlyMap<string, UsageTotals>;
}

/** Failure outcome of `executeWorkflowDag` (suspension and continue-as-new included). */
export type DagExecutionFailure = {
  success: false;
  error: unknown;
  suspension: boolean;
  continueAsNew?: boolean;
};

/** Outcome of `executeWorkflowDag`. */
export type DagExecutionResult =
  | { success: true; result: unknown }
  | DagExecutionFailure
  | { success: false; tripwire: true; stepName: string; reason: unknown };
