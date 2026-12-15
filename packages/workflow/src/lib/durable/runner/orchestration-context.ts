// ---------------------------------------------------------------------------
// Orchestration context — the full per-run state the orchestration loop
// needs: the workflow definition's knobs plus the runtime (storage, clock,
// step executor, executor id, hooks), and the one factory that builds it.
// ---------------------------------------------------------------------------

import type { WorkflowBudget } from "../budget.ts";
import type { Sinkable } from "../../shared/streamable.ts";
import type { WorkflowRetryPolicy } from "../../shared/retry-policy.ts";
import type { WallClock } from "../../shared/wall-clock.ts";
import type {
  CompensateConfig,
  IdempotencyConfig,
  StepDefinition,
  Workflow,
  WorkflowHooks,
  WorkflowQueueConfig,
} from "../durable-pipeline.ts";
import type { WorkflowStorage } from "../workflow-storage.ts";
import type { FailedWorkflowRecord } from "../workflow-state.ts";
import { withDefaultStepTimeout } from "../step-policy.ts";
import type { WorkflowTracer } from "../workflow-tracer.ts";
import type { StepExecutor } from "./step-executor.ts";
import type { WorkflowRunAdmissionGuard } from "../workflow-runner.ts";

/** The run lock's lease, as `WorkflowRunnerConfig.lock` sets it. */
export interface RunLockOptions {
  /**
   * Lease length (ms): a driver that stops heartbeating loses the run this
   * long after its last heartbeat. Default: 120 000.
   */
  readonly durationMs?: number;
  /** How often the driver extends the lease (ms). Default: 30 000. */
  readonly heartbeatIntervalMs?: number;
  /**
   * Longest a driver may hold one run's lock (ms). Past it the heartbeat
   * stops, the run stops with `WorkflowLockLostError` (cause
   * `WorkflowMaxHoldExceededError`) and the fenced lock is released, so
   * recovery can reclaim a run whose step handler never settles without
   * waiting for lease expiry. Default: unbounded.
   * Set it above the longest run you expect: a legitimately long run is
   * stopped too (and re-driven from its checkpoints).
   */
  readonly maxHoldMs?: number;
  /**
   * Release and return on lock loss even when user code ignores abort.
   * Queue-worker hosts use this to free capacity; default runners leave it
   * off so compensation and tracing finish at their established safe points.
   */
  readonly detachOnLockLoss?: boolean;
  /** With `detachOnLockLoss`: told about user code left running after a lock loss (see `withLock`). */
  readonly onDetach?: (params: {
    readonly workflowId: string;
    readonly work: Promise<unknown>;
  }) => void;
}

/**
 * Full workflow-runtime state the orchestration loop needs. A superset
 * of DagExecutionContext — adds the lock / retry / compensation / DLQ
 * / idempotency / version knobs that live outside the DAG executor.
 * Built by `orchestrationContextFor()` for every run, drain and child.
 */
export interface WorkflowOrchestrationContext {
  readonly parseInput?: (value: unknown) => unknown;
  readonly storage: WorkflowStorage;
  readonly name: string;
  readonly version?: string;
  readonly type?: string;
  readonly metadata?: Record<string, unknown>;
  readonly steps: ReadonlyArray<StepDefinition>;
  readonly retry?: WorkflowRetryPolicy;
  readonly compensateConfig?: CompensateConfig;
  readonly dlq?: Sinkable<FailedWorkflowRecord>;
  readonly idempotency?: IdempotencyConfig;
  readonly timeoutMs?: number;
  /** The workflow's budget (`workflow({ budget })`). */
  readonly budget?: WorkflowBudget;
  readonly onVersionMismatch: "strict" | "drain";
  readonly previousVersions?: ReadonlyArray<Workflow<unknown, unknown>>;
  readonly hooks?: WorkflowHooks;
  /**
   * Workflow-level queue concurrency cap. Stamped onto every dispatched
   * step task; step-level `StepDefinition.queue` overrides for that step.
   */
  readonly queue?: WorkflowQueueConfig<unknown>;
  /**
   * Pluggable step executor. Threaded through to `DagExecutionContext` so
   * the DAG loop delegates step bodies to the configured executor.
   */
  readonly stepExecutor?: StepExecutor;
  /**
   * Time source. Drives workflow start/deadline math, idempotency TTL
   * comparisons, step duration tracking, retry/compensation backoff sleeps,
   * and the `withLock` heartbeat interval. Defaults to `SystemWallClock` when
   * omitted — callers building contexts by hand should only override it
   * for tests.
   */
  readonly clock?: WallClock;
  /**
   * Identifier of the executor running this orchestration (worker id,
   * process id, "in-process", etc.). Stamped on each StepAttemptRecord
   * so the audit trail attributes the attempt to who actually ran it.
   */
  readonly executorId?: string;
  /**
   * Patch names active in the definition driving this run. Handed to every
   * step as `ExecuteParams.patches`.
   */
  readonly patches?: readonly string[];
  /**
   * Runner-level hooks (`WorkflowRunnerConfig.hooks`), kept apart from the
   * resolved `hooks` so child runs resolve them against their own
   * definition's hooks.
   */
  readonly runnerHooks?: WorkflowHooks;
  /** The run lock's lease. Inherited by drains and child runs. */
  readonly lock?: RunLockOptions;
  /** Runner-level `defaultStepTimeoutMs`, kept for the runs this one starts. */
  readonly defaultStepTimeoutMs?: number | null;
  /** Lifecycle tracer. Inherited by drains and child runs. */
  readonly tracer?: WorkflowTracer;
  /** Host admission check inherited by drains and child workflows. */
  readonly runAdmissionGuard?: WorkflowRunAdmissionGuard;
  /** Exact workflow identities explicitly exempted by their trusted owner. */
  readonly runAdmissionExemptions?: WeakSet<Workflow<unknown, unknown>>;
  /** Whether this exact definition was explicitly exempted. */
  readonly runAdmissionExempt?: boolean;
}

/**
 * What a run inherits from whoever drives it: the runner, the run a version
 * drain takes over, or a parent run launching a child.
 */
export interface OrchestrationRuntime {
  readonly storage: WorkflowStorage;
  readonly clock?: WallClock;
  /**
   * Step executor. A definition-bound executor (one implementing
   * `forWorkflow`) is rebound to the workflow the context is built for.
   */
  readonly stepExecutor?: StepExecutor;
  readonly executorId?: string;
  /** Runner-level hooks. Win over the definition's own hooks. */
  readonly hooks?: WorkflowHooks;
  /** The run lock's lease. */
  readonly lock?: RunLockOptions;
  /**
   * Timeout for steps that set none (see `WorkflowRunnerConfig.defaultStepTimeoutMs`).
   * The workflow's own `defaultStepTimeoutMs` wins over it.
   */
  readonly defaultStepTimeoutMs?: number | null;
  /** Lifecycle tracer (see `WorkflowTracer`). */
  readonly tracer?: WorkflowTracer;
  /** Host admission check inherited by drains and child workflows. */
  readonly runAdmissionGuard?: WorkflowRunAdmissionGuard;
  /** Exact workflow identities explicitly exempted by their trusted owner. */
  readonly runAdmissionExemptions?: WeakSet<Workflow<unknown, unknown>>;
}

/**
 * Build the orchestration context for running `workflow` on `runtime`. The
 * one place a definition's knobs and the runtime are combined: the runner's
 * `run`, a version drain and every child run go through it, so all of them
 * see the same clock, step executor, executor id and hooks.
 *
 * `hooks` replaces the resolved hooks outright (a version drain keeps the
 * hooks of the run it takes over).
 */
export function orchestrationContextFor(params: {
  readonly workflow: Workflow<unknown, unknown>;
  readonly runtime: OrchestrationRuntime;
  readonly hooks?: WorkflowHooks;
  /** Per-run metadata layered over the definition's metadata. */
  readonly metadata?: Readonly<Record<string, unknown>>;
}): WorkflowOrchestrationContext {
  const { workflow, runtime } = params;
  const def = workflow._definition;
  const stepExecutor = runtime.stepExecutor?.forWorkflow?.(workflow) ?? runtime.stepExecutor;
  return {
    storage: runtime.storage,
    name: workflow.name,
    version: workflow.version,
    idempotency: workflow.idempotency,
    parseInput: def.parseInput,
    type: def.type,
    metadata:
      params.metadata !== undefined ? { ...def.metadata, ...params.metadata } : def.metadata,
    steps: withDefaultStepTimeout({
      steps: def.steps,
      defaultMs:
        def.defaultStepTimeoutMs !== undefined
          ? def.defaultStepTimeoutMs
          : runtime.defaultStepTimeoutMs,
    }),
    retry: def.retry,
    compensateConfig: def.compensateConfig,
    dlq: def.dlq,
    timeoutMs: def.timeoutMs,
    ...(def.budget !== undefined && { budget: def.budget }),
    onVersionMismatch: def.onVersionMismatch,
    previousVersions: def.previousVersions,
    hooks: params.hooks ?? runtime.hooks ?? def.hooks,
    queue: def.queue,
    patches: def.patches,
    ...(stepExecutor !== undefined && { stepExecutor }),
    ...(runtime.clock !== undefined && { clock: runtime.clock }),
    ...(runtime.executorId !== undefined && { executorId: runtime.executorId }),
    ...(runtime.hooks !== undefined && { runnerHooks: runtime.hooks }),
    ...(runtime.lock !== undefined && { lock: runtime.lock }),
    ...(runtime.defaultStepTimeoutMs !== undefined && {
      defaultStepTimeoutMs: runtime.defaultStepTimeoutMs,
    }),
    ...(runtime.tracer !== undefined && { tracer: runtime.tracer }),
    ...(runtime.runAdmissionGuard !== undefined && {
      runAdmissionGuard: runtime.runAdmissionGuard,
    }),
    ...(runtime.runAdmissionExemptions !== undefined && {
      runAdmissionExemptions: runtime.runAdmissionExemptions,
      runAdmissionExempt: runtime.runAdmissionExemptions.has(workflow),
    }),
  };
}

/** The runtime a context hands on to the runs it starts (drains, children). */
export function runtimeOf(ctx: WorkflowOrchestrationContext): OrchestrationRuntime {
  const { stepExecutor } = ctx;
  return {
    storage: ctx.storage,
    ...(ctx.clock !== undefined && { clock: ctx.clock }),
    ...(stepExecutor !== undefined && { stepExecutor }),
    ...(ctx.executorId !== undefined && { executorId: ctx.executorId }),
    ...(ctx.runnerHooks !== undefined && { hooks: ctx.runnerHooks }),
    ...(ctx.lock !== undefined && { lock: ctx.lock }),
    ...(ctx.defaultStepTimeoutMs !== undefined && {
      defaultStepTimeoutMs: ctx.defaultStepTimeoutMs,
    }),
    ...(ctx.tracer !== undefined && { tracer: ctx.tracer }),
    ...(ctx.runAdmissionGuard !== undefined && {
      runAdmissionGuard: ctx.runAdmissionGuard,
    }),
    ...(ctx.runAdmissionExemptions !== undefined && {
      runAdmissionExemptions: ctx.runAdmissionExemptions,
    }),
  };
}
