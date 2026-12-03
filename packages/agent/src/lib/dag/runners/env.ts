import type { ActivityYield, JournaledContext, WallClock } from "@promin/workflow";
import type { BudgetUsage, TurnBudget } from "../../budget/budget.ts";
import type { CreateDagWorkflowConfig, DurableDagInput } from "../durable-executor.ts";
import type { DagNode } from "../types.ts";

/** Maximum child workflows a root DAG run and all descendants may start. */
export const MAX_CHILD_RUNS = 500;

/** What every runner needs from the DAG run it belongs to. */
export interface NodeRunEnv {
  readonly ctx: JournaledContext<DurableDagInput, unknown>;
  readonly input: DurableDagInput;
  readonly config: CreateDagWorkflowConfig;
  readonly clock: WallClock;
  /** Aborts when the run aborts. */
  readonly runSignal: AbortSignal;
  /**
   * Child runs started by this run and not settled yet. A child that parks
   * stays here; the run cancels what is left when it ends without them.
   */
  readonly openChildren: Set<string>;
}

interface OutcomeBase {
  readonly spend: BudgetUsage;
  readonly childRuns?: number;
  readonly attempts?: number;
}

export type AttemptOutcome =
  | (OutcomeBase & { readonly ok: true; readonly output: unknown })
  | (OutcomeBase & {
      readonly ok: false;
      readonly error: string;
      readonly retryable: boolean;
      /** The attempt was stopped by an abort (the run's, or a sibling item's), not by its own failure. */
      readonly cancelled?: boolean;
      /**
       * The child failed without reporting what it spent. A retry is not
       * charged for it; the node's final failure is charged its whole share.
       */
      readonly spendUnknown?: boolean;
    });

export interface AttemptParams<N extends DagNode = DagNode> {
  readonly node: N;
  readonly nodeInput: Record<string, unknown>;
  /** Names the child run and prefixes this attempt's journal entries. */
  readonly key: string;
  readonly budget?: TurnBudget;
  readonly signal: AbortSignal;
  /** Wake the run by this time while the attempt's child is parked (its deadline). */
  readonly wakeBy?: Date;
  /** Allow this attempt to create its child workflow; a sub-DAG child also gets its allowance. */
  readonly claimChildRun?: () => Generator<ActivityYield, ChildRunClaim, any>;
}

/** Whether an attempt may start its child run, and what the child may start in turn. */
export interface ChildRunClaim {
  readonly allowed: boolean;
  /** Descendant runs a sub-DAG child may start. */
  readonly grant: number;
}

export type RunAttempt<N extends DagNode> = (
  env: NodeRunEnv,
  params: AttemptParams<N>,
) => Generator<ActivityYield, AttemptOutcome, any>;

/** The stable key for a plain node attempt. */
export function nodeKey(nodeId: string): string {
  return `node-${nodeId}`;
}

/** The child run id for one node attempt. */
export function childRunId(params: { readonly runId: string; readonly key: string }): string {
  return `${params.runId}.${params.key}`;
}

/** The error of an attempt refused a child run. */
export function childRunsExhausted(): string {
  return `too_many_child_runs: this run's child-run allowance is used up (a root DAG run and its sub-graphs may start ${MAX_CHILD_RUNS})`;
}
