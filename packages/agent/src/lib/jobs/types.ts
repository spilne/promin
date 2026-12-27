import type { FileThread } from "../files/types.ts";

export type AgentJobStatus = "queued" | "running" | "done" | "failed" | "cancelled";

/** Work that outlives the turn that started it. */
export interface AgentJob {
  readonly id: string;
  /** The conversation that started it and hears about its end. */
  readonly thread: FileThread;
  /** Which `AgentJobHandler` runs it. */
  readonly kind: string;
  /** One line for people. */
  readonly title: string;
  /** JSON for the handler. */
  readonly input: unknown;
  readonly status: AgentJobStatus;
  /** Fencing token: rises each time a worker takes the job. */
  readonly epoch: number;
  /** Times it was started, without those that a worker gave back as it shut down. */
  readonly attempts: number;
  /** What the handler saved for a worker that continues, such as a provider's job id. */
  readonly state: unknown;
  /** For the model: what came out, or why it failed. */
  readonly result: string | null;
  /** Most it may cost while it runs; what it did cost once it ended. */
  readonly costUsd: number;
  readonly cancelRequested: boolean;
  /** The person whose request led to it. */
  readonly startedBy: string | null;
}

export interface NewAgentJob {
  /** Creating a job with an id that exists changes nothing. */
  readonly id: string;
  readonly thread: FileThread;
  readonly kind: string;
  readonly title: string;
  readonly input: unknown;
  /** Set aside from the thread's budget until the job ends. Default 0. */
  readonly maxCostUsd?: number;
  readonly startedBy?: string | null;
}

/**
 * Durable queue of jobs. A worker owns a job for a lease measured on the
 * store's clock, and every write of it carries the epoch of that ownership.
 */
export interface AgentJobStore {
  /**
   * Add a job. With `threadBudgetUsd`, refuse it when the costs of the
   * thread's jobs, running ones at their most, would go over that; the check
   * and the insert are one step.
   */
  create(params: {
    readonly job: NewAgentJob;
    readonly threadBudgetUsd?: number;
  }): Promise<"created" | "exists" | "over_budget">;
  get(params: { readonly id: string }): Promise<AgentJob | null>;
  /** Newest first. */
  list(params: { readonly thread: FileThread; readonly limit?: number }): Promise<AgentJob[]>;
  /** What the thread's jobs cost, running ones at their most. */
  cost(params: { readonly thread: FileThread }): Promise<number>;
  /** Take the oldest job that is queued, or whose worker let its lease run out. */
  claim(params: {
    /** Agents that share a store leave each other's jobs alone. */
    readonly namespaceId: string;
    readonly kinds: ReadonlyArray<string>;
    readonly leaseMs: number;
  }): Promise<AgentJob | null>;
  /** Keep the lease. `null`: another worker has the job. */
  renew(params: {
    readonly id: string;
    readonly epoch: number;
    readonly leaseMs: number;
  }): Promise<{ readonly cancelRequested: boolean } | null>;
  saveState(params: {
    readonly id: string;
    readonly epoch: number;
    readonly state: unknown;
  }): Promise<boolean>;
  finish(params: {
    readonly id: string;
    readonly epoch: number;
    readonly status: "done" | "failed" | "cancelled";
    readonly result: string;
    readonly costUsd: number;
  }): Promise<boolean>;
  /** Give a job back so that it is taken again after `delayMs`. `uncounted`: it was no attempt. */
  release(params: {
    readonly id: string;
    readonly epoch: number;
    readonly delayMs: number;
    readonly uncounted?: boolean;
  }): Promise<boolean>;
  /**
   * A queued job ends at once and costs nothing; a running one is asked to
   * stop. The thread is not told about it. `false`: it had ended already.
   */
  cancel(params: { readonly id: string }): Promise<boolean>;
  /**
   * Jobs that ended and whose thread was not told yet. `endedForMs` leaves out
   * those that ended a shorter time ago.
   */
  unreported(params: {
    readonly namespaceId: string;
    readonly limit: number;
    readonly endedForMs?: number;
  }): Promise<AgentJob[]>;
  markReported(params: { readonly id: string }): Promise<void>;
}

/** What a handler works with. */
export interface AgentJobContext {
  /** As claimed; `state` is what an earlier worker saved. */
  readonly job: AgentJob;
  /** Aborted when the job is cancelled, another worker took it, or this one shuts down. */
  readonly signal: AbortSignal;
  /**
   * Save what another worker needs to continue. Throws `JobLostError` when
   * this worker does not own the job any more.
   */
  readonly saveState: (state: unknown) => Promise<void>;
}

export interface AgentJobOutcome {
  /** For the model that is told about the end. */
  readonly result: string;
  /** Default 0. */
  readonly costUsd?: number;
}

/**
 * Runs one kind of job. It may be started again after a crash, by another
 * worker, with the state saved last: effects outside must be safe to repeat.
 */
export interface AgentJobHandler {
  readonly kind: string;
  readonly run: (context: AgentJobContext) => Promise<AgentJobOutcome>;
}

/** Ends a job as failed at once. Any other error is tried again. */
export class JobFailedError extends Error {
  override readonly name = "JobFailedError";
  readonly costUsd: number;
  constructor(params: { readonly message: string; readonly costUsd?: number }) {
    super(params.message);
    this.costUsd = params.costUsd ?? 0;
  }
}

/** Another worker owns the job. */
export class JobLostError extends Error {
  override readonly name = "JobLostError";
  constructor(id: string) {
    super(`Job ${id} is owned by another worker now.`);
  }
}
