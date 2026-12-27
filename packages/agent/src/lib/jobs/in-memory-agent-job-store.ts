import { SystemWallClock, type WallClock } from "@promin/workflow";
import type { FileThread } from "../files/types.ts";
import type { AgentJob, AgentJobStore, NewAgentJob } from "./types.ts";

interface Row {
  job: AgentJob;
  claimableAt: number;
  endedAt: number;
  reported: boolean;
}

/** Single-process store for tests and local runs. */
export class InMemoryAgentJobStore implements AgentJobStore {
  private readonly rows = new Map<string, Row>();
  private readonly clock: WallClock;

  constructor(config: { readonly clock?: WallClock } = {}) {
    this.clock = config.clock ?? SystemWallClock;
  }

  async create(params: { job: NewAgentJob; threadBudgetUsd?: number }) {
    const { job, threadBudgetUsd } = params;
    if (this.rows.has(job.id)) return "exists";
    const { maxCostUsd = 0, startedBy = null, ...rest } = job;
    if (threadBudgetUsd !== undefined && this.costOf(job.thread) + maxCostUsd > threadBudgetUsd) {
      return "over_budget";
    }
    this.rows.set(job.id, {
      job: {
        ...rest,
        status: "queued",
        epoch: 0,
        attempts: 0,
        state: null,
        result: null,
        costUsd: maxCostUsd,
        cancelRequested: false,
        startedBy,
      },
      claimableAt: 0,
      endedAt: 0,
      reported: false,
    });
    return "created";
  }

  async get(params: { id: string }): Promise<AgentJob | null> {
    return this.rows.get(params.id)?.job ?? null;
  }

  async list(params: { thread: FileThread; limit?: number }): Promise<AgentJob[]> {
    return this.of(params.thread).toReversed().slice(0, params.limit);
  }

  async cost(params: { thread: FileThread }): Promise<number> {
    return this.costOf(params.thread);
  }

  async claim(params: { namespaceId: string; kinds: ReadonlyArray<string>; leaseMs: number }) {
    const now = this.clock.currentTimeMs();
    for (const row of this.rows.values()) {
      const { kind, epoch, attempts, thread } = row.job;
      if (thread.namespaceId !== params.namespaceId) continue;
      if (ended(row.job) || !params.kinds.includes(kind) || row.claimableAt > now) continue;
      row.job = { ...row.job, status: "running", epoch: epoch + 1, attempts: attempts + 1 };
      row.claimableAt = now + params.leaseMs;
      return row.job;
    }
    return null;
  }

  async renew(params: { id: string; epoch: number; leaseMs: number }) {
    const row = this.owned(params);
    if (!row) return null;
    row.claimableAt = this.clock.currentTimeMs() + params.leaseMs;
    return { cancelRequested: row.job.cancelRequested };
  }

  async saveState(params: { id: string; epoch: number; state: unknown }): Promise<boolean> {
    const row = this.owned(params);
    if (row) row.job = { ...row.job, state: params.state };
    return row !== undefined;
  }

  async finish(params: {
    id: string;
    epoch: number;
    status: "done" | "failed" | "cancelled";
    result: string;
    costUsd: number;
  }): Promise<boolean> {
    const row = this.owned(params);
    if (!row) return false;
    const { status, result, costUsd } = params;
    row.job = { ...row.job, status, result, costUsd };
    row.endedAt = this.clock.currentTimeMs();
    return true;
  }

  async release(params: {
    id: string;
    epoch: number;
    delayMs: number;
    uncounted?: boolean;
  }): Promise<boolean> {
    const row = this.owned(params);
    if (!row) return false;
    row.claimableAt = this.clock.currentTimeMs() + params.delayMs;
    if (params.uncounted) row.job = { ...row.job, attempts: row.job.attempts - 1 };
    return true;
  }

  async cancel(params: { id: string }): Promise<boolean> {
    const row = this.rows.get(params.id);
    if (!row || ended(row.job)) return false;
    row.reported = true;
    row.job =
      row.job.status === "queued"
        ? { ...row.job, status: "cancelled", costUsd: 0, cancelRequested: true }
        : { ...row.job, cancelRequested: true };
    return true;
  }

  async unreported(params: {
    namespaceId: string;
    limit: number;
    endedForMs?: number;
  }): Promise<AgentJob[]> {
    const before = this.clock.currentTimeMs() - (params.endedForMs ?? 0);
    const open = [...this.rows.values()].filter(
      (row) =>
        row.job.thread.namespaceId === params.namespaceId &&
        ended(row.job) &&
        !row.reported &&
        row.endedAt <= before,
    );
    return open.slice(0, params.limit).map((row) => row.job);
  }

  async markReported(params: { id: string }): Promise<void> {
    const row = this.rows.get(params.id);
    if (row) row.reported = true;
  }

  private owned(params: { id: string; epoch: number }): Row | undefined {
    const row = this.rows.get(params.id);
    return row?.job.status === "running" && row.job.epoch === params.epoch ? row : undefined;
  }

  private of(thread: FileThread): AgentJob[] {
    return [...this.rows.values()].flatMap(({ job }) =>
      job.thread.namespaceId === thread.namespaceId && job.thread.threadId === thread.threadId
        ? [job]
        : [],
    );
  }

  private costOf(thread: FileThread): number {
    return this.of(thread).reduce((sum, job) => sum + job.costUsd, 0);
  }
}

function ended(job: AgentJob): boolean {
  return job.status !== "queued" && job.status !== "running";
}
