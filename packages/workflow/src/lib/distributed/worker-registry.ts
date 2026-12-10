// ---------------------------------------------------------------------------
// WorkerRegistry — tracks workers, heartbeats, dead detection, retirement
// ---------------------------------------------------------------------------

import { SystemWallClock } from "../shared/wall-clock.ts";
import type { WallClock } from "../shared/wall-clock.ts";

/**
 * Worker lifecycle status.
 *  - `active`   — registered, heartbeating, accepting work.
 *  - `draining` — finishing current work, not accepting new tasks.
 *  - `dead`     — `detectDead` flipped it after its heartbeat went stale.
 *  - `retired`  — `deregister` retired it on a graceful stop. The row is
 *                 kept (for forensics / the dashboard) until `gc` reaps it.
 */
export type WorkerStatus = "active" | "draining" | "dead" | "retired";

export interface WorkerInfo {
  readonly workerId: string;
  readonly capabilities: readonly string[];
  readonly concurrency: number;
  readonly status: WorkerStatus;
  readonly lastHeartbeat: Date;
  /**
   * How old `lastHeartbeat` was when `list` read it, by the clock that
   * stamped it (the database's for Postgres). Compare this, not
   * `lastHeartbeat` against your own clock, to decide whether a worker is
   * online: an instance whose clock is skewed from the database's would
   * otherwise disagree with the others.
   */
  readonly heartbeatAgeMs?: number;
  readonly startedAt: Date;
  /**
   * When `deregister` retired the worker. Set only while `status` is
   * `retired`; absent for active / draining / dead rows.
   */
  readonly retiredAt?: Date;
  /** The registration's incarnation, when the worker sent one (see `register`). */
  readonly incarnation?: string;
  readonly metadata?: Record<string, unknown>;
}

/** Params of `WorkerRegistry.register`. */
export interface WorkerRegisterParams {
  workerId: string;
  capabilities: readonly string[];
  concurrency: number;
  metadata?: Record<string, unknown>;
  /**
   * Identifies one run of the worker process (a fresh id per `start`). A
   * register carrying the incarnation of a worker that `deregister`
   * retired changes nothing: a retry that lands after the worker stopped
   * cannot mark it active again. A new incarnation under the same
   * `workerId` (a restart) registers anew. Absent: always registers.
   */
  incarnation?: string;
}

/** Params of `WorkerRegistry.list`. */
export interface WorkerListParams {
  /** Only workers in this status. */
  status?: WorkerStatus;
  /** Most workers returned. Default: all. */
  limit?: number;
  /** Resume after this worker id (the last one of the previous page). */
  afterWorkerId?: string;
}

export interface WorkerRegistry {
  /**
   * Register a worker as active (replacing any prior row of the id),
   * unless its `incarnation` was retired (see `WorkerRegisterParams`).
   */
  register(params: WorkerRegisterParams): Promise<void>;

  /**
   * Bump the heartbeat of an active or draining worker. Resolves false,
   * changing nothing, when the worker is unknown, dead or retired: it
   * must `register` again (a dead worker's work was already recovered).
   */
  heartbeat(workerId: string): Promise<boolean>;

  /** Mark worker as draining (finishing current work, not accepting new tasks). */
  drain(workerId: string): Promise<void>;

  /**
   * Retire a worker on a graceful stop — sets `status: 'retired'` and a
   * `retiredAt` timestamp but KEEPS the row, so the dashboard and run
   * forensics can still resolve it. Reaped later by `gc`. No-ops on an
   * unknown worker.
   */
  deregister(workerId: string): Promise<void>;

  /**
   * Workers ordered by `workerId`, optionally filtered to one status and
   * paged with `limit` / `afterWorkerId`.
   */
  list(params?: WorkerListParams): Promise<WorkerInfo[]>;

  /**
   * Detect workers whose heartbeat is older than `timeoutMs`, flip them
   * to `dead`, and return them. Skips workers already `dead` or `retired`
   * — a retired worker stopped heartbeating on purpose and must not be
   * mislabelled as a crash.
   */
  detectDead(timeoutMs: number): Promise<WorkerInfo[]>;

  /**
   * Reap long-gone rows: delete every worker whose `retiredAt` (or, when
   * it never retired, `lastHeartbeat`) is older than `retainMs`. Returns
   * the number of rows deleted. Runs from the coordinator's sweep loop so
   * retired / dead rows stay visible for a retention window, then go.
   */
  gc(params: { retainMs: number }): Promise<number>;
}

export interface InMemoryWorkerRegistryConfig {
  /**
   * Time source for `startedAt` / `lastHeartbeat` / `retiredAt` stamps and
   * the `detectDead` / `gc` cutoffs. Default: `SystemWallClock`. Tests pass
   * a `FakeWallClock`.
   */
  clock?: WallClock;
}

export class InMemoryWorkerRegistry implements WorkerRegistry {
  private workers = new Map<string, WorkerInfo>();
  private readonly clock: WallClock;

  constructor(config: InMemoryWorkerRegistryConfig = {}) {
    this.clock = config.clock ?? SystemWallClock;
  }

  async register(params: WorkerRegisterParams): Promise<void> {
    const prior = this.workers.get(params.workerId);
    if (isRetiredIncarnation({ prior, incarnation: params.incarnation })) return;
    const now = this.clock.now();
    this.workers.set(params.workerId, {
      workerId: params.workerId,
      capabilities: params.capabilities,
      concurrency: params.concurrency,
      status: "active",
      lastHeartbeat: now,
      startedAt: now,
      ...(params.incarnation !== undefined && { incarnation: params.incarnation }),
      metadata: params.metadata,
    });
  }

  async heartbeat(workerId: string): Promise<boolean> {
    const w = this.workers.get(workerId);
    if (!w || (w.status !== "active" && w.status !== "draining")) return false;
    this.workers.set(workerId, { ...w, lastHeartbeat: this.clock.now() });
    return true;
  }

  async drain(workerId: string): Promise<void> {
    const w = this.workers.get(workerId);
    if (w) {
      this.workers.set(workerId, { ...w, status: "draining" });
    }
  }

  async deregister(workerId: string): Promise<void> {
    // Retire, don't delete — the row stays for forensics until `gc`.
    const w = this.workers.get(workerId);
    if (w) {
      this.workers.set(workerId, { ...w, status: "retired", retiredAt: this.clock.now() });
    }
  }

  async list(params: WorkerListParams = {}): Promise<WorkerInfo[]> {
    const now = this.clock.currentTimeMs();
    const after = params.afterWorkerId;
    const matching = [...this.workers.values()]
      .filter((w) => params.status === undefined || w.status === params.status)
      .filter((w) => after === undefined || w.workerId > after)
      .sort((a, b) => (a.workerId < b.workerId ? -1 : a.workerId > b.workerId ? 1 : 0));
    const page =
      params.limit === undefined ? matching : matching.slice(0, Math.max(0, params.limit));
    return page.map((w) => ({
      ...w,
      heartbeatAgeMs: Math.max(0, now - w.lastHeartbeat.getTime()),
    }));
  }

  async detectDead(timeoutMs: number): Promise<WorkerInfo[]> {
    const cutoff = this.clock.currentTimeMs() - timeoutMs;
    const dead: WorkerInfo[] = [];

    for (const [id, w] of this.workers) {
      // A retired worker stopped on purpose — never relabel it `dead`.
      if (w.status === "dead" || w.status === "retired") continue;
      if (w.lastHeartbeat.getTime() < cutoff) {
        const updated: WorkerInfo = { ...w, status: "dead" };
        this.workers.set(id, updated);
        dead.push(updated);
      }
    }

    return dead;
  }

  async gc(params: { retainMs: number }): Promise<number> {
    const cutoff = this.clock.currentTimeMs() - params.retainMs;
    let reaped = 0;
    for (const [id, w] of this.workers) {
      // Reap on the most-recent activity: when the worker retired, that;
      // otherwise its last heartbeat.
      const lastActive = (w.retiredAt ?? w.lastHeartbeat).getTime();
      if (lastActive < cutoff) {
        this.workers.delete(id);
        reaped += 1;
      }
    }
    return reaped;
  }
}

/** True when `incarnation` is the one `prior` was retired under: a late register to ignore. */
export function isRetiredIncarnation(params: {
  readonly prior: Pick<WorkerInfo, "status" | "incarnation"> | undefined;
  readonly incarnation: string | undefined;
}): boolean {
  const { prior, incarnation } = params;
  return (
    incarnation !== undefined && prior?.status === "retired" && prior.incarnation === incarnation
  );
}
