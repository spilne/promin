// ---------------------------------------------------------------------------
// PostgresWorkerRegistry — Postgres-backed WorkerRegistry
//
// Provides the durable view of the worker fleet that horizontally-scaled
// Zorya (or any other observer) needs. All instances share the same table,
// so `/api/workers` returns the same set regardless of which Zorya replica
// the request hits. Matches InMemoryWorkerRegistry's semantics exactly —
// same idempotency on register, heartbeat answering false for an unknown,
// dead or retired worker, no-ops on a missing worker for drain /
// deregister, same atomic transition-to-dead in detectDead.
// ---------------------------------------------------------------------------

import { and, asc, eq, getTableColumns, gt, inArray, sql, type SQL } from "drizzle-orm";
import type {
  WorkerInfo,
  WorkerListParams,
  WorkerRegisterParams,
  WorkerRegistry,
  WorkerStatus,
} from "@promin/workflow/distributed";
import { workerRegistry } from "./schema.ts";
import type { PostgresStorageConfig } from "./config.ts";
import { resolveConfig } from "./config.ts";

export class PostgresWorkerRegistry implements WorkerRegistry {
  /** Drizzle schema for migration pipelines that include the workflow tables. */
  static readonly schema = { workerRegistry };

  private readonly config: Required<PostgresStorageConfig>;

  private constructor(config: Required<PostgresStorageConfig>) {
    this.config = config;
  }

  /**
   * Construct a PostgresWorkerRegistry. No lookup seeding required — the
   * table has no enum dependencies, just a CHECK constraint on status.
   */
  static async create(config: PostgresStorageConfig): Promise<PostgresWorkerRegistry> {
    return new PostgresWorkerRegistry(resolveConfig(config));
  }

  private get db() {
    return this.config.db;
  }

  /** Whether this registry's rows live behind `db` (a write together with other tables). */
  usesDatabase(db: unknown): boolean {
    return this.config.db === db;
  }

  async register(params: WorkerRegisterParams): Promise<void> {
    const incarnation = params.incarnation ?? null;
    // Matches InMemory semantics: re-registering the same workerId
    // replaces the prior row. That's the right thing for a worker that
    // restarts with the same id — it re-declares caps / concurrency
    // and bumps startedAt + heartbeat to now.
    await this.db
      .insert(workerRegistry)
      .values({
        workerId: params.workerId,
        status: "active",
        capabilities: [...params.capabilities],
        concurrency: params.concurrency,
        metadata: params.metadata ?? null,
        incarnation,
      })
      .onConflictDoUpdate({
        target: workerRegistry.workerId,
        set: {
          status: "active",
          capabilities: [...params.capabilities],
          concurrency: params.concurrency,
          metadata: params.metadata ?? null,
          // Use server-side NOW() to avoid app/DB clock skew on the
          // startedAt reset. A re-register is conceptually a new
          // lifecycle, so startedAt is refreshed alongside heartbeat.
          startedAt: sql`NOW()`,
          lastHeartbeatAt: sql`NOW()`,
          retiredAt: null,
          incarnation,
        },
        // A late register of the incarnation that was retired changes nothing.
        setWhere: sql`NOT (${workerRegistry.status} = 'retired' AND ${workerRegistry.incarnation} IS NOT NULL AND ${workerRegistry.incarnation} = EXCLUDED.incarnation)`,
      });
  }

  async heartbeat(workerId: string): Promise<boolean> {
    // Single-row UPDATE on PK — the hot path. Only an active or draining
    // worker: an unknown, dead or retired one gets false and must
    // register again (matches InMemory). Server-side NOW() so heartbeat
    // freshness isn't at the mercy of the worker's wall clock.
    const rows = await this.db
      .update(workerRegistry)
      .set({ lastHeartbeatAt: sql`NOW()` })
      .where(
        and(
          eq(workerRegistry.workerId, workerId),
          inArray(workerRegistry.status, ["active", "draining"]),
        ),
      )
      .returning({ workerId: workerRegistry.workerId });
    return rows.length > 0;
  }

  async drain(workerId: string): Promise<void> {
    await this.db
      .update(workerRegistry)
      .set({ status: "draining" })
      .where(eq(workerRegistry.workerId, workerId));
  }

  async deregister(workerId: string): Promise<void> {
    // Retire, don't delete — the row stays for forensics until gc() reaps
    // it. Server-side NOW() so retiredAt isn't at the mercy of the
    // worker's wall clock. No-ops on a missing worker.
    await this.db
      .update(workerRegistry)
      .set({ status: "retired", retiredAt: sql`NOW()` })
      .where(eq(workerRegistry.workerId, workerId));
  }

  async list(params: WorkerListParams = {}): Promise<WorkerInfo[]> {
    // The heartbeat's age on the database clock, the one that stamped it.
    const columns = {
      ...getTableColumns(workerRegistry),
      heartbeatAgeMs: sql<
        string | number
      >`GREATEST(0, EXTRACT(EPOCH FROM NOW() - ${workerRegistry.lastHeartbeatAt}) * 1000)`,
    };
    const filters: SQL[] = [];
    if (params.status !== undefined) filters.push(eq(workerRegistry.status, params.status));
    if (params.afterWorkerId !== undefined) {
      filters.push(gt(workerRegistry.workerId, params.afterWorkerId));
    }
    const query = this.db
      .select(columns)
      .from(workerRegistry)
      .where(filters.length > 0 ? and(...filters) : undefined)
      .orderBy(asc(workerRegistry.workerId));
    const rows =
      params.limit === undefined
        ? await query
        : await query.limit(Math.max(0, Math.floor(params.limit)));
    return rows.map(({ heartbeatAgeMs, ...row }) => ({
      ...rowToWorkerInfo(row),
      heartbeatAgeMs: Math.round(Number(heartbeatAgeMs)),
    }));
  }

  async detectDead(timeoutMs: number): Promise<WorkerInfo[]> {
    // Atomic transition: any active / draining row whose heartbeat is
    // older than `timeoutMs` flips to 'dead' in a single UPDATE ...
    // RETURNING. Skips 'dead' and 'retired' — a retired worker stopped
    // on purpose and must not be relabelled a crash.
    const rows = await this.db
      .update(workerRegistry)
      .set({ status: "dead" })
      .where(
        sql`${workerRegistry.status} NOT IN ('dead', 'retired') AND ${workerRegistry.lastHeartbeatAt} < NOW() - ${timeoutMs} * INTERVAL '1 millisecond'`,
      )
      .returning();
    return rows.map(rowToWorkerInfo);
  }

  async gc(params: { retainMs: number }): Promise<number> {
    // Reap on the most-recent activity: retired_at when the worker
    // retired, otherwise its last heartbeat. Two deletes, each served by an
    // index (the retired partial index, the heartbeat index).
    const cutoff = sql`NOW() - ${params.retainMs} * INTERVAL '1 millisecond'`;
    const retired = await this.db
      .delete(workerRegistry)
      .where(sql`${workerRegistry.status} = 'retired' AND ${workerRegistry.retiredAt} < ${cutoff}`)
      .returning({ workerId: workerRegistry.workerId });
    const stale = await this.db
      .delete(workerRegistry)
      .where(
        sql`${workerRegistry.status} <> 'retired' AND ${workerRegistry.lastHeartbeatAt} < ${cutoff}`,
      )
      .returning({ workerId: workerRegistry.workerId });
    return retired.length + stale.length;
  }
}

function rowToWorkerInfo(row: typeof workerRegistry.$inferSelect): WorkerInfo {
  return {
    workerId: row.workerId,
    status: row.status as WorkerStatus,
    capabilities: row.capabilities ?? [],
    concurrency: row.concurrency ?? 1,
    lastHeartbeat: row.lastHeartbeatAt,
    startedAt: row.startedAt,
    ...(row.retiredAt ? { retiredAt: row.retiredAt } : {}),
    ...(row.incarnation ? { incarnation: row.incarnation } : {}),
    metadata: (row.metadata as Record<string, unknown> | null) ?? undefined,
  };
}
