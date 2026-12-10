import { SystemWallClock, type WallClock } from "@promin/workflow";
import {
  type WorkerRegistry,
  type WorkerInfo,
  type WorkerListParams,
  type WorkerRegisterParams,
  type WorkerStatus,
} from "@promin/workflow/distributed";
import type { SqliteDatabase } from "./sqlite-database.ts";

/**
 * Persistent WorkerRegistry backed by SQLite.
 *
 * Matches InMemoryWorkerRegistry's semantics exactly — idempotent
 * re-register, heartbeat answering false for an unknown, dead or retired
 * worker, silent no-ops on unknown workers for drain / deregister, atomic transition-to-dead in `detectDead` (covers both
 * active and draining workers whose heartbeat is stale).
 *
 * Uses the same `bun:sqlite`-compatible `SqliteDatabase` shape as the
 * other SQLite adapters in this package. Schema auto-creates on first use
 * via `CREATE TABLE IF NOT EXISTS`; no migration pipeline needed.
 *
 * SQLite-specific encodings:
 *   - `capabilities` is stored as a JSON string (no native TEXT[])
 *   - `metadata` is stored as JSON or NULL
 *   - timestamps are milliseconds-since-epoch INTEGERs, converted to Date
 *     on read — consistent with SqliteWorkflowStorage
 *
 * @example
 * ```ts
 * import { Database } from "bun:sqlite";
 * const registry = SqliteWorkerRegistry.make({ db: new Database("state.db") });
 * await registry.register({ workerId: "w-1", capabilities: ["gpu"], concurrency: 4 });
 * ```
 */
export class SqliteWorkerRegistry implements WorkerRegistry {
  private readonly _t: string;
  private readonly clock: WallClock;

  private constructor(
    private readonly db: SqliteDatabase,
    table: string,
    clock: WallClock,
  ) {
    this._t = table;
    this.clock = clock;
    this._setup();
  }

  static make(params: {
    db: SqliteDatabase;
    /** Override the table prefix (default: `promin_wf`). The worker table is `<prefix>_workers`. */
    tablePrefix?: string;
    /** Time source for heartbeats and dead / retention cutoffs. Default: `SystemWallClock`. */
    clock?: WallClock;
  }): SqliteWorkerRegistry {
    return new SqliteWorkerRegistry(
      params.db,
      params.tablePrefix ?? "promin_wf",
      params.clock ?? SystemWallClock,
    );
  }

  private _setup(): void {
    const t = this._t;
    const tbl = `${t}_workers`;

    // Status is left unconstrained (validated by the WorkerStatus type);
    // the four values are app-controlled.
    this.db.run(`
      CREATE TABLE IF NOT EXISTS ${tbl} (
        worker_id         TEXT    NOT NULL PRIMARY KEY,
        status            TEXT    NOT NULL DEFAULT 'active',
        capabilities      TEXT    NOT NULL DEFAULT '[]',
        concurrency       INTEGER NOT NULL DEFAULT 1,
        metadata          TEXT,
        started_at        INTEGER NOT NULL,
        last_heartbeat_at INTEGER NOT NULL,
        retired_at        INTEGER,
        incarnation       TEXT
      )
    `);
    // Tables made before incarnations: add the column.
    const columns = new Set(
      this.db
        .query<{ name: string }>(`PRAGMA table_info(${tbl})`)
        .all()
        .map((c) => c.name),
    );
    if (!columns.has("incarnation")) this.db.run(`ALTER TABLE ${tbl} ADD COLUMN incarnation TEXT`);

    this.db.run(`CREATE INDEX IF NOT EXISTS ${tbl}_status ON ${tbl} (status)`);
    this.db.run(`CREATE INDEX IF NOT EXISTS ${tbl}_heartbeat ON ${tbl} (last_heartbeat_at)`);
    // gc's reap of retired rows.
    this.db.run(
      `CREATE INDEX IF NOT EXISTS ${tbl}_retired ON ${tbl} (retired_at) WHERE status = 'retired'`,
    );
  }

  async register(params: WorkerRegisterParams): Promise<void> {
    // Matches InMemory + Postgres: re-registering the same workerId
    // replaces the row and refreshes startedAt + heartbeat. A re-register
    // is conceptually a new worker lifecycle — except a late one carrying
    // the incarnation that was retired, which the WHERE leaves alone.
    const now = this.clock.currentTimeMs();
    this.db.run(
      `INSERT INTO ${this._t}_workers
         (worker_id, status, capabilities, concurrency, metadata, started_at, last_heartbeat_at,
          incarnation)
       VALUES (?, 'active', ?, ?, ?, ?, ?, ?)
       ON CONFLICT(worker_id) DO UPDATE SET
         status = 'active',
         capabilities = excluded.capabilities,
         concurrency = excluded.concurrency,
         metadata = excluded.metadata,
         started_at = excluded.started_at,
         last_heartbeat_at = excluded.last_heartbeat_at,
         retired_at = NULL,
         incarnation = excluded.incarnation
       WHERE NOT (status = 'retired' AND excluded.incarnation IS NOT NULL
                  AND incarnation IS excluded.incarnation)`,
      params.workerId,
      JSON.stringify([...params.capabilities]),
      params.concurrency,
      params.metadata != null ? JSON.stringify(params.metadata) : null,
      now,
      now,
      params.incarnation ?? null,
    );
  }

  async heartbeat(workerId: string): Promise<boolean> {
    // Only an active or draining worker: an unknown, dead or retired one
    // gets false and must register again (matches InMemory).
    const rows = this.db
      .query<{ worker_id: string }>(
        `UPDATE ${this._t}_workers SET last_heartbeat_at = ?
          WHERE worker_id = ? AND status IN ('active', 'draining')
          RETURNING worker_id`,
      )
      .all(this.clock.currentTimeMs(), workerId);
    return rows.length > 0;
  }

  async drain(workerId: string): Promise<void> {
    this.db.run(`UPDATE ${this._t}_workers SET status = 'draining' WHERE worker_id = ?`, workerId);
  }

  async deregister(workerId: string): Promise<void> {
    // Retire, don't delete — the row stays for forensics until gc() reaps
    // it. No-ops on a missing worker (zero rows updated).
    this.db.run(
      `UPDATE ${this._t}_workers SET status = 'retired', retired_at = ? WHERE worker_id = ?`,
      this.clock.currentTimeMs(),
      workerId,
    );
  }

  async list(params: WorkerListParams = {}): Promise<WorkerInfo[]> {
    const where: string[] = [];
    const args: Array<string | number> = [];
    if (params.status !== undefined) {
      where.push("status = ?");
      args.push(params.status);
    }
    if (params.afterWorkerId !== undefined) {
      where.push("worker_id > ?");
      args.push(params.afterWorkerId);
    }
    const limit = params.limit === undefined ? -1 : Math.max(0, Math.floor(params.limit));
    const rows = this.db
      .query<WorkerRow>(
        `SELECT * FROM ${this._t}_workers
         ${where.length > 0 ? `WHERE ${where.join(" AND ")}` : ""}
         ORDER BY worker_id LIMIT ?`,
      )
      .all(...args, limit);
    const now = this.clock.currentTimeMs();
    return rows.map((row) => ({
      ...rowToWorkerInfo(row),
      heartbeatAgeMs: Math.max(0, now - row.last_heartbeat_at),
    }));
  }

  async detectDead(timeoutMs: number): Promise<WorkerInfo[]> {
    // Atomic transition in one statement. Modern SQLite (bun:sqlite ships
    // 3.45+) supports UPDATE ... RETURNING, matching the Postgres impl's
    // single-round-trip sweep. Skips 'dead' and 'retired' — a retired
    // worker stopped on purpose and must not be relabelled a crash.
    const cutoff = this.clock.currentTimeMs() - timeoutMs;
    const rows = this.db
      .query<WorkerRow>(
        `UPDATE ${this._t}_workers
         SET status = 'dead'
         WHERE status NOT IN ('dead', 'retired') AND last_heartbeat_at < ?
         RETURNING *`,
      )
      .all(cutoff);
    return rows.map(rowToWorkerInfo);
  }

  async gc(params: { retainMs: number }): Promise<number> {
    // Reap on the most-recent activity: retired_at when the worker
    // retired, otherwise its last heartbeat. Two deletes, each on its own
    // index. RETURNING gives the count.
    const cutoff = this.clock.currentTimeMs() - params.retainMs;
    const retired = this.db
      .query<{ worker_id: string }>(
        `DELETE FROM ${this._t}_workers
         WHERE status = 'retired' AND retired_at < ?
         RETURNING worker_id`,
      )
      .all(cutoff);
    const stale = this.db
      .query<{ worker_id: string }>(
        `DELETE FROM ${this._t}_workers
         WHERE status <> 'retired' AND last_heartbeat_at < ?
         RETURNING worker_id`,
      )
      .all(cutoff);
    return retired.length + stale.length;
  }
}

interface WorkerRow {
  worker_id: string;
  status: string;
  capabilities: string;
  concurrency: number;
  metadata: string | null;
  started_at: number;
  last_heartbeat_at: number;
  retired_at: number | null;
  incarnation: string | null;
}

function rowToWorkerInfo(row: WorkerRow): WorkerInfo {
  return {
    workerId: row.worker_id,
    status: row.status as WorkerStatus,
    capabilities: JSON.parse(row.capabilities) as string[],
    concurrency: row.concurrency,
    lastHeartbeat: new Date(row.last_heartbeat_at),
    startedAt: new Date(row.started_at),
    ...(row.retired_at != null ? { retiredAt: new Date(row.retired_at) } : {}),
    ...(row.incarnation != null ? { incarnation: row.incarnation } : {}),
    metadata:
      row.metadata != null ? (JSON.parse(row.metadata) as Record<string, unknown>) : undefined,
  };
}
