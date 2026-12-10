// ---------------------------------------------------------------------------
// `SqliteWorkflowAdvertisementRegistry` — `WorkflowAdvertisementRegistry`
// over SQLite.
//
// Workers advertise their workflow definitions on connect (`upsert`) and
// re-advertise periodically; the server reads `distinct()` to route starts
// and populate the Workflows page. This Sqlite impl persists across boots,
// so a server restart keeps the catalog of live workers. An advertisement
// withdrawn (`remove`) or not refreshed within `ttlMs` is left out of
// `list` / `distinct` but stays in `known` until `knownRetentionMs` after
// it was last advertised, when `prune` deletes it.
//
// Schema (auto-created on first use):
//
//   CREATE TABLE promin_workflow_advertisements (
//     worker_id     TEXT NOT NULL,
//     workflow_name TEXT NOT NULL,
//     version       TEXT,
//     steps         TEXT NOT NULL,    -- JSON array
//     sample_input  TEXT,             -- JSON
//     advertised_at INTEGER NOT NULL,
//     withdrawn_at  INTEGER,          -- set by remove / prune
//     PRIMARY KEY (worker_id, workflow_name, COALESCE(version, ''))
//   );
// ---------------------------------------------------------------------------

import { SystemWallClock, type WallClock } from "@promin/workflow";
import {
  DEFAULT_ADVERTISEMENT_TTL_MS,
  DEFAULT_KNOWN_WORKFLOW_RETENTION_MS,
  type AdvertisedWorkflow,
  type AdvertisedWorkflowName,
  type AdvertisementEntry,
  type WorkflowAdvertisementRegistry,
} from "@promin/workflow/distributed";
import type { SqliteDatabase } from "./sqlite-database.ts";

interface Row {
  worker_id: string;
  workflow_name: string;
  version: string | null;
  steps: string;
  sample_input: string | null;
  advertised_at: number;
}

export interface SqliteWorkflowAdvertisementRegistryOptions {
  db: SqliteDatabase;
  /** Override the table name (default: `promin_workflow_advertisements`). */
  tableName?: string;
  /** Time source for `advertisedAt` and expiry. Default: `SystemWallClock`. */
  clock?: WallClock;
  /**
   * An advertisement not refreshed for this long expires. Default:
   * `DEFAULT_ADVERTISEMENT_TTL_MS`; `Infinity` keeps them until `remove`.
   */
  ttlMs?: number;
  /** How long `known` remembers an advertisement. Default `DEFAULT_KNOWN_WORKFLOW_RETENTION_MS`. */
  knownRetentionMs?: number;
}

export class SqliteWorkflowAdvertisementRegistry implements WorkflowAdvertisementRegistry {
  private readonly _t: string;
  private readonly clock: WallClock;
  private readonly ttlMs: number;
  private readonly knownRetentionMs: number;
  private readonly db: SqliteDatabase;

  private constructor(opts: SqliteWorkflowAdvertisementRegistryOptions) {
    this.db = opts.db;
    this._t = opts.tableName ?? "promin_workflow_advertisements";
    this.clock = opts.clock ?? SystemWallClock;
    this.ttlMs = opts.ttlMs ?? DEFAULT_ADVERTISEMENT_TTL_MS;
    this.knownRetentionMs = opts.knownRetentionMs ?? DEFAULT_KNOWN_WORKFLOW_RETENTION_MS;
    this._setup();
  }

  static make(
    opts: SqliteWorkflowAdvertisementRegistryOptions,
  ): SqliteWorkflowAdvertisementRegistry {
    return new SqliteWorkflowAdvertisementRegistry(opts);
  }

  private _setup(): void {
    const t = this._t;
    this.db.run(`
      CREATE TABLE IF NOT EXISTS ${t} (
        worker_id     TEXT NOT NULL,
        workflow_name TEXT NOT NULL,
        version       TEXT,
        steps         TEXT NOT NULL,
        sample_input  TEXT,
        advertised_at INTEGER NOT NULL,
        withdrawn_at  INTEGER,
        PRIMARY KEY (worker_id, workflow_name, version)
      )
    `);
    const columns = this.db.query<{ name: string }>(`PRAGMA table_info(${t})`).all();
    if (!columns.some((c) => c.name === "withdrawn_at")) {
      this.db.run(`ALTER TABLE ${t} ADD COLUMN withdrawn_at INTEGER`);
    }
    this.db.run(`CREATE INDEX IF NOT EXISTS ${t}_workflow ON ${t} (workflow_name, version)`);
  }

  async upsert(params: { workerId: string; workflows: AdvertisedWorkflow[] }): Promise<void> {
    const { workerId, workflows } = params;
    // Replace all rows for this worker atomically — a worker that
    // re-advertises with a smaller set should drop the workflows it no
    // longer hosts. Wrap in a transaction so a mid-replace failure
    // leaves the previous advertisement intact rather than partially gone.
    const t = this._t;
    const now = this.clock.currentTimeMs();
    this.db.run("BEGIN IMMEDIATE");
    try {
      this.db.query(`DELETE FROM ${t} WHERE worker_id = ?`).run(workerId);
      for (const wf of workflows) {
        this.db
          .query(
            `INSERT INTO ${t}
               (worker_id, workflow_name, version, steps, sample_input, advertised_at)
             VALUES (?, ?, ?, ?, ?, ?)`,
          )
          .run(
            workerId,
            wf.name,
            wf.version ?? null,
            JSON.stringify(wf.steps),
            wf.sampleInput !== undefined ? JSON.stringify(wf.sampleInput) : null,
            now,
          );
      }
      this.db.run("COMMIT");
    } catch (err) {
      this.db.run("ROLLBACK");
      throw err;
    }
  }

  async touch(workerId: string): Promise<boolean> {
    const touched = this.db
      .query<{ worker_id: string }>(
        `UPDATE ${this._t} SET advertised_at = ?
          WHERE worker_id = ? AND advertised_at > ? AND withdrawn_at IS NULL
          RETURNING worker_id`,
      )
      .all(this.clock.currentTimeMs(), workerId, this.cutoff());
    return touched.length > 0;
  }

  async remove(workerId: string): Promise<void> {
    this.db
      .query(`UPDATE ${this._t} SET withdrawn_at = ? WHERE worker_id = ? AND withdrawn_at IS NULL`)
      .run(this.clock.currentTimeMs(), workerId);
  }

  async list(): Promise<AdvertisementEntry[]> {
    const rows = this.db
      .query<Row>(
        `SELECT * FROM ${this._t} WHERE advertised_at > ? AND withdrawn_at IS NULL
          ORDER BY worker_id, workflow_name`,
      )
      .all(this.cutoff());
    const byWorker = new Map<string, AdvertisementEntry>();
    for (const r of rows) {
      let entry = byWorker.get(r.worker_id);
      if (!entry) {
        entry = {
          workerId: r.worker_id,
          workflows: [],
          advertisedAt: new Date(r.advertised_at),
        };
        byWorker.set(r.worker_id, entry);
      }
      entry.workflows.push(rowToAdvertisedWorkflow(r));
      // Latest advertised_at across this worker's rows
      if (r.advertised_at > entry.advertisedAt.getTime()) {
        entry.advertisedAt = new Date(r.advertised_at);
      }
    }
    return [...byWorker.values()];
  }

  async distinct(): Promise<AdvertisedWorkflow[]> {
    return this.freshestPerWorkflow({ since: this.cutoff(), live: true });
  }

  async known(): Promise<AdvertisedWorkflow[]> {
    return this.freshestPerWorkflow({
      since: this.clock.currentTimeMs() - this.knownRetentionMs,
      live: false,
    });
  }

  async names(params?: { known?: boolean }): Promise<AdvertisedWorkflowName[]> {
    const known = params?.known === true;
    const since = known ? this.clock.currentTimeMs() - this.knownRetentionMs : this.cutoff();
    const rows = this.db
      .query<{ workflow_name: string; version: string | null }>(
        `SELECT DISTINCT workflow_name, version FROM ${this._t}
          WHERE advertised_at > ? ${known ? "" : "AND withdrawn_at IS NULL"}
          ORDER BY workflow_name ASC, COALESCE(version, '') ASC`,
      )
      .all(since);
    return rows.map((r) =>
      r.version === null
        ? { name: r.workflow_name }
        : { name: r.workflow_name, version: r.version },
    );
  }

  /**
   * One row per (workflow_name, version), the most recently advertised,
   * of the rows advertised after `since` (and not withdrawn, with `live`).
   * Mirrors InMemoryWorkflowAdvertisementRegistry.
   */
  private freshestPerWorkflow(params: { since: number; live: boolean }): AdvertisedWorkflow[] {
    const rows = this.db
      .query<Row>(
        `SELECT * FROM ${this._t}
         WHERE advertised_at > ? ${params.live ? "AND withdrawn_at IS NULL" : ""}
         ORDER BY workflow_name ASC, COALESCE(version, '') ASC, advertised_at DESC`,
      )
      .all(params.since);
    const byKey = new Map<string, AdvertisedWorkflow>();
    for (const r of rows) {
      const key = `${r.workflow_name}@${r.version ?? ""}`;
      // First row per key wins (we ordered by advertised_at DESC within the key).
      if (!byKey.has(key)) byKey.set(key, rowToAdvertisedWorkflow(r));
    }
    return [...byKey.values()];
  }

  async prune(): Promise<number> {
    const t = this._t;
    const now = this.clock.currentTimeMs();
    const cutoff = this.cutoff();
    const workers = this.db
      .query<{ c: number }>(
        `SELECT COUNT(DISTINCT worker_id) AS c FROM ${t}
          WHERE advertised_at <= ? AND withdrawn_at IS NULL`,
      )
      .get(cutoff);
    this.db
      .query(`UPDATE ${t} SET withdrawn_at = ? WHERE advertised_at <= ? AND withdrawn_at IS NULL`)
      .run(now, cutoff);
    this.db.query(`DELETE FROM ${t} WHERE advertised_at <= ?`).run(now - this.knownRetentionMs);
    return Number(workers?.c ?? 0);
  }

  /** Advertisements stamped at or before this epoch ms have expired. */
  private cutoff(): number {
    return Number.isFinite(this.ttlMs)
      ? this.clock.currentTimeMs() - this.ttlMs
      : Number.MIN_SAFE_INTEGER;
  }
}

function rowToAdvertisedWorkflow(r: Row): AdvertisedWorkflow {
  const out: AdvertisedWorkflow = {
    name: r.workflow_name,
    steps: JSON.parse(r.steps) as AdvertisedWorkflow["steps"],
  };
  if (r.version !== null) out.version = r.version;
  if (r.sample_input !== null) out.sampleInput = JSON.parse(r.sample_input);
  return out;
}
