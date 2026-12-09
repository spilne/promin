// ---------------------------------------------------------------------------
// SqliteLiveScoreStore — `LiveScoreStore` over SQLite.
//
// One row per (run, scorer) score, keyed by `score_id`; the first write of
// an id wins. Pages are read newest first by the keyset
// (`sampled_at` DESC, `score_id` DESC), and roll-ups are one GROUP BY over
// epoch-aligned buckets. `sampled_at` is the writer's clock, and so is
// every window and purge cutoff compared against it.
// ---------------------------------------------------------------------------

import {
  assertBucketMs,
  decodeLiveScoreCursor,
  encodeLiveScoreCursor,
  liveScorePageSize,
  type LiveScoreAggregateQuery,
  type LiveScoreBucket,
  type LiveScoreFilter,
  type LiveScorePage,
  type LiveScoreQuery,
  type LiveScoreRecord,
  type LiveScoreStore,
} from "@promin/evals";
import type { SqliteDatabase } from "../sqlite-database.ts";

export interface SqliteLiveScoreStoreConfig {
  readonly db: SqliteDatabase;
  /** Override the table name (default: `promin_eval_live_score`). */
  readonly table?: string;
}

interface ScoreRow {
  score_id: string;
  namespace_id: string;
  agent_id: string;
  agent_version: string | null;
  run_id: string;
  thread_id: string | null;
  resource_id: string | null;
  scorer_id: string;
  value: number;
  threshold: number | null;
  passed: number | null;
  reason: string | null;
  label: string | null;
  metadata: string | null;
  sampled_at: number;
}

interface BucketRow {
  bucket_start: number;
  scorer_id: string;
  count: number;
  sum_value: number;
  thresholded: number;
  passed: number;
}

type Arg = string | number;

export class SqliteLiveScoreStore implements LiveScoreStore {
  private readonly db: SqliteDatabase;
  private readonly table: string;

  private constructor(config: SqliteLiveScoreStoreConfig) {
    this.db = config.db;
    this.table = config.table ?? "promin_eval_live_score";
    this.setup();
  }

  static make(config: SqliteLiveScoreStoreConfig): SqliteLiveScoreStore {
    return new SqliteLiveScoreStore(config);
  }

  private setup(): void {
    this.db.run(`
      CREATE TABLE IF NOT EXISTS ${this.table} (
        score_id      TEXT PRIMARY KEY,
        namespace_id  TEXT NOT NULL,
        agent_id      TEXT NOT NULL,
        agent_version TEXT,
        run_id        TEXT NOT NULL,
        thread_id     TEXT,
        resource_id   TEXT,
        scorer_id     TEXT NOT NULL,
        value         REAL NOT NULL,
        threshold     REAL,
        passed        INTEGER,
        reason        TEXT,
        label         TEXT,
        metadata      TEXT,
        sampled_at    INTEGER NOT NULL
      )
    `);
    this.db.run(
      `CREATE INDEX IF NOT EXISTS ${this.table}_ns_agent_sampled ON ${this.table} (namespace_id, agent_id, sampled_at)`,
    );
    this.db.run(`CREATE INDEX IF NOT EXISTS ${this.table}_sampled ON ${this.table} (sampled_at)`);
  }

  async record(records: ReadonlyArray<LiveScoreRecord>): Promise<void> {
    if (records.length === 0) return;
    const insert = this.db.query(
      `INSERT INTO ${this.table}
         (score_id, namespace_id, agent_id, agent_version, run_id, thread_id, resource_id,
          scorer_id, value, threshold, passed, reason, label, metadata, sampled_at)
       VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
       ON CONFLICT(score_id) DO NOTHING`,
    );
    this.db.transaction(() => {
      for (const r of records) {
        insert.run(
          r.scoreId,
          r.namespaceId,
          r.agentId,
          r.agentVersion ?? null,
          r.runId,
          r.threadId ?? null,
          r.resourceId ?? null,
          r.scorerId,
          r.value,
          r.threshold ?? null,
          r.passed === undefined ? null : r.passed ? 1 : 0,
          r.reason ?? null,
          r.label ?? null,
          r.metadata !== undefined ? JSON.stringify(r.metadata) : null,
          r.sampledAt,
        );
      }
    })();
  }

  async query(query: LiveScoreQuery = {}): Promise<LiveScorePage> {
    const limit = liveScorePageSize(query.limit);
    const { where, args } = filterClause(query);
    if (query.maxValue !== undefined) {
      where.push("value <= ?");
      args.push(query.maxValue);
    }
    if (query.passed !== undefined) {
      where.push("passed = ?");
      args.push(query.passed ? 1 : 0);
    }
    if (query.cursor !== undefined) {
      const after = decodeLiveScoreCursor(query.cursor);
      where.push("(sampled_at < ? OR (sampled_at = ? AND score_id < ?))");
      args.push(after.sampledAt, after.sampledAt, after.scoreId);
    }
    const whereClause = where.length > 0 ? `WHERE ${where.join(" AND ")}` : "";
    const rows = this.db
      .query<ScoreRow>(
        `SELECT * FROM ${this.table} ${whereClause}
          ORDER BY sampled_at DESC, score_id DESC LIMIT ?`,
      )
      .all(...args, limit + 1);
    const records = rows.slice(0, limit).map(rowToRecord);
    const last = records.at(-1);
    return {
      records,
      nextCursor: rows.length > limit && last !== undefined ? encodeLiveScoreCursor(last) : null,
    };
  }

  async aggregate(query: LiveScoreAggregateQuery = {}): Promise<LiveScoreBucket[]> {
    assertBucketMs(query.bucketMs);
    const { where, args } = filterClause(query);
    const whereClause = where.length > 0 ? `WHERE ${where.join(" AND ")}` : "";
    // Integer division of two INTEGERs floors for the non-negative epoch ms here.
    const bucket =
      query.bucketMs !== undefined ? `(sampled_at / ${query.bucketMs}) * ${query.bucketMs}` : "?";
    const bucketArgs: Arg[] = query.bucketMs !== undefined ? [] : [query.from ?? 0];
    const rows = this.db
      .query<BucketRow>(
        `SELECT ${bucket} AS bucket_start, scorer_id,
                COUNT(*) AS count, SUM(value) AS sum_value,
                COUNT(passed) AS thresholded,
                COALESCE(SUM(CASE WHEN passed = 1 THEN 1 ELSE 0 END), 0) AS passed
           FROM ${this.table} ${whereClause}
          GROUP BY bucket_start, scorer_id
          ORDER BY bucket_start ASC, scorer_id ASC`,
      )
      .all(...bucketArgs, ...args);
    return rows.map((row) => ({
      bucketStart: row.bucket_start,
      scorerId: row.scorer_id,
      count: row.count,
      meanValue: row.sum_value / row.count,
      thresholded: row.thresholded,
      passed: row.passed,
      passRate: row.thresholded > 0 ? row.passed / row.thresholded : null,
    }));
  }

  async purge(params: { readonly before: number; readonly limit?: number }): Promise<number> {
    return this.db.transaction(() => {
      const limitClause = params.limit !== undefined ? "LIMIT ?" : "";
      const args: Arg[] = [params.before];
      if (params.limit !== undefined) args.push(params.limit);
      const doomed = this.db
        .query<{ score_id: string }>(
          `SELECT score_id FROM ${this.table} WHERE sampled_at < ?
            ORDER BY sampled_at ASC, score_id ASC ${limitClause}`,
        )
        .all(...args);
      const remove = this.db.query(`DELETE FROM ${this.table} WHERE score_id = ?`);
      for (const row of doomed) remove.run(row.score_id);
      return doomed.length;
    })();
  }
}

function filterClause(f: LiveScoreFilter): { where: string[]; args: Arg[] } {
  const where: string[] = [];
  const args: Arg[] = [];
  const equals: Array<[string, string | undefined]> = [
    ["namespace_id", f.namespaceId],
    ["agent_id", f.agentId],
    ["agent_version", f.agentVersion],
    ["scorer_id", f.scorerId],
    ["run_id", f.runId],
    ["thread_id", f.threadId],
  ];
  for (const [column, value] of equals) {
    if (value === undefined) continue;
    where.push(`${column} = ?`);
    args.push(value);
  }
  if (f.from !== undefined) {
    where.push("sampled_at >= ?");
    args.push(f.from);
  }
  if (f.to !== undefined) {
    where.push("sampled_at < ?");
    args.push(f.to);
  }
  return { where, args };
}

function rowToRecord(row: ScoreRow): LiveScoreRecord {
  return {
    scoreId: row.score_id,
    namespaceId: row.namespace_id,
    agentId: row.agent_id,
    ...(row.agent_version !== null && { agentVersion: row.agent_version }),
    runId: row.run_id,
    ...(row.thread_id !== null && { threadId: row.thread_id }),
    ...(row.resource_id !== null && { resourceId: row.resource_id }),
    scorerId: row.scorer_id,
    value: row.value,
    ...(row.threshold !== null && { threshold: row.threshold }),
    ...(row.passed !== null && { passed: row.passed === 1 }),
    ...(row.reason !== null && { reason: row.reason }),
    ...(row.label !== null && { label: row.label }),
    ...(row.metadata !== null && {
      metadata: JSON.parse(row.metadata) as Readonly<Record<string, unknown>>,
    }),
    sampledAt: row.sampled_at,
  };
}
