// ---------------------------------------------------------------------------
// PostgresLiveScoreStore — Postgres-backed `LiveScoreStore`.
//
// One `eval_live_score` row per (run, scorer) score, keyed by `score_id`;
// the first write of an id wins (ON CONFLICT DO NOTHING). Pages are read
// newest first by the keyset (`sampled_at` DESC, `score_id` DESC), with
// `score_id` compared under `COLLATE "C"` so the order is byte order —
// the same as the in-memory and SQLite stores — whatever the database's
// collation. `sampled_at` is the writer's clock (an app-stamped column),
// so windows and purge cutoffs are the caller's values, never `NOW()`.
// ---------------------------------------------------------------------------

import { and, asc, desc, eq, gte, lt, lte, or, sql, type SQL } from "drizzle-orm";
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
import { execRaw, type DrizzleDb } from "@spilne/perfect-postgres";
import { evalLiveScore } from "../schema.ts";

export interface PostgresLiveScoreStoreConfig {
  readonly db: DrizzleDb;
}

type ScoreRow = typeof evalLiveScore.$inferSelect;

/** `score_id` in byte order, for ordering and keyset comparisons. */
const scoreIdC = sql`${evalLiveScore.scoreId} COLLATE "C"`;

export class PostgresLiveScoreStore implements LiveScoreStore {
  private readonly db: DrizzleDb;

  constructor(config: PostgresLiveScoreStoreConfig) {
    this.db = config.db;
  }

  async record(records: ReadonlyArray<LiveScoreRecord>): Promise<void> {
    if (records.length === 0) return;
    await this.db
      .insert(evalLiveScore)
      .values(
        records.map((r) => ({
          scoreId: r.scoreId,
          namespaceId: r.namespaceId,
          agentId: r.agentId,
          agentVersion: r.agentVersion ?? null,
          runId: r.runId,
          threadId: r.threadId ?? null,
          resourceId: r.resourceId ?? null,
          scorerId: r.scorerId,
          value: r.value,
          threshold: r.threshold ?? null,
          passed: r.passed ?? null,
          reason: r.reason ?? null,
          label: r.label ?? null,
          metadata: r.metadata ?? null,
          sampledAt: r.sampledAt,
        })),
      )
      .onConflictDoNothing({ target: evalLiveScore.scoreId });
  }

  async query(query: LiveScoreQuery = {}): Promise<LiveScorePage> {
    const limit = liveScorePageSize(query.limit);
    const conditions = filterConditions(query);
    if (query.maxValue !== undefined) conditions.push(lte(evalLiveScore.value, query.maxValue));
    if (query.passed !== undefined) conditions.push(eq(evalLiveScore.passed, query.passed));
    if (query.cursor !== undefined) {
      const after = decodeLiveScoreCursor(query.cursor);
      const keyset = or(
        lt(evalLiveScore.sampledAt, after.sampledAt),
        and(
          eq(evalLiveScore.sampledAt, after.sampledAt),
          sql`${scoreIdC} < ${after.scoreId} COLLATE "C"`,
        ),
      );
      if (keyset !== undefined) conditions.push(keyset);
    }
    let q = this.db.select().from(evalLiveScore).$dynamic();
    if (conditions.length > 0) q = q.where(and(...conditions));
    const rows = await q.orderBy(desc(evalLiveScore.sampledAt), desc(scoreIdC)).limit(limit + 1);
    const records = rows.slice(0, limit).map(rowToRecord);
    const last = records.at(-1);
    return {
      records,
      nextCursor: rows.length > limit && last !== undefined ? encodeLiveScoreCursor(last) : null,
    };
  }

  async aggregate(query: LiveScoreAggregateQuery = {}): Promise<LiveScoreBucket[]> {
    assertBucketMs(query.bucketMs);
    const conditions = filterConditions(query);
    // bigint / bigint is integer division in Postgres; epoch ms are non-negative.
    const bucket =
      query.bucketMs !== undefined
        ? sql<number>`((${evalLiveScore.sampledAt} / ${query.bucketMs}::bigint) * ${query.bucketMs}::bigint)`
        : sql<number>`${query.from ?? 0}::bigint`;
    const bucketStart = sql<string>`${bucket}`.as("bucket_start");
    let q = this.db
      .select({
        bucketStart,
        scorerId: evalLiveScore.scorerId,
        count: sql<number>`COUNT(*)::int`,
        sumValue: sql<number>`SUM(${evalLiveScore.value})::double precision`,
        thresholded: sql<number>`COUNT(${evalLiveScore.passed})::int`,
        passed: sql<number>`COUNT(*) FILTER (WHERE ${evalLiveScore.passed})::int`,
      })
      .from(evalLiveScore)
      .$dynamic();
    if (conditions.length > 0) q = q.where(and(...conditions));
    const rows = await q
      .groupBy(sql`bucket_start`, evalLiveScore.scorerId)
      .orderBy(asc(sql`bucket_start`), asc(sql`${evalLiveScore.scorerId} COLLATE "C"`));
    return rows.map((row) => ({
      bucketStart: Number(row.bucketStart),
      scorerId: row.scorerId,
      count: row.count,
      meanValue: row.sumValue / row.count,
      thresholded: row.thresholded,
      passed: row.passed,
      passRate: row.thresholded > 0 ? row.passed / row.thresholded : null,
    }));
  }

  async purge(params: { readonly before: number; readonly limit?: number }): Promise<number> {
    const limitClause = params.limit !== undefined ? sql`LIMIT ${params.limit}` : sql``;
    const deleted = await execRaw(
      this.db,
      sql`
      DELETE FROM ${evalLiveScore}
       WHERE ${evalLiveScore.scoreId} IN (
         SELECT ${evalLiveScore.scoreId} FROM ${evalLiveScore}
          WHERE ${evalLiveScore.sampledAt} < ${params.before}
          ORDER BY ${evalLiveScore.sampledAt} ASC, ${scoreIdC} ASC
          ${limitClause}
       )
      RETURNING ${evalLiveScore.scoreId}`,
    );
    return deleted.length;
  }
}

function filterConditions(f: LiveScoreFilter): SQL[] {
  const conditions: SQL[] = [];
  if (f.namespaceId !== undefined) conditions.push(eq(evalLiveScore.namespaceId, f.namespaceId));
  if (f.agentId !== undefined) conditions.push(eq(evalLiveScore.agentId, f.agentId));
  if (f.agentVersion !== undefined) {
    conditions.push(eq(evalLiveScore.agentVersion, f.agentVersion));
  }
  if (f.scorerId !== undefined) conditions.push(eq(evalLiveScore.scorerId, f.scorerId));
  if (f.runId !== undefined) conditions.push(eq(evalLiveScore.runId, f.runId));
  if (f.threadId !== undefined) conditions.push(eq(evalLiveScore.threadId, f.threadId));
  if (f.from !== undefined) conditions.push(gte(evalLiveScore.sampledAt, f.from));
  if (f.to !== undefined) conditions.push(lt(evalLiveScore.sampledAt, f.to));
  return conditions;
}

function rowToRecord(row: ScoreRow): LiveScoreRecord {
  return {
    scoreId: row.scoreId,
    namespaceId: row.namespaceId,
    agentId: row.agentId,
    ...(row.agentVersion !== null && { agentVersion: row.agentVersion }),
    runId: row.runId,
    ...(row.threadId !== null && { threadId: row.threadId }),
    ...(row.resourceId !== null && { resourceId: row.resourceId }),
    scorerId: row.scorerId,
    value: row.value,
    ...(row.threshold !== null && { threshold: row.threshold }),
    ...(row.passed !== null && { passed: row.passed }),
    ...(row.reason !== null && { reason: row.reason }),
    ...(row.label !== null && { label: row.label }),
    ...(row.metadata !== null && {
      metadata: row.metadata as Readonly<Record<string, unknown>>,
    }),
    sampledAt: row.sampledAt,
  };
}
