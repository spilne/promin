// ---------------------------------------------------------------------------
// LiveScoreStore — durable storage for live (production-traffic) scores.
//
// One record per (run, scorer): the score a scorer gave one sampled run of
// an agent, with what links it back to the run (namespace, agent version,
// thread, resource, the run's workflow id). Readers page through records
// newest first with a keyset cursor and roll them up into buckets (mean
// value, pass rate, count per scorer per time bucket).
//
// Same pattern as the run and dataset stores: an interface with InMemory /
// Sqlite / Postgres implementations, all passing
// `liveScoreStoreTestSuite` (`@promin/evals/testing`). `sampledAt` is
// stamped by the writer's `WallClock`, and every time window and
// retention cutoff is compared against that same clock's values.
// ---------------------------------------------------------------------------

import type { LiveScore, LiveScoreSink } from "./types.ts";

/** One scorer's verdict on one sampled run. */
export interface LiveScoreRecord {
  /** `${runId}:${scorerId}` — recording the same pair again changes nothing. */
  readonly scoreId: string;
  /** Tenant namespace the run acted in (hosts authorize readers by it). */
  readonly namespaceId: string;
  readonly agentId: string;
  /** The agent version (recipe version) that produced the run. */
  readonly agentVersion?: string;
  /** The run's id — the turn's workflow id where the host knows it. */
  readonly runId: string;
  /** The thread the turn ran on, for thread turns. */
  readonly threadId?: string;
  readonly resourceId?: string;
  readonly scorerId: string;
  /** 0..1. */
  readonly value: number;
  /** The scorer's pass cutoff, when it declares one. */
  readonly threshold?: number;
  /** `value >= threshold`, present only when thresholded. */
  readonly passed?: boolean;
  readonly reason?: string;
  readonly label?: string;
  /** Free-form context (input / output excerpts, latency, …). */
  readonly metadata?: Readonly<Record<string, unknown>>;
  /** Epoch ms, the writer's clock: when the run was sampled. */
  readonly sampledAt: number;
}

/** Filter for `LiveScoreStore.query` / `aggregate`. Fields AND together. */
export interface LiveScoreFilter {
  readonly namespaceId?: string;
  readonly agentId?: string;
  readonly agentVersion?: string;
  readonly scorerId?: string;
  readonly runId?: string;
  readonly threadId?: string;
  /** `sampledAt >= from` (epoch ms). */
  readonly from?: number;
  /** `sampledAt < to` (epoch ms). */
  readonly to?: number;
}

export interface LiveScoreQuery extends LiveScoreFilter {
  /** Only records with `value <= maxValue` (low scores). */
  readonly maxValue?: number;
  /** Only thresholded records that passed (`true`) or failed (`false`). */
  readonly passed?: boolean;
  /** Page size. Default `DEFAULT_LIVE_SCORE_PAGE_SIZE`, at most `MAX_LIVE_SCORE_PAGE_SIZE`. */
  readonly limit?: number;
  /** `nextCursor` of the previous page. */
  readonly cursor?: string;
}

/** One page of records, newest (`sampledAt` desc, then `scoreId` desc) first. */
export interface LiveScorePage {
  readonly records: ReadonlyArray<LiveScoreRecord>;
  /** Pass as `cursor` for the next page; null on the last one. */
  readonly nextCursor: string | null;
}

export interface LiveScoreAggregateQuery extends LiveScoreFilter {
  /**
   * Bucket width (ms). Buckets are aligned to the epoch:
   * `bucketStart = floor(sampledAt / bucketMs) * bucketMs`. Omitted: one
   * bucket per scorer over the whole window (`bucketStart` = `from ?? 0`).
   */
  readonly bucketMs?: number;
}

/** One scorer's roll-up in one time bucket. */
export interface LiveScoreBucket {
  readonly bucketStart: number;
  readonly scorerId: string;
  /** Records in the bucket. */
  readonly count: number;
  readonly meanValue: number;
  /** Records that carried a threshold. */
  readonly thresholded: number;
  /** Thresholded records that passed. */
  readonly passed: number;
  /** `passed / thresholded`; null when no record was thresholded. */
  readonly passRate: number | null;
}

/** Durable live-score storage. */
export interface LiveScoreStore {
  /**
   * Store records. Idempotent per `scoreId`: a record whose id is stored
   * already is left as it is (the first write wins).
   */
  record(records: ReadonlyArray<LiveScoreRecord>): Promise<void>;
  /** Records matching the query, newest first, a page at a time. */
  query(query?: LiveScoreQuery): Promise<LiveScorePage>;
  /** Roll-ups per (bucket, scorer), ordered by `bucketStart` then `scorerId` ascending. */
  aggregate(query?: LiveScoreAggregateQuery): Promise<LiveScoreBucket[]>;
  /**
   * Delete records sampled before `before` (epoch ms, the writers' clock),
   * at most `limit` of them (oldest first) when set. Resolves the number
   * deleted — retention calls it in batches until fewer than `limit` go.
   */
  purge(params: { readonly before: number; readonly limit?: number }): Promise<number>;
}

export const DEFAULT_LIVE_SCORE_PAGE_SIZE = 50;
export const MAX_LIVE_SCORE_PAGE_SIZE = 500;

/** The page size a query asks for, clamped to 1..`MAX_LIVE_SCORE_PAGE_SIZE`. */
export function liveScorePageSize(limit: number | undefined): number {
  if (limit === undefined || !Number.isFinite(limit)) return DEFAULT_LIVE_SCORE_PAGE_SIZE;
  return Math.min(MAX_LIVE_SCORE_PAGE_SIZE, Math.max(1, Math.floor(limit)));
}

/** The keyset position a cursor names. */
export interface LiveScoreCursor {
  readonly sampledAt: number;
  readonly scoreId: string;
}

/** Encode the position after `record` as an opaque cursor. */
export function encodeLiveScoreCursor(record: LiveScoreCursor): string {
  return Buffer.from(JSON.stringify([record.sampledAt, record.scoreId]), "utf8").toString(
    "base64url",
  );
}

/** Decode a cursor; throws `RangeError` for one this store never issued. */
export function decodeLiveScoreCursor(cursor: string): LiveScoreCursor {
  let parsed: unknown;
  try {
    parsed = JSON.parse(Buffer.from(cursor, "base64url").toString("utf8"));
  } catch {
    throw new RangeError("invalid live score cursor");
  }
  if (
    !Array.isArray(parsed) ||
    parsed.length !== 2 ||
    typeof parsed[0] !== "number" ||
    typeof parsed[1] !== "string"
  ) {
    throw new RangeError("invalid live score cursor");
  }
  return { sampledAt: parsed[0], scoreId: parsed[1] };
}

/** Throw `RangeError` for a non-positive or non-finite bucket width. */
export function assertBucketMs(bucketMs: number | undefined): void {
  if (bucketMs === undefined) return;
  if (!Number.isInteger(bucketMs) || bucketMs <= 0) {
    throw new RangeError(`bucketMs must be a positive integer, got ${bucketMs}`);
  }
}

/** The id of the record of `scorerId` on run `runId`. */
export function liveScoreId(params: { readonly runId: string; readonly scorerId: string }): string {
  return `${params.runId}:${params.scorerId}`;
}

/**
 * The records one `LiveScore` stores: one per score. A score without a
 * namespace lands in `defaultNamespace` (default `"default"`).
 */
export function liveScoreRecords(params: {
  readonly score: LiveScore;
  readonly defaultNamespace?: string;
}): LiveScoreRecord[] {
  const { score } = params;
  const namespaceId = score.namespaceId ?? params.defaultNamespace ?? "default";
  return score.scores.map((entry) => ({
    scoreId: liveScoreId({ runId: score.runId, scorerId: entry.scorerId }),
    namespaceId,
    agentId: score.agentId,
    ...(score.agentVersion !== undefined && { agentVersion: score.agentVersion }),
    runId: score.runId,
    ...(score.threadId !== undefined && { threadId: score.threadId }),
    ...(score.resourceId !== undefined && { resourceId: score.resourceId }),
    scorerId: entry.scorerId,
    value: entry.value,
    ...(entry.threshold !== undefined && { threshold: entry.threshold }),
    ...(entry.passed !== undefined && { passed: entry.passed }),
    ...(entry.reason !== undefined && { reason: entry.reason }),
    ...(entry.label !== undefined && { label: entry.label }),
    ...(score.metadata !== undefined && { metadata: score.metadata }),
    sampledAt: score.sampledAt,
  }));
}

/** A sink that writes each `LiveScore` to a `LiveScoreStore`. */
export function liveScoreStoreSink(params: {
  readonly store: LiveScoreStore;
  readonly defaultNamespace?: string;
}): LiveScoreSink {
  return {
    async record(score) {
      const records = liveScoreRecords({
        score,
        ...(params.defaultNamespace !== undefined && {
          defaultNamespace: params.defaultNamespace,
        }),
      });
      if (records.length > 0) await params.store.record(records);
    },
  };
}
