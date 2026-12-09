// ---------------------------------------------------------------------------
// InMemoryLiveScoreStore — process-local `LiveScoreStore`, for tests,
// demos and single-process hosts that do not need scores to survive a
// restart. Same semantics as the SQLite / Postgres stores.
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
} from "./store.ts";

export class InMemoryLiveScoreStore implements LiveScoreStore {
  private readonly records = new Map<string, LiveScoreRecord>();

  async record(records: ReadonlyArray<LiveScoreRecord>): Promise<void> {
    for (const record of records) {
      if (!this.records.has(record.scoreId)) this.records.set(record.scoreId, record);
    }
  }

  async query(query: LiveScoreQuery = {}): Promise<LiveScorePage> {
    const limit = liveScorePageSize(query.limit);
    const after = query.cursor !== undefined ? decodeLiveScoreCursor(query.cursor) : undefined;
    const matching = [...this.records.values()]
      .filter((r) => matches(r, query))
      .filter((r) => query.maxValue === undefined || r.value <= query.maxValue)
      .filter((r) => query.passed === undefined || r.passed === query.passed)
      .filter(
        (r) =>
          after === undefined ||
          r.sampledAt < after.sampledAt ||
          (r.sampledAt === after.sampledAt && r.scoreId < after.scoreId),
      )
      .sort(newestFirst);
    const records = matching.slice(0, limit);
    const last = records.at(-1);
    return {
      records,
      nextCursor:
        matching.length > limit && last !== undefined ? encodeLiveScoreCursor(last) : null,
    };
  }

  async aggregate(query: LiveScoreAggregateQuery = {}): Promise<LiveScoreBucket[]> {
    assertBucketMs(query.bucketMs);
    const groups = new Map<
      string,
      { bucketStart: number; scorerId: string; sum: number; count: number; t: number; p: number }
    >();
    for (const r of this.records.values()) {
      if (!matches(r, query)) continue;
      const bucketStart =
        query.bucketMs !== undefined
          ? Math.floor(r.sampledAt / query.bucketMs) * query.bucketMs
          : (query.from ?? 0);
      const key = JSON.stringify([bucketStart, r.scorerId]);
      const group = groups.get(key) ?? {
        bucketStart,
        scorerId: r.scorerId,
        sum: 0,
        count: 0,
        t: 0,
        p: 0,
      };
      group.sum += r.value;
      group.count += 1;
      if (r.passed !== undefined) {
        group.t += 1;
        if (r.passed) group.p += 1;
      }
      groups.set(key, group);
    }
    return [...groups.values()]
      .sort((a, b) =>
        a.bucketStart !== b.bucketStart
          ? a.bucketStart - b.bucketStart
          : a.scorerId < b.scorerId
            ? -1
            : a.scorerId > b.scorerId
              ? 1
              : 0,
      )
      .map((g) => ({
        bucketStart: g.bucketStart,
        scorerId: g.scorerId,
        count: g.count,
        meanValue: g.sum / g.count,
        thresholded: g.t,
        passed: g.p,
        passRate: g.t > 0 ? g.p / g.t : null,
      }));
  }

  async purge(params: { readonly before: number; readonly limit?: number }): Promise<number> {
    const old = [...this.records.values()]
      .filter((r) => r.sampledAt < params.before)
      .sort((a, b) => a.sampledAt - b.sampledAt || (a.scoreId < b.scoreId ? -1 : 1));
    const doomed = params.limit !== undefined ? old.slice(0, params.limit) : old;
    for (const r of doomed) this.records.delete(r.scoreId);
    return doomed.length;
  }
}

function matches(r: LiveScoreRecord, f: LiveScoreFilter): boolean {
  return (
    (f.namespaceId === undefined || r.namespaceId === f.namespaceId) &&
    (f.agentId === undefined || r.agentId === f.agentId) &&
    (f.agentVersion === undefined || r.agentVersion === f.agentVersion) &&
    (f.scorerId === undefined || r.scorerId === f.scorerId) &&
    (f.runId === undefined || r.runId === f.runId) &&
    (f.threadId === undefined || r.threadId === f.threadId) &&
    (f.from === undefined || r.sampledAt >= f.from) &&
    (f.to === undefined || r.sampledAt < f.to)
  );
}

function newestFirst(a: LiveScoreRecord, b: LiveScoreRecord): number {
  if (a.sampledAt !== b.sampledAt) return b.sampledAt - a.sampledAt;
  return a.scoreId < b.scoreId ? 1 : a.scoreId > b.scoreId ? -1 : 0;
}
