// ---------------------------------------------------------------------------
// liveScoreStoreTestSuite — shared conformance suite for LiveScoreStore.
// Every backend (InMemory / Sqlite / Postgres) runs this exact suite.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { liveScoreId, type LiveScoreRecord, type LiveScoreStore } from "./store.ts";

function rec(over: Partial<LiveScoreRecord> & { runId: string }): LiveScoreRecord {
  const scorerId = over.scorerId ?? "faithfulness";
  return {
    scoreId: liveScoreId({ runId: over.runId, scorerId }),
    namespaceId: "ns",
    agentId: "bot",
    scorerId,
    value: 1,
    sampledAt: 1_000,
    ...over,
  };
}

/** Run the LiveScoreStore conformance suite against a fresh store per test. */
export function liveScoreStoreTestSuite(
  makeStore: () => LiveScoreStore | Promise<LiveScoreStore>,
): void {
  describe("LiveScoreStore conformance", () => {
    it("round-trips every field of a record", async () => {
      const store = await makeStore();
      const full = rec({
        runId: "run-1",
        agentVersion: "v3",
        threadId: "t-1",
        resourceId: "user-1",
        value: 0.25,
        threshold: 0.5,
        passed: false,
        reason: "claims a refund policy the context does not state",
        label: "unsupported",
        metadata: { input: "q", output: "a", latencyMs: 12 },
        sampledAt: 5_000,
      });
      const bare = rec({ runId: "run-2", sampledAt: 4_000 });
      await store.record([full, bare]);
      const page = await store.query({ namespaceId: "ns" });
      expect(page.records).toEqual([full, bare]);
      expect(page.nextCursor).toBeNull();
    });

    it("keeps the first write of a score id", async () => {
      const store = await makeStore();
      await store.record([rec({ runId: "r", value: 0.2 })]);
      await store.record([rec({ runId: "r", value: 0.9 })]);
      const { records } = await store.query({});
      expect(records.map((r) => r.value)).toEqual([0.2]);
    });

    it("records an empty batch as a no-op", async () => {
      const store = await makeStore();
      await store.record([]);
      expect((await store.query({})).records).toEqual([]);
    });

    it("filters by namespace, agent, version, scorer, run, thread and window", async () => {
      const store = await makeStore();
      await store.record([
        rec({ runId: "a", agentVersion: "v1", threadId: "t1", sampledAt: 100 }),
        rec({ runId: "b", agentVersion: "v2", threadId: "t2", sampledAt: 200 }),
        rec({ runId: "c", agentVersion: "v2", scorerId: "toxicity", sampledAt: 300 }),
        rec({ runId: "d", agentId: "other", sampledAt: 400 }),
        rec({ runId: "e", namespaceId: "ns2", sampledAt: 500 }),
      ]);
      const runs = async (q: Parameters<LiveScoreStore["query"]>[0]) =>
        (await store.query(q)).records.map((r) => r.runId);
      expect(await runs({ namespaceId: "ns" })).toEqual(["d", "c", "b", "a"]);
      expect(await runs({ namespaceId: "ns", agentId: "bot" })).toEqual(["c", "b", "a"]);
      expect(await runs({ agentVersion: "v2" })).toEqual(["c", "b"]);
      expect(await runs({ scorerId: "toxicity" })).toEqual(["c"]);
      expect(await runs({ runId: "b" })).toEqual(["b"]);
      expect(await runs({ threadId: "t1" })).toEqual(["a"]);
      // `from` inclusive, `to` exclusive.
      expect(await runs({ from: 200, to: 400 })).toEqual(["c", "b"]);
    });

    it("finds low and failing scores", async () => {
      const store = await makeStore();
      await store.record([
        rec({ runId: "good", value: 0.9, threshold: 0.5, passed: true, sampledAt: 1 }),
        rec({ runId: "bad", value: 0.1, threshold: 0.5, passed: false, sampledAt: 2 }),
        rec({ runId: "plain", value: 0.3, sampledAt: 3 }),
      ]);
      const runs = async (q: Parameters<LiveScoreStore["query"]>[0]) =>
        (await store.query(q)).records.map((r) => r.runId);
      expect(await runs({ maxValue: 0.3 })).toEqual(["plain", "bad"]);
      expect(await runs({ passed: false })).toEqual(["bad"]);
      expect(await runs({ passed: true })).toEqual(["good"]);
    });

    it("pages newest first with a keyset cursor, ties broken by score id", async () => {
      const store = await makeStore();
      const records = [
        rec({ runId: "r1", sampledAt: 10 }),
        rec({ runId: "r2", sampledAt: 20 }),
        rec({ runId: "r3", sampledAt: 20 }),
        rec({ runId: "r4", sampledAt: 30 }),
        rec({ runId: "r5", sampledAt: 40 }),
      ];
      await store.record(records);
      const seen: string[] = [];
      let cursor: string | undefined;
      for (let i = 0; i < 10; i += 1) {
        const page = await store.query({ limit: 2, ...(cursor !== undefined && { cursor }) });
        seen.push(...page.records.map((r) => r.runId));
        if (page.nextCursor === null) break;
        cursor = page.nextCursor;
      }
      expect(seen).toEqual(["r5", "r4", "r3", "r2", "r1"]);
      // A record written behind the cursor does not shift later pages.
      const first = await store.query({ limit: 2 });
      await store.record([rec({ runId: "r6", sampledAt: 50 })]);
      const second = await store.query({ limit: 2, cursor: first.nextCursor! });
      expect(second.records.map((r) => r.runId)).toEqual(["r3", "r2"]);
    });

    it("answers the last page without a cursor", async () => {
      const store = await makeStore();
      await store.record([rec({ runId: "x", sampledAt: 1 }), rec({ runId: "y", sampledAt: 2 })]);
      const page = await store.query({ limit: 2 });
      expect(page.records.length).toBe(2);
      expect(page.nextCursor).toBeNull();
    });

    it("rejects a cursor it never issued", async () => {
      const store = await makeStore();
      await expect(store.query({ cursor: "not-a-cursor" })).rejects.toThrow(RangeError);
    });

    it("aggregates mean, pass rate and count per epoch-aligned bucket and scorer", async () => {
      const store = await makeStore();
      await store.record([
        rec({ runId: "a", value: 1, threshold: 0.5, passed: true, sampledAt: 1_000 }),
        rec({ runId: "b", value: 0, threshold: 0.5, passed: false, sampledAt: 1_500 }),
        rec({ runId: "c", value: 0.5, sampledAt: 1_999 }),
        rec({ runId: "d", value: 0.8, threshold: 0.5, passed: true, sampledAt: 2_000 }),
        rec({ runId: "a", scorerId: "toxicity", value: 1, sampledAt: 1_200 }),
        rec({ runId: "z", agentId: "other", value: 0, sampledAt: 1_000 }),
      ]);
      const buckets = await store.aggregate({ agentId: "bot", bucketMs: 1_000 });
      expect(buckets.length).toBe(3);
      const [first, second, third] = buckets;
      expect(first).toMatchObject({
        bucketStart: 1_000,
        scorerId: "faithfulness",
        count: 3,
        thresholded: 2,
        passed: 1,
        passRate: 0.5,
      });
      expect(first!.meanValue).toBeCloseTo(0.5, 9);
      expect(second).toEqual({
        bucketStart: 1_000,
        scorerId: "toxicity",
        count: 1,
        meanValue: 1,
        thresholded: 0,
        passed: 0,
        passRate: null,
      });
      expect(third).toMatchObject({ bucketStart: 2_000, scorerId: "faithfulness", count: 1 });
      expect(third!.meanValue).toBeCloseTo(0.8, 9);
      expect(third!.passRate).toBe(1);
    });

    it("aggregates one bucket per scorer over the window without bucketMs", async () => {
      const store = await makeStore();
      await store.record([
        rec({ runId: "a", value: 0.2, sampledAt: 100 }),
        rec({ runId: "b", value: 0.4, sampledAt: 900 }),
        rec({ runId: "c", value: 1, sampledAt: 2_000 }),
      ]);
      const buckets = await store.aggregate({ from: 50, to: 1_000 });
      expect(buckets.length).toBe(1);
      expect(buckets[0]).toMatchObject({ bucketStart: 50, scorerId: "faithfulness", count: 2 });
      expect(buckets[0]!.meanValue).toBeCloseTo(0.3, 9);
      const all = await store.aggregate({});
      expect(all[0]).toMatchObject({ bucketStart: 0, count: 3 });
    });

    it("rejects a non-positive bucket width", async () => {
      const store = await makeStore();
      await expect(store.aggregate({ bucketMs: 0 })).rejects.toThrow(RangeError);
    });

    it("purges records sampled before a cutoff, oldest first, in batches", async () => {
      const store = await makeStore();
      await store.record([
        rec({ runId: "a", sampledAt: 1 }),
        rec({ runId: "b", sampledAt: 2 }),
        rec({ runId: "c", sampledAt: 3 }),
        rec({ runId: "d", sampledAt: 10 }),
      ]);
      expect(await store.purge({ before: 10, limit: 2 })).toBe(2);
      expect((await store.query({})).records.map((r) => r.runId)).toEqual(["d", "c"]);
      expect(await store.purge({ before: 10, limit: 2 })).toBe(1);
      expect(await store.purge({ before: 10 })).toBe(0);
      expect((await store.query({})).records.map((r) => r.runId)).toEqual(["d"]);
    });
  });
}
