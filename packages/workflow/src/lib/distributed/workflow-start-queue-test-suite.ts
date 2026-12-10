// ---------------------------------------------------------------------------
// Portable WorkflowStartQueue conformance suite. Every implementation
// (in-memory, SQLite, Postgres) must pass.
//
// The factory receives a `FakeWallClock` and a reclaim window; the queue
// must use both so the suite can drive staleness deterministically.
//
// Usage:
//   import { workflowStartQueueTestSuite } from "@promin/workflow/testing";
//   workflowStartQueueTestSuite(({ clock, reclaimAfterMs }) =>
//     new InMemoryWorkflowStartQueue({ clock, reclaimAfterMs }),
//   );
// ---------------------------------------------------------------------------

import { describe, it, expect } from "bun:test";
import {
  DEAD_WORKER_START_ERROR,
  MAX_START_ERROR_CHARS,
  startBackoffMs,
  type WorkflowStartQueue,
} from "./workflow-start-queue.ts";
import { FakeWallClock } from "../shared/wall-clock.ts";

const ANY_VERSION: ReadonlyArray<string> = [];
const RECLAIM_AFTER_MS = 1_000;
const SUITE_START_TIME = "2026-01-01T00:00:00Z";

export interface WorkflowStartQueueSuiteFactoryParams {
  /** Time source the queue must use for every stamp and cutoff. */
  readonly clock: FakeWallClock;
  /** Reclaim window the queue must be configured with. */
  readonly reclaimAfterMs: number;
}

export interface WorkflowStartQueueSuiteOptions {
  /**
   * The queue stamps and expires claims on a server clock (Postgres
   * `NOW()`), not the injected one: skip the tests that drive time with
   * the `FakeWallClock` (cover those against the real clock).
   */
  readonly serverClock?: boolean;
}

export function workflowStartQueueTestSuite(
  factory: (
    params: WorkflowStartQueueSuiteFactoryParams,
  ) => WorkflowStartQueue | Promise<WorkflowStartQueue>,
  options: WorkflowStartQueueSuiteOptions = {},
): void {
  const clockIt = options.serverClock ? it.skip : it;
  async function makeWithClock(): Promise<{
    q: WorkflowStartQueue;
    clock: FakeWallClock;
  }> {
    const clock = FakeWallClock.create(SUITE_START_TIME);
    const q = await factory({ clock, reclaimAfterMs: RECLAIM_AFTER_MS });
    return { q, clock };
  }

  async function make(): Promise<WorkflowStartQueue> {
    return (await makeWithClock()).q;
  }

  describe("WorkflowStartQueue conformance", () => {
    it("releaseClaimsOf frees one worker's claims at once and fences its token", async () => {
      const q = await make();
      const specs = [{ name: "wf", versions: ANY_VERSION }];
      for (const id of ["run-1", "run-2", "run-3"]) {
        await q.enqueue({ workflowId: id, workflowName: "wf" });
      }
      const deadClaims = await q.claim({
        workflowSpecs: specs,
        workerId: "dead",
        limit: 2,
      });
      const liveClaims = await q.claim({
        workflowSpecs: specs,
        workerId: "live",
        limit: 5,
      });
      expect(deadClaims).toHaveLength(2);
      expect(liveClaims).toHaveLength(1);
      const deadIds = deadClaims.map((r) => r.workflowId).sort();

      const freed = await q.releaseClaimsOf({ workerId: "dead" });
      expect(freed.map((r) => r.workflowId).sort()).toEqual(deadIds);
      expect(freed.every((r) => r.claimToken === undefined)).toBe(true);
      // The dead worker's late writes are fenced out.
      const stale = deadClaims[0]!;
      expect(await q.heartbeat({ id: stale.id, claimToken: stale.claimToken! })).toBe(false);
      expect(await q.complete({ id: stale.id, claimToken: stale.claimToken! })).toBe(false);
      // Its starts are claimable at once; the live worker's claim is untouched.
      const retaken = await q.claim({
        workflowSpecs: specs,
        workerId: "peer",
        limit: 5,
      });
      expect(retaken.map((r) => r.workflowId).sort()).toEqual(deadIds);
      const live = liveClaims[0]!;
      expect(await q.heartbeat({ id: live.id, claimToken: live.claimToken! })).toBe(true);
      expect(await q.releaseClaimsOf({ workerId: "nobody" })).toEqual([]);
    });

    it("find returns a run's start, or undefined", async () => {
      const q = await make();
      expect(await q.find({ workflowId: "a" })).toBeUndefined();
      await q.enqueue({ workflowId: "a", workflowName: "wf", version: "3" });
      const pending = await q.find({ workflowId: "a" });
      expect(pending).toMatchObject({
        workflowId: "a",
        workflowName: "wf",
        version: "3",
      });
      expect(pending?.claimToken).toBeUndefined();
      const [claimed] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        workerId: "w",
        limit: 1,
      });
      expect((await q.find({ workflowId: "a" }))?.claimToken).toBe(claimed!.claimToken);
      await q.complete({ id: claimed!.id, claimToken: claimed!.claimToken! });
      expect(await q.find({ workflowId: "a" })).toBeUndefined();
    });

    it("missingStarts names the runs with no start record, in order", async () => {
      const q = await make();
      expect(await q.missingStarts({ workflowIds: [] })).toEqual([]);
      await q.enqueue({ workflowId: "queued", workflowName: "wf" });
      await q.enqueue({ workflowId: "claimed", workflowName: "wf" });
      await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        workerId: "w",
        limit: 1,
      });
      expect(
        await q.missingStarts({
          workflowIds: ["lost-b", "queued", "claimed", "lost-a", "it's"],
        }),
      ).toEqual(["lost-b", "lost-a", "it's"]);
    });

    it("metrics counts pending, claimed and parked starts per workflow and version", async () => {
      const q = await make();
      expect(await q.metrics()).toEqual([]);
      await q.enqueue({ workflowId: "a", workflowName: "wf", version: "1" });
      await q.enqueue({ workflowId: "b", workflowName: "wf", version: "1" });
      await q.enqueue({ workflowId: "d", workflowName: "other", version: "2" });
      await q.claim({
        workflowSpecs: [{ name: "wf", versions: ["1"] }],
        workerId: "w",
        limit: 1,
      });
      await q.claim({
        workflowSpecs: [{ name: "other", versions: [] }],
        workerId: "w",
        limit: 1,
      });
      // Queued after the claims: a versionless start matches a versioned claim too.
      await q.enqueue({ workflowId: "c", workflowName: "wf" });

      const metrics = await q.metrics();
      expect(metrics.map(({ oldestPendingAgeMs: _age, ...m }) => m)).toEqual([
        {
          workflowName: "other",
          version: "2",
          pending: 0,
          claimed: 1,
          parked: 0,
        },
        { workflowName: "wf", pending: 1, claimed: 0, parked: 0 },
        { workflowName: "wf", version: "1", pending: 1, claimed: 1, parked: 0 },
      ]);
      expect(metrics[0]!.oldestPendingAgeMs).toBe(0);
      expect(metrics.every((m) => m.oldestPendingAgeMs >= 0)).toBe(true);
    });

    clockIt("metrics ages the oldest pending start on the queue's clock", async () => {
      const { q, clock } = await makeWithClock();
      await q.enqueue({ workflowId: "old", workflowName: "wf" });
      clock.advance(5_000);
      await q.enqueue({ workflowId: "new", workflowName: "wf" });
      clock.advance(1_000);
      expect((await q.metrics())[0]).toMatchObject({
        pending: 2,
        oldestPendingAgeMs: 6_000,
      });
    });

    it("starts empty", async () => {
      const q = await make();
      expect(await q.list()).toEqual([]);
    });

    it("enqueue then claim returns the record", async () => {
      const q = await make();
      const { id } = await q.enqueue({
        workflowId: "wf-1",
        workflowName: "hello",
      });
      expect(typeof id).toBe("string");
      const claimed = await q.claim({
        workflowSpecs: [{ name: "hello", versions: ANY_VERSION }],
        workerId: "w1",
        limit: 10,
      });
      expect(claimed.length).toBe(1);
      expect(claimed[0]?.workflowId).toBe("wf-1");
      expect(claimed[0]?.workflowName).toBe("hello");
      expect(claimed[0]?.claimedBy).toBe("w1");
      expect(typeof claimed[0]?.claimedAt).toBe("number");
    });

    it("claim respects the limit", async () => {
      const q = await make();
      for (let i = 0; i < 5; i++) {
        await q.enqueue({ workflowId: `wf-${i}`, workflowName: "hello" });
      }
      const claimed = await q.claim({
        workflowSpecs: [{ name: "hello", versions: ANY_VERSION }],
        limit: 2,
      });
      expect(claimed.length).toBe(2);
    });

    it("claim only returns starts the worker can run by name", async () => {
      const q = await make();
      await q.enqueue({ workflowId: "a", workflowName: "alpha" });
      await q.enqueue({ workflowId: "b", workflowName: "beta" });
      const claimed = await q.claim({
        workflowSpecs: [{ name: "alpha", versions: ANY_VERSION }],
        limit: 10,
      });
      expect(claimed.length).toBe(1);
      expect(claimed[0]?.workflowName).toBe("alpha");
    });

    it("version filter: workers with a versions list only claim matching versions", async () => {
      const q = await make();
      await q.enqueue({
        workflowId: "v1",
        workflowName: "wf",
        version: "1",
      });
      await q.enqueue({
        workflowId: "v2",
        workflowName: "wf",
        version: "2",
      });
      const claimed = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ["2"] }],
        limit: 10,
      });
      expect(claimed.length).toBe(1);
      expect(claimed[0]?.version).toBe("2");
    });

    it("versionless start matches any worker advertising the name", async () => {
      const q = await make();
      await q.enqueue({ workflowId: "x", workflowName: "wf" });
      const claimed = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ["3"] }],
        limit: 10,
      });
      // Versionless starts shouldn't be filtered out by a version-pinned spec
      expect(claimed.length).toBe(1);
    });

    it("claimed records do not appear in subsequent claim calls", async () => {
      const q = await make();
      await q.enqueue({ workflowId: "a", workflowName: "wf" });
      const first = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 10,
      });
      expect(first.length).toBe(1);
      const second = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 10,
      });
      expect(second.length).toBe(0);
    });

    it("complete removes a claimed record", async () => {
      const q = await make();
      await q.enqueue({ workflowId: "a", workflowName: "wf" });
      const claimed = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 10,
      });
      const claimedId = claimed[0]!.id;
      expect((await q.list()).length).toBe(1);
      expect(
        await q.complete({
          id: claimedId,
          claimToken: claimed[0]!.claimToken!,
        }),
      ).toBe(true);
      expect((await q.list()).length).toBe(0);
    });

    it("complete on unknown id returns false", async () => {
      const q = await make();
      expect(await q.complete({ id: "never-existed", claimToken: "nope" })).toBe(false);
    });

    clockIt("claim stamps a claim token and the first heartbeat", async () => {
      const { q, clock } = await makeWithClock();
      await q.enqueue({ workflowId: "a", workflowName: "wf" });
      await q.enqueue({ workflowId: "b", workflowName: "wf" });
      const claimed = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 10,
      });
      expect(claimed.length).toBe(2);
      for (const rec of claimed) {
        expect(typeof rec.claimToken).toBe("string");
        expect(rec.claimToken!.length).toBeGreaterThan(0);
        expect(rec.heartbeatAt).toBe(clock.currentTimeMs());
      }
      expect(claimed[0]!.claimToken).not.toBe(claimed[1]!.claimToken);
    });

    it("heartbeat returns true for the current claim and false for a wrong token", async () => {
      const q = await make();
      await q.enqueue({ workflowId: "a", workflowName: "wf" });
      const [rec] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 1,
      });
      expect(await q.heartbeat({ id: rec!.id, claimToken: rec!.claimToken! })).toBe(true);
      expect(await q.heartbeat({ id: rec!.id, claimToken: "stale" })).toBe(false);
      expect(await q.heartbeat({ id: "never-existed", claimToken: "x" })).toBe(false);
    });

    it("complete with a stale token returns false and leaves the record", async () => {
      const q = await make();
      await q.enqueue({ workflowId: "a", workflowName: "wf" });
      const [rec] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 1,
      });
      expect(await q.complete({ id: rec!.id, claimToken: "stale" })).toBe(false);
      const all = await q.list();
      expect(all.length).toBe(1);
      expect(all[0]?.id).toBe(rec!.id);
      // The real claimant can still finish it.
      expect(await q.heartbeat({ id: rec!.id, claimToken: rec!.claimToken! })).toBe(true);
    });

    clockIt(
      "a stale claim is reclaimed under a new token; the old token is fenced out",
      async () => {
        const { q, clock } = await makeWithClock();
        await q.enqueue({ workflowId: "a", workflowName: "wf" });
        const [first] = await q.claim({
          workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
          workerId: "w1",
          limit: 1,
        });

        clock.advance(RECLAIM_AFTER_MS + 1);
        const [second] = await q.claim({
          workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
          workerId: "w2",
          limit: 1,
        });
        expect(second?.id).toBe(first!.id);
        expect(second?.claimedBy).toBe("w2");
        expect(second?.claimToken).not.toBe(first!.claimToken);

        const stale = { id: first!.id, claimToken: first!.claimToken! };
        const current = { id: second!.id, claimToken: second!.claimToken! };
        expect(await q.heartbeat(stale)).toBe(false);
        expect(await q.complete(stale)).toBe(false);
        expect((await q.list()).length).toBe(1);

        expect(await q.heartbeat(current)).toBe(true);
        expect(await q.complete(current)).toBe(true);
        expect((await q.list()).length).toBe(0);
      },
    );

    clockIt("a heartbeating claim is not reclaimed past the original window", async () => {
      const { q, clock } = await makeWithClock();
      await q.enqueue({ workflowId: "a", workflowName: "wf" });
      const [rec] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        workerId: "w1",
        limit: 1,
      });
      const ref = { id: rec!.id, claimToken: rec!.claimToken! };

      // Heartbeat every half window, for three full windows.
      for (let i = 0; i < 6; i++) {
        clock.advance(RECLAIM_AFTER_MS / 2);
        expect(await q.heartbeat(ref)).toBe(true);
      }
      const stolen = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        workerId: "w2",
        limit: 1,
      });
      expect(stolen.length).toBe(0);

      // Once heartbeats stop, the window applies from the last one.
      clock.advance(RECLAIM_AFTER_MS + 1);
      const reclaimed = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        workerId: "w2",
        limit: 1,
      });
      expect(reclaimed.length).toBe(1);
      expect(await q.heartbeat(ref)).toBe(false);
    });

    it("metadata round-trips through enqueue/claim", async () => {
      const q = await make();
      await q.enqueue({
        workflowId: "a",
        workflowName: "wf",
        metadata: { source: "test", n: 42 },
      });
      const claimed = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 1,
      });
      expect(claimed[0]?.metadata).toEqual({ source: "test", n: 42 });
    });

    it("enqueue is idempotent on workflowId while a record exists", async () => {
      const q = await make();
      const first = await q.enqueue({ workflowId: "a", workflowName: "wf" });
      expect(first.created).toBe(true);
      expect(first.claimable).toBe(true);
      const again = await q.enqueue({ workflowId: "a", workflowName: "wf" });
      expect(again).toEqual({ id: first.id, created: false, claimable: false });
      expect((await q.list()).length).toBe(1);

      // Still one record while it is claimed.
      const [rec] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 1,
      });
      const whileClaimed = await q.enqueue({
        workflowId: "a",
        workflowName: "wf",
      });
      expect(whileClaimed).toEqual({
        id: first.id,
        created: false,
        claimable: false,
      });
      expect((await q.list()).length).toBe(1);

      // Enqueued again while claimed: completing the claim puts the start
      // back to pending, so the run is driven once more.
      expect(await q.complete({ id: rec!.id, claimToken: rec!.claimToken! })).toBe(true);
      const [again2] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 1,
      });
      expect(again2?.id).toBe(first.id);
      expect(again2?.claimToken).not.toBe(rec!.claimToken);
      expect(await q.complete({ id: again2!.id, claimToken: again2!.claimToken! })).toBe(true);
      expect(await q.list()).toHaveLength(0);

      // Once completed with no enqueue in between, the run can be queued afresh.
      const next = await q.enqueue({ workflowId: "a", workflowName: "wf" });
      expect(next.created).toBe(true);
      expect(next.id).not.toBe(first.id);
    });

    it("release gives the start back under a new claim; the old token is fenced out", async () => {
      const q = await make();
      await q.enqueue({ workflowId: "a", workflowName: "wf" });
      const [first] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        workerId: "w1",
        limit: 1,
      });
      const ref = { id: first!.id, claimToken: first!.claimToken! };
      expect(await q.release({ id: ref.id, claimToken: "stale" })).toBe(false);
      expect(await q.release(ref)).toBe(true);
      expect(await q.release(ref)).toBe(false);
      expect(await q.heartbeat(ref)).toBe(false);
      expect(await q.complete(ref)).toBe(false);

      const [second] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        workerId: "w2",
        limit: 1,
      });
      expect(second?.id).toBe(first!.id);
      expect(second?.claimedBy).toBe("w2");
      expect(second?.claimToken).not.toBe(first!.claimToken);
    });

    clockIt("release with a delay hides the start until it is due", async () => {
      const { q, clock } = await makeWithClock();
      await q.enqueue({ workflowId: "a", workflowName: "wf" });
      clock.advance(1);
      await q.enqueue({ workflowId: "b", workflowName: "wf" });
      const [first] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 1,
      });
      expect(first?.workflowId).toBe("a");
      expect(
        await q.release({
          id: first!.id,
          claimToken: first!.claimToken!,
          delayMs: 500,
        }),
      ).toBe(true);
      const listed = (await q.list()).find((r) => r.id === first!.id);
      expect(listed?.claimToken).toBeUndefined();
      expect(listed?.availableAt).toBe(clock.currentTimeMs() + 500);

      // Only "b" is claimable during the delay.
      const during = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 10,
      });
      expect(during.map((r) => r.workflowId)).toEqual(["b"]);

      clock.advance(500);
      const after = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 10,
      });
      expect(after.map((r) => r.workflowId)).toEqual(["a"]);
      expect(after[0]?.availableAt).toBeUndefined();
    });

    it("claims oldest first", async () => {
      const { q, clock } = await makeWithClock();
      for (const id of ["a", "b", "c"]) {
        await q.enqueue({ workflowId: id, workflowName: "wf" });
        clock.advance(1);
      }
      const claimed = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 2,
      });
      expect(claimed.map((r) => r.workflowId)).toEqual(["a", "b"]);
    });

    it("claims round-robin across a workflow's namespaces: a deep backlog cannot starve another", async () => {
      const { q, clock } = await makeWithClock();
      for (let i = 0; i < 5; i++) {
        await q.enqueue({
          workflowId: `a-${i}`,
          workflowName: "wf",
          namespace: "tenant-a",
        });
        clock.advance(1);
      }
      await q.enqueue({
        workflowId: "b-0",
        workflowName: "wf",
        namespace: "tenant-b",
      });
      clock.advance(1);
      await q.enqueue({
        workflowId: "b-1",
        workflowName: "wf",
        namespace: "tenant-b",
      });
      clock.advance(1);
      await q.enqueue({ workflowId: "none-0", workflowName: "wf" });
      const spec = [{ name: "wf", versions: ANY_VERSION }];
      // Pass 1: each lane's first start, oldest first; pass 2: each lane's second.
      const first = await q.claim({ workflowSpecs: spec, limit: 3 });
      expect(first.map((r) => r.workflowId)).toEqual(["a-0", "b-0", "none-0"]);
      expect(first.map((r) => r.namespace)).toEqual(["tenant-a", "tenant-b", undefined]);
      const second = await q.claim({ workflowSpecs: spec, limit: 3 });
      expect(second.map((r) => r.workflowId)).toEqual(["a-1", "b-1", "a-2"]);
    });

    it("scopes claims, claim mutations and listings to explicit namespaces", async () => {
      const q = await make();
      await q.enqueue({
        workflowId: "a",
        workflowName: "wf",
        namespace: "tenant-a",
      });
      await q.enqueue({
        workflowId: "b",
        workflowName: "wf",
        namespace: "tenant-b",
      });
      await q.enqueue({ workflowId: "none", workflowName: "wf" });
      const spec = [{ name: "wf", versions: ANY_VERSION }];

      const [a] = await q.claim({
        workflowSpecs: spec,
        namespaces: ["tenant-a"],
        limit: 10,
      });
      expect(a?.workflowId).toBe("a");
      expect(await q.claim({ workflowSpecs: spec, namespaces: [], limit: 10 })).toEqual([]);
      expect((await q.list({ namespaces: ["tenant-a"] })).map((r) => r.workflowId)).toEqual(["a"]);
      expect((await q.list({ namespaces: ["tenant-b"] })).map((r) => r.workflowId)).toEqual(["b"]);

      const ref = { id: a!.id, claimToken: a!.claimToken! };
      expect(await q.heartbeat({ ...ref, namespaces: ["tenant-b"] })).toBe(false);
      expect(await q.complete({ ...ref, namespaces: ["tenant-b"] })).toBe(false);
      expect(await q.release({ ...ref, namespaces: ["tenant-b"] })).toBe(false);
      expect(await q.heartbeat({ ...ref, namespaces: ["tenant-a"] })).toBe(true);
      expect(await q.release({ ...ref, namespaces: ["tenant-a"] })).toBe(true);

      expect(
        (await q.claim({ workflowSpecs: spec, namespaces: ["*"], limit: 10 }))
          .map((r) => r.workflowId)
          .sort(),
      ).toEqual(["a", "b", "none"]);
    });

    it("fences claim mutations to the worker that owns the claim", async () => {
      const q = await make();
      await q.enqueue({
        workflowId: "a",
        workflowName: "wf",
        namespace: "tenant-a",
      });
      const [claimed] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        workerId: "worker-a",
        namespaces: ["tenant-a"],
        limit: 1,
      });
      const ref = {
        id: claimed!.id,
        claimToken: claimed!.claimToken!,
        namespaces: ["tenant-a"],
      };

      expect(await q.heartbeat({ ...ref, claimedBy: "worker-b" })).toBe(false);
      expect(await q.complete({ ...ref, claimedBy: "worker-b" })).toBe(false);
      expect(await q.release({ ...ref, claimedBy: "worker-b" })).toBe(false);
      expect(await q.heartbeat({ ...ref, claimedBy: "worker-a" })).toBe(true);
      expect(await q.complete({ ...ref, claimedBy: "worker-a" })).toBe(true);
    });

    it("lanes are per workflow: another workflow's namespace does not share a lane", async () => {
      const { q, clock } = await makeWithClock();
      await q.enqueue({ workflowId: "x-0", workflowName: "x", namespace: "t" });
      clock.advance(1);
      await q.enqueue({ workflowId: "x-1", workflowName: "x", namespace: "t" });
      clock.advance(1);
      await q.enqueue({ workflowId: "y-0", workflowName: "y", namespace: "t" });
      const claimed = await q.claim({
        workflowSpecs: [
          { name: "x", versions: ANY_VERSION },
          { name: "y", versions: ANY_VERSION },
        ],
        limit: 2,
      });
      expect(claimed.map((r) => r.workflowId)).toEqual(["x-0", "y-0"]);
    });

    it("claims continuations (runs already in flight) before newer triggers", async () => {
      const { q, clock } = await makeWithClock();
      for (let i = 0; i < 3; i++) {
        await q.enqueue({
          workflowId: `new-${i}`,
          workflowName: "wf",
          namespace: "t",
        });
        clock.advance(1);
      }
      await q.enqueue({
        workflowId: "woken",
        workflowName: "wf",
        continuation: true,
      });
      const [first] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 1,
      });
      expect(first?.workflowId).toBe("woken");
      expect(first?.continuation).toBe(true);
    });

    it("an enqueue during a claim makes the start a continuation once the claim completes", async () => {
      const { q, clock } = await makeWithClock();
      await q.enqueue({
        workflowId: "driven",
        workflowName: "wf",
        namespace: "t",
      });
      const spec = [{ name: "wf", versions: ANY_VERSION }];
      const [held] = await q.claim({ workflowSpecs: spec, limit: 1 });
      clock.advance(1);
      await q.enqueue({
        workflowId: "fresh",
        workflowName: "wf",
        namespace: "u",
      });
      clock.advance(1);
      // A wake-up lands while the worker still drives the run.
      await q.enqueue({ workflowId: "driven", workflowName: "wf" });
      expect(await q.complete({ id: held!.id, claimToken: held!.claimToken! })).toBe(true);
      const [next] = await q.claim({ workflowSpecs: spec, limit: 1 });
      expect(next?.workflowId).toBe("driven");
      expect(next?.continuation).toBe(true);
      // Its namespace is kept: the wake-up's enqueue named none.
      expect(next?.namespace).toBe("t");
    });

    it("a version-filtered claim skips starts it cannot run without starving them", async () => {
      const q = await make();
      for (let i = 0; i < 5; i++) {
        await q.enqueue({
          workflowId: `v1-${i}`,
          workflowName: "wf",
          version: "1",
        });
      }
      await q.enqueue({ workflowId: "v2", workflowName: "wf", version: "2" });
      const v2 = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ["2"] }],
        limit: 1,
      });
      expect(v2.map((r) => r.workflowId)).toEqual(["v2"]);
      const v1 = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ["1"] }],
        limit: 10,
      });
      expect(v1.length).toBe(5);
    });

    it("an enqueue while claimed survives the claim's complete (resume, wake-up)", async () => {
      const q = await make();
      await q.enqueue({ workflowId: "r", workflowName: "wf" });
      const [rec] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 1,
      });
      // The worker finishes its drive; meanwhile a resume enqueues the run.
      await q.enqueue({ workflowId: "r", workflowName: "wf" });
      expect((await q.list())[0]?.requeued).toBe(true);
      expect(await q.complete({ id: rec!.id, claimToken: rec!.claimToken! })).toBe(true);
      const listed = await q.list();
      expect(listed).toHaveLength(1);
      expect(listed[0]?.claimToken).toBeUndefined();
      expect(listed[0]?.requeued).toBeFalsy();
      // A stale claimant can't complete the requeued start.
      expect(await q.complete({ id: rec!.id, claimToken: rec!.claimToken! })).toBe(false);
    });

    it("an enqueue makes a delayed pending start claimable at once, unless it keeps the delay", async () => {
      const q = await make();
      const specs = [{ name: "wf", versions: ANY_VERSION }];
      await q.enqueue({ workflowId: "d", workflowName: "wf" });
      const [rec] = await q.claim({ workflowSpecs: specs, limit: 1 });
      await q.release({
        id: rec!.id,
        claimToken: rec!.claimToken!,
        delayMs: 3_600_000,
      });
      expect(await q.claim({ workflowSpecs: specs, limit: 1 })).toHaveLength(0);

      // A scheduled wake-up keeps the worker's delay: not claimable.
      expect(
        (
          await q.enqueue({
            workflowId: "d",
            workflowName: "wf",
            keepAvailableAt: true,
          })
        ).claimable,
      ).toBe(false);
      expect(await q.claim({ workflowSpecs: specs, limit: 1 })).toHaveLength(0);

      // A resume, rerun or signal makes it claimable now.
      expect(await q.enqueue({ workflowId: "d", workflowName: "wf" })).toEqual({
        id: rec!.id,
        created: false,
        claimable: true,
      });
      const [now] = await q.claim({ workflowSpecs: specs, limit: 1 });
      expect(now?.id).toBe(rec!.id);
    });

    it("a delayed release of a start enqueued again during its claim is claimable at once", async () => {
      const q = await make();
      const specs = [{ name: "wf", versions: ANY_VERSION }];
      await q.enqueue({ workflowId: "h", workflowName: "wf" });
      const [rec] = await q.claim({ workflowSpecs: specs, limit: 1 });
      // A resume enqueues the run while the worker still holds it; the worker
      // then releases with a delay chosen from the state it read before.
      await q.enqueue({ workflowId: "h", workflowName: "wf" });
      expect(
        await q.release({
          id: rec!.id,
          claimToken: rec!.claimToken!,
          delayMs: 3_600_000,
        }),
      ).toBe(true);

      const [again] = await q.claim({ workflowSpecs: specs, limit: 1 });
      expect(again?.id).toBe(rec!.id);
      expect(again?.requeued).toBeFalsy();
    });

    it("a claim retried with the same claimId gets the same starts back", async () => {
      const q = await make();
      for (const id of ["a", "b", "c"]) {
        await q.enqueue({ workflowId: id, workflowName: "wf" });
      }
      const params = {
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        workerId: "w1",
        limit: 2,
        claimId: "claim-1",
      };
      const first = await q.claim(params);
      const retried = await q.claim(params);
      expect(retried.map((r) => [r.id, r.claimToken]).sort()).toEqual(
        first.map((r) => [r.id, r.claimToken]).sort(),
      );
      const other = await q.claim({ ...params, claimId: "claim-2" });
      const rest = ["a", "b", "c"].filter((id) => !first.some((r) => r.workflowId === id));
      expect(other.map((r) => r.workflowId)).toEqual(rest);
      await expect(q.claim({ ...params, claimId: "bad id%" })).rejects.toThrow(/claimId/);
    });

    it("an `_` in a claimId matches only itself, not as a wildcard", async () => {
      const q = await make();
      for (const id of ["a", "b"]) {
        await q.enqueue({ workflowId: id, workflowName: "wf" });
      }
      const params = {
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        workerId: "w1",
        limit: 1,
      };
      const [first] = await q.claim({ ...params, claimId: "claimXa" });
      // `claim_a` would match `claimXa:…` were `_` a wildcard.
      const [second] = await q.claim({ ...params, claimId: "claim_a" });
      expect(second?.workflowId).toBeDefined();
      expect(second?.workflowId).not.toBe(first?.workflowId);
    });

    it("list returns both pending and inflight records", async () => {
      const q = await make();
      await q.enqueue({ workflowId: "a", workflowName: "wf" });
      await q.enqueue({ workflowId: "b", workflowName: "wf" });
      await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 1,
      });
      const all = await q.list();
      expect(all.length).toBe(2);
    });

    it("list returns at most `limit` records, oldest first", async () => {
      const { q, clock } = await makeWithClock();
      for (const id of ["a", "b", "c"]) {
        await q.enqueue({ workflowId: id, workflowName: "wf" });
        clock.advance(1);
      }
      expect((await q.list({ limit: 2 })).map((r) => r.workflowId)).toEqual(["a", "b"]);
      expect(await q.list({ limit: 0 })).toEqual([]);
      expect((await q.list()).map((r) => r.workflowId)).toEqual(["a", "b", "c"]);
    });

    it("a record carries no run input", async () => {
      const q = await make();
      await q.enqueue({ workflowId: "a", workflowName: "wf" });
      const [rec] = await q.claim({
        workflowSpecs: [{ name: "wf", versions: ANY_VERSION }],
        limit: 1,
      });
      expect(rec).toBeDefined();
      expect("input" in rec!).toBe(false);
    });

    describe("poison starts", () => {
      const SPECS = [{ name: "wf", versions: ANY_VERSION }];

      async function claimOne(q: WorkflowStartQueue, workerId = "w") {
        const [rec] = await q.claim({
          workflowSpecs: SPECS,
          workerId,
          limit: 1,
        });
        return rec;
      }

      /** Claim `a` and fail the claim as a dead worker's until it is parked. */
      async function park(q: WorkflowStartQueue): Promise<void> {
        await q.enqueue({ workflowId: "a", workflowName: "wf" });
        for (let i = 0; i < q.maxClaims; i++) {
          expect(await claimOne(q)).toBeDefined();
          await q.releaseClaimsOf({ workerId: "w", reason: `boom ${i + 1}` });
        }
      }

      it("every claim counts; a release without an error refunds it", async () => {
        const q = await make();
        await q.enqueue({ workflowId: "a", workflowName: "wf" });
        const first = await claimOne(q);
        expect(first?.claimCount).toBe(1);
        expect(await q.release({ id: first!.id, claimToken: first!.claimToken! })).toBe(true);
        const listed = (await q.list()).find((r) => r.id === first!.id);
        expect(listed?.claimCount).toBeUndefined();
        expect((await claimOne(q))?.claimCount).toBe(1);
      });

      it("a release with an error keeps the count, records the error and backs off", async () => {
        const q = await make();
        await q.enqueue({ workflowId: "a", workflowName: "wf" });
        const first = await claimOne(q);
        expect(
          await q.release({
            id: first!.id,
            claimToken: first!.claimToken!,
            error: "bad input",
          }),
        ).toBe(true);
        const listed = (await q.list()).find((r) => r.id === first!.id);
        expect(listed?.claimCount).toBe(1);
        expect(listed?.lastError).toBe("bad input");
        expect(listed?.parked).toBeUndefined();
        expect(listed?.availableAt).toBeDefined();
        expect(await claimOne(q)).toBeUndefined();
      });

      it("an error longer than the bound is cut", async () => {
        const q = await make();
        await q.enqueue({ workflowId: "a", workflowName: "wf" });
        const first = await claimOne(q);
        const error = "x".repeat(MAX_START_ERROR_CHARS * 2);
        await q.release({
          id: first!.id,
          claimToken: first!.claimToken!,
          error,
        });
        const listed = (await q.list()).find((r) => r.id === first!.id);
        expect(listed?.lastError).toHaveLength(MAX_START_ERROR_CHARS);
      });

      clockIt(
        "the backoff doubles with each failed claim, from the release's delay up",
        async () => {
          const { q, clock } = await makeWithClock();
          await q.enqueue({ workflowId: "a", workflowName: "wf" });
          const failOnce = async (delayMs?: number) => {
            const rec = await claimOne(q);
            expect(rec).toBeDefined();
            await q.release({
              id: rec!.id,
              claimToken: rec!.claimToken!,
              error: "boom",
              ...(delayMs !== undefined && { delayMs }),
            });
            const listed = (await q.list()).find((r) => r.id === rec!.id);
            return listed!.availableAt! - clock.currentTimeMs();
          };
          expect(await failOnce()).toBe(startBackoffMs(1));
          clock.advance(startBackoffMs(1));
          expect(await failOnce()).toBe(startBackoffMs(2));
          clock.advance(startBackoffMs(2));
          // A release's own delay is a floor under the curve.
          expect(await failOnce(60_000)).toBe(60_000);
          expect(startBackoffMs(3)).toBeLessThan(60_000);
        },
      );

      it("a dead worker's claim counts but frees the start at once", async () => {
        const q = await make();
        await q.enqueue({ workflowId: "a", workflowName: "wf" });
        await claimOne(q, "dead");
        const [freed] = await q.releaseClaimsOf({ workerId: "dead" });
        expect(freed?.claimCount).toBe(1);
        expect(freed?.lastError).toBe(DEAD_WORKER_START_ERROR);
        expect(freed?.availableAt).toBeUndefined();
        expect((await claimOne(q))?.claimCount).toBe(2);
      });

      it("a start claimed maxClaims times is parked: never claimed again, listed as parked", async () => {
        const q = await make();
        await park(q);
        expect(await claimOne(q)).toBeUndefined();
        const parked = await q.listParked();
        expect(parked).toHaveLength(1);
        expect(parked[0]?.workflowId).toBe("a");
        expect(parked[0]?.parked).toBe(true);
        expect(parked[0]?.claimCount).toBe(q.maxClaims);
        expect(parked[0]?.lastError).toBe(`boom ${q.maxClaims}`);
        expect(parked[0]?.claimToken).toBeUndefined();
        expect(await q.metrics()).toMatchObject([{ workflowName: "wf", pending: 0, parked: 1 }]);
      });

      it("enqueueing a parked start again makes it a fresh, claimable start", async () => {
        const q = await make();
        await park(q);
        const again = await q.enqueue({ workflowId: "a", workflowName: "wf" });
        expect(again.created).toBe(false);
        expect(again.claimable).toBe(true);
        expect(await q.listParked()).toEqual([]);
        const rec = await claimOne(q);
        expect(rec?.claimCount).toBe(1);
        expect(rec?.lastError).toBeUndefined();
        expect(rec?.parked).toBeUndefined();
      });

      it("an enqueue that keeps the delay leaves a parked start parked", async () => {
        const q = await make();
        await park(q);
        const again = await q.enqueue({
          workflowId: "a",
          workflowName: "wf",
          keepAvailableAt: true,
        });
        expect(again).toMatchObject({ created: false, claimable: false });
        expect(await claimOne(q)).toBeUndefined();
        expect(await q.listParked()).toHaveLength(1);
      });

      it("discardParked removes a parked start, and only a parked one", async () => {
        const q = await make();
        await park(q);
        await q.enqueue({ workflowId: "b", workflowName: "wf" });
        const [parked] = await q.listParked();
        const pending = (await q.list()).find((r) => r.workflowId === "b");
        expect(await q.discardParked({ id: pending!.id })).toBe(false);
        expect(await q.discardParked({ id: parked!.id })).toBe(true);
        expect(await q.discardParked({ id: parked!.id })).toBe(false);
        expect((await q.list()).map((r) => r.workflowId)).toEqual(["b"]);
        // The run can be queued anew once its parked start is gone.
        expect((await q.enqueue({ workflowId: "a", workflowName: "wf" })).created).toBe(true);
      });

      it("completing a start enqueued again during its claim resets its count", async () => {
        const q = await make();
        await q.enqueue({ workflowId: "a", workflowName: "wf" });
        await claimOne(q, "dead");
        await q.releaseClaimsOf({ workerId: "dead" });
        const rec = await claimOne(q);
        expect(rec?.claimCount).toBe(2);
        await q.enqueue({ workflowId: "a", workflowName: "wf" });
        expect(await q.complete({ id: rec!.id, claimToken: rec!.claimToken! })).toBe(true);
        const listed = (await q.list()).find((r) => r.id === rec!.id);
        expect(listed?.claimCount).toBeUndefined();
        expect(listed?.lastError).toBeUndefined();
      });
    });
  });
}
