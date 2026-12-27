import { describe, expect, it } from "bun:test";
import type { AgentJobStore, NewAgentJob } from "./types.ts";

export interface AgentJobStoreHarness {
  readonly store: AgentJobStore;
  /** Let this much time pass on the store's clock. */
  readonly advance: (ms: number) => Promise<void>;
}

/** What every `AgentJobStore` must do. `factory` returns an empty store. */
export function agentJobStoreTestSuite(
  factory: () => AgentJobStoreHarness | Promise<AgentJobStoreHarness>,
) {
  const thread = { namespaceId: "n", threadId: "t" };
  const other = { namespaceId: "n", threadId: "t2" };
  const make = (id: string, extra: Partial<NewAgentJob> = {}): NewAgentJob => ({
    id,
    thread,
    kind: "render",
    title: `Render ${id}`,
    input: { path: `${id}.mp4`, n: 1 },
    ...extra,
  });
  const claim = { namespaceId: "n", kinds: ["render"], leaseMs: 60_000 };
  const end = { status: "done", result: "ok", costUsd: 0 } as const;

  describe("AgentJobStore conformance", () => {
    it("adds a job once and hands out the oldest first", async () => {
      const { store } = await factory();
      expect(await store.create({ job: make("a", { startedBy: "U1" }) })).toBe("created");
      expect(await store.create({ job: make("a", { title: "again" }) })).toBe("exists");
      await store.create({ job: make("b") });
      await store.create({ job: make("c", { kind: "other", thread: other }) });
      const first = await store.claim(claim);
      expect(first).toEqual({
        ...make("a"),
        status: "running",
        epoch: 1,
        attempts: 1,
        state: null,
        result: null,
        costUsd: 0,
        cancelRequested: false,
        startedBy: "U1",
      });
      expect(await store.claim(claim)).toMatchObject({ id: "b", startedBy: null });
      expect(await store.claim(claim)).toBeNull();
      expect((await store.list({ thread })).map((job) => job.id)).toEqual(["b", "a"]);
      expect(await store.list({ thread, limit: 1 })).toHaveLength(1);
      expect((await store.get({ id: "c" }))?.status).toBe("queued");
      expect(await store.get({ id: "none" })).toBeNull();
    });

    it("gives the job of a lost worker to another, and refuses the first one's writes", async () => {
      const { store, advance } = await factory();
      await store.create({ job: make("a") });
      const lease = { namespaceId: "n", kinds: ["render"], leaseMs: 1_000 };
      await store.claim(lease);
      expect(await store.saveState({ id: "a", epoch: 1, state: { provider: "p1" } })).toBe(true);
      expect(await store.renew({ id: "a", epoch: 1, leaseMs: 1_000 })).toEqual({
        cancelRequested: false,
      });
      expect(await store.claim(lease)).toBeNull();
      await advance(1_100);
      expect(await store.claim(lease)).toMatchObject({ epoch: 2, state: { provider: "p1" } });
      const late = { id: "a", epoch: 1 };
      expect(await store.renew({ ...late, leaseMs: 1_000 })).toBeNull();
      expect(await store.saveState({ ...late, state: "late" })).toBe(false);
      expect(await store.release({ ...late, delayMs: 0 })).toBe(false);
      expect(await store.finish({ ...late, ...end })).toBe(false);
      expect(await store.finish({ ...late, epoch: 2, ...end })).toBe(true);
      expect(await store.finish({ ...late, epoch: 2, ...end, result: "twice" })).toBe(false);
      expect(await store.get({ id: "a" })).toMatchObject({ status: "done", result: "ok" });
      await advance(1_100);
      expect(await store.claim(lease)).toBeNull();
    });

    it("waits before it hands out a job that was given back", async () => {
      const { store, advance } = await factory();
      await store.create({ job: make("a") });
      await store.claim(claim);
      expect(await store.release({ id: "a", epoch: 1, delayMs: 1_000 })).toBe(true);
      expect(await store.claim(claim)).toBeNull();
      await advance(1_100);
      expect(await store.claim(claim)).toMatchObject({ epoch: 2, attempts: 2 });
      await store.release({ id: "a", epoch: 2, delayMs: 0, uncounted: true });
      expect(await store.claim(claim)).toMatchObject({ epoch: 3, attempts: 2 });
    });

    it("reports the end of a job until it is marked", async () => {
      const { store, advance } = await factory();
      await store.create({ job: make("a") });
      await store.create({ job: make("b") });
      await store.claim(claim);
      expect(await store.unreported({ namespaceId: "n", limit: 10 })).toEqual([]);
      await store.finish({ id: "a", epoch: 1, ...end });
      expect(
        (await store.unreported({ namespaceId: "n", limit: 10 })).map((job) => job.id),
      ).toEqual(["a"]);
      expect(await store.unreported({ namespaceId: "n", limit: 10, endedForMs: 60_000 })).toEqual(
        [],
      );
      await advance(60_000);
      expect(
        await store.unreported({ namespaceId: "n", limit: 10, endedForMs: 60_000 }),
      ).toHaveLength(1);
      await store.markReported({ id: "a" });
      expect(await store.unreported({ namespaceId: "n", limit: 10 })).toEqual([]);
    });

    it("keeps the jobs of other agents apart", async () => {
      const { store } = await factory();
      const elsewhere = { namespaceId: "n2", threadId: "t" };
      await store.create({ job: make("a", { thread: elsewhere }) });
      expect(await store.claim(claim)).toBeNull();
      expect(await store.claim({ ...claim, namespaceId: "n2" })).toMatchObject({ id: "a" });
      await store.finish({ id: "a", epoch: 1, ...end });
      expect(await store.unreported({ namespaceId: "n", limit: 10 })).toEqual([]);
      expect(await store.unreported({ namespaceId: "n2", limit: 10 })).toHaveLength(1);
    });

    it("cancels without telling the thread", async () => {
      const { store } = await factory();
      await store.create({ job: make("a", { maxCostUsd: 3 }) });
      await store.create({ job: make("b", { maxCostUsd: 3 }) });
      await store.claim(claim);
      expect(await store.cancel({ id: "a" })).toBe(true);
      expect(await store.cancel({ id: "b" })).toBe(true);
      expect(await store.get({ id: "b" })).toMatchObject({ status: "cancelled", costUsd: 0 });
      expect(await store.renew({ id: "a", epoch: 1, leaseMs: 1 })).toEqual({
        cancelRequested: true,
      });
      const stopped = { ...end, status: "cancelled", costUsd: 1 } as const;
      expect(await store.finish({ id: "a", epoch: 1, ...stopped })).toBe(true);
      expect(await store.cancel({ id: "a" })).toBe(false);
      expect(await store.unreported({ namespaceId: "n", limit: 10 })).toEqual([]);
      expect(await store.cost({ thread })).toBe(1);
    });

    it("never lets the jobs of a thread go over its budget", async () => {
      const { store } = await factory();
      const jobs = Array.from({ length: 8 }, (_, i) => make(`j${i}`, { maxCostUsd: 3 }));
      const outcomes = await Promise.all(
        jobs.map((job) => store.create({ job, threadBudgetUsd: 10 })),
      );
      expect(outcomes.filter((outcome) => outcome === "created")).toHaveLength(3);
      expect(await store.cost({ thread })).toBe(9);
      const elsewhere = make("x", { thread: other, maxCostUsd: 10 });
      expect(await store.create({ job: elsewhere, threadBudgetUsd: 10 })).toBe("created");
      const taken = (await store.claim(claim))!;
      await store.finish({ id: taken.id, epoch: 1, ...end, costUsd: 0.5 });
      expect(await store.cost({ thread })).toBe(6.5);
      const next = make("y", { maxCostUsd: 3.5 });
      expect(await store.create({ job: next, threadBudgetUsd: 10 })).toBe("created");
      expect(await store.create({ job: next, threadBudgetUsd: 10 })).toBe("exists");
    });
  });
}
