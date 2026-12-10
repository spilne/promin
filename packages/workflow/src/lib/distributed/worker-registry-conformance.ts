// ---------------------------------------------------------------------------
// Shared conformance suite for WorkerRegistry implementations.
//
// Any backend (in-memory, Postgres, Redis, ...) must pass this suite so the
// semantics that workers and Zorya rely on — idempotent register, silent
// no-op on unknown workers, atomic transition-to-dead — stay consistent
// across backends. In-memory + Postgres tests point at this function; new
// backends land with a four-line test file that imports and invokes it.
// ---------------------------------------------------------------------------

import { describe, it, expect } from "bun:test";
import type { WorkerRegistry } from "./worker-registry.ts";
import { FakeWallClock } from "../shared/wall-clock.ts";

/**
 * Invoke this inside a describe block (or at the top level) to run the
 * full WorkerRegistry conformance suite against a factory.
 *
 * Each test calls `factory()` to get a fresh registry — the factory is
 * responsible for isolation (Postgres tests typically wrap it in
 * `postgresDescribe` which gives a clean schema per test).
 */
export function workerRegistryConformance(params: {
  /**
   * Fresh registry per test, on the test's `clock`. Called inside `it`, so
   * async setup is fine. Pass `clock` to the registry so the suite moves
   * time with `clock.advance()` instead of waiting.
   */
  factory: (params: { clock: FakeWallClock }) => Promise<WorkerRegistry>;
  /**
   * The registry stamps and compares times on its own clock (Postgres uses
   * the server's `NOW()`) and ignores `clock`. The suite then waits real
   * time where it would advance the clock. Default: false.
   */
  serverClock?: boolean;
  /**
   * With `serverClock`: how long to wait for a heartbeat timestamp to move
   * past the registration's. Default: 50ms.
   */
  heartbeatToleranceMs?: number;
}): void {
  const tolerance = params.heartbeatToleranceMs ?? 50;

  /** A fresh registry and a way to let `ms` pass for it. */
  const fresh = async (): Promise<{
    registry: WorkerRegistry;
    elapse: (ms: number) => Promise<void>;
  }> => {
    const clock = FakeWallClock.create("2026-01-01T00:00:00Z");
    const registry = await params.factory({ clock });
    const elapse = params.serverClock
      ? (ms: number) => new Promise<void>((r) => setTimeout(r, ms))
      : async (ms: number) => clock.advance(ms);
    return { registry, elapse };
  };

  describe("register + list", () => {
    it("new worker lands with its capabilities, concurrency, metadata", async () => {
      const { registry } = await fresh();
      await registry.register({
        workerId: "w-1",
        capabilities: ["default"],
        concurrency: 5,
        metadata: { hostname: "node-1" },
      });
      const workers = await registry.list();
      expect(workers).toHaveLength(1);
      expect(workers[0]!.workerId).toBe("w-1");
      expect(workers[0]!.status).toBe("active");
      expect(workers[0]!.capabilities).toEqual(["default"]);
      expect(workers[0]!.concurrency).toBe(5);
      expect(workers[0]!.metadata).toEqual({ hostname: "node-1" });
    });

    it("re-registering the same workerId replaces the prior row", async () => {
      const { registry } = await fresh();
      await registry.register({
        workerId: "w-1",
        capabilities: ["old"],
        concurrency: 1,
      });
      await registry.register({
        workerId: "w-1",
        capabilities: ["new", "caps"],
        concurrency: 4,
      });
      const workers = await registry.list();
      expect(workers).toHaveLength(1);
      expect(workers[0]!.capabilities).toEqual(["new", "caps"]);
      expect(workers[0]!.concurrency).toBe(4);
    });
  });

  describe("register incarnations", () => {
    it("a late register of the retired incarnation leaves the worker retired", async () => {
      const { registry } = await fresh();
      const base = { workerId: "w-1", capabilities: [], concurrency: 1 };
      await registry.register({ ...base, incarnation: "run-1" });
      await registry.deregister("w-1");
      // A retry of the register that was in flight when the worker stopped.
      await registry.register({ ...base, incarnation: "run-1" });
      const [row] = await registry.list();
      expect(row?.status).toBe("retired");
      expect(row?.retiredAt).toBeInstanceOf(Date);
      expect(await registry.heartbeat("w-1")).toBe(false);
    });

    it("a new incarnation (a restart under the same id) registers anew", async () => {
      const { registry } = await fresh();
      const base = { workerId: "w-1", capabilities: [], concurrency: 1 };
      await registry.register({ ...base, incarnation: "run-1" });
      await registry.deregister("w-1");
      await registry.register({ ...base, incarnation: "run-2" });
      const [row] = await registry.list();
      expect(row?.status).toBe("active");
      expect(row?.incarnation).toBe("run-2");
      expect(row?.retiredAt).toBeUndefined();
    });

    it("the same incarnation revives a worker declared dead (not retired)", async () => {
      const { registry, elapse } = await fresh();
      const base = { workerId: "w-1", capabilities: [], concurrency: 1 };
      await registry.register({ ...base, incarnation: "run-1" });
      await elapse(120);
      await registry.detectDead(50);
      await registry.register({ ...base, incarnation: "run-1" });
      expect((await registry.list())[0]?.status).toBe("active");
    });

    it("a register without an incarnation always registers", async () => {
      const { registry } = await fresh();
      const base = { workerId: "w-1", capabilities: [], concurrency: 1 };
      await registry.register(base);
      await registry.deregister("w-1");
      await registry.register(base);
      expect((await registry.list())[0]?.status).toBe("active");
    });
  });

  describe("heartbeat", () => {
    it("advances the lastHeartbeat timestamp", async () => {
      const { registry, elapse } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      const before = (await registry.list())[0]!.lastHeartbeat;
      await elapse(tolerance + 10);
      expect(await registry.heartbeat("w-1")).toBe(true);
      const after = (await registry.list())[0]!.lastHeartbeat;
      expect(after.getTime()).toBeGreaterThan(before.getTime());
    });

    it("list reports each heartbeat's age by the registry's clock", async () => {
      const { registry, elapse } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await elapse(tolerance + 10);
      const [info] = await registry.list();
      expect(info?.heartbeatAgeMs).toBeGreaterThanOrEqual(tolerance);
      await registry.heartbeat("w-1");
      const [fresher] = await registry.list();
      expect(fresher?.heartbeatAgeMs).toBeLessThan(info!.heartbeatAgeMs!);
    });

    it("keeps a draining worker alive", async () => {
      const { registry } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await registry.drain("w-1");
      expect(await registry.heartbeat("w-1")).toBe(true);
    });

    it("answers false for an unknown worker, changing nothing", async () => {
      const { registry } = await fresh();
      expect(await registry.heartbeat("nobody")).toBe(false);
      expect(await registry.list()).toHaveLength(0);
    });

    it("answers false for a dead or retired worker, which stays so", async () => {
      const { registry, elapse } = await fresh();
      await registry.register({ workerId: "dead", capabilities: [], concurrency: 1 });
      await registry.register({ workerId: "gone", capabilities: [], concurrency: 1 });
      await elapse(tolerance + 10);
      await registry.detectDead(1);
      await registry.register({ workerId: "gone", capabilities: [], concurrency: 1 });
      await registry.deregister("gone");
      const before = await registry.list();
      expect(await registry.heartbeat("dead")).toBe(false);
      expect(await registry.heartbeat("gone")).toBe(false);
      const after = await registry.list();
      const byId = (rows: typeof after) => new Map(rows.map((w) => [w.workerId, w]));
      expect(byId(after).get("dead")?.status).toBe("dead");
      expect(byId(after).get("gone")?.status).toBe("retired");
      expect(byId(after).get("dead")?.lastHeartbeat.getTime()).toBe(
        byId(before).get("dead")?.lastHeartbeat.getTime(),
      );
    });
  });

  describe("drain", () => {
    it("transitions the worker to status=draining", async () => {
      const { registry } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await registry.drain("w-1");
      const draining = await registry.list({ status: "draining" });
      expect(draining).toHaveLength(1);
      expect(draining[0]!.workerId).toBe("w-1");
    });

    it("silently no-ops on unknown worker", async () => {
      const { registry } = await fresh();
      await registry.drain("nobody");
      expect(await registry.list()).toHaveLength(0);
    });
  });

  describe("deregister", () => {
    it("retires the worker — keeps the row, sets status=retired + retiredAt", async () => {
      const { registry } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await registry.deregister("w-1");

      const all = await registry.list();
      expect(all).toHaveLength(1);
      expect(all[0]!.status).toBe("retired");
      expect(all[0]!.retiredAt).toBeInstanceOf(Date);
      // Filterable as retired; no longer counted active.
      expect(await registry.list({ status: "retired" })).toHaveLength(1);
      expect(await registry.list({ status: "active" })).toHaveLength(0);
    });

    it("silently no-ops on unknown worker", async () => {
      const { registry } = await fresh();
      await registry.deregister("nobody");
      expect(await registry.list()).toHaveLength(0);
    });
  });

  describe("list", () => {
    it("filters by status", async () => {
      const { registry } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await registry.register({ workerId: "w-2", capabilities: ["gpu"], concurrency: 2 });
      await registry.drain("w-2");

      const active = await registry.list({ status: "active" });
      expect(active.map((w) => w.workerId).sort()).toEqual(["w-1"]);

      const draining = await registry.list({ status: "draining" });
      expect(draining.map((w) => w.workerId).sort()).toEqual(["w-2"]);
    });

    it("pages in workerId order with limit and afterWorkerId", async () => {
      const { registry } = await fresh();
      for (const id of ["w-c", "w-a", "w-d", "w-b"]) {
        await registry.register({ workerId: id, capabilities: [], concurrency: 1 });
      }
      await registry.drain("w-c");
      const first = await registry.list({ limit: 2 });
      expect(first.map((w) => w.workerId)).toEqual(["w-a", "w-b"]);
      const second = await registry.list({ limit: 2, afterWorkerId: "w-b" });
      expect(second.map((w) => w.workerId)).toEqual(["w-c", "w-d"]);
      const activeAfter = await registry.list({ status: "active", afterWorkerId: "w-a" });
      expect(activeAfter.map((w) => w.workerId)).toEqual(["w-b", "w-d"]);
    });

    it("returns all workers regardless of status when no filter", async () => {
      const { registry } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await registry.register({ workerId: "w-2", capabilities: [], concurrency: 1 });
      await registry.drain("w-2");
      const all = await registry.list();
      expect(all).toHaveLength(2);
    });
  });

  describe("detectDead", () => {
    it("marks stale workers as dead and returns them", async () => {
      const { registry, elapse } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await elapse(120);

      const dead = await registry.detectDead(50);
      expect(dead).toHaveLength(1);
      expect(dead[0]!.workerId).toBe("w-1");
      expect(dead[0]!.status).toBe("dead");

      const deadList = await registry.list({ status: "dead" });
      expect(deadList).toHaveLength(1);
    });

    it("leaves fresh workers alone", async () => {
      const { registry } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      const dead = await registry.detectDead(60_000);
      expect(dead).toHaveLength(0);
      const active = await registry.list({ status: "active" });
      expect(active).toHaveLength(1);
    });

    it("is idempotent — running twice does not re-mark already-dead workers", async () => {
      const { registry, elapse } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await elapse(120);

      const first = await registry.detectDead(50);
      expect(first).toHaveLength(1);

      const second = await registry.detectDead(50);
      expect(second).toHaveLength(0);
    });

    it("also catches draining workers that stopped heartbeating", async () => {
      const { registry, elapse } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await registry.drain("w-1");
      await elapse(120);

      const dead = await registry.detectDead(50);
      expect(dead).toHaveLength(1);
      expect(dead[0]!.workerId).toBe("w-1");
      expect(dead[0]!.status).toBe("dead");
    });

    it("never relabels a retired worker as dead", async () => {
      const { registry, elapse } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await registry.deregister("w-1"); // graceful retire
      await elapse(120);

      // A retired worker's heartbeat is stale, but it stopped on purpose.
      const dead = await registry.detectDead(50);
      expect(dead).toHaveLength(0);
      expect(await registry.list({ status: "retired" })).toHaveLength(1);
      expect(await registry.list({ status: "dead" })).toHaveLength(0);
    });
  });

  describe("gc", () => {
    it("reaps a retired worker once retiredAt is older than retainMs", async () => {
      const { registry, elapse } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await registry.deregister("w-1");
      await elapse(120);

      const reaped = await registry.gc({ retainMs: 50 });
      expect(reaped).toBe(1);
      expect(await registry.list()).toHaveLength(0);
    });

    it("keeps a retired worker still inside the retention window", async () => {
      const { registry } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await registry.deregister("w-1");

      const reaped = await registry.gc({ retainMs: 60_000 });
      expect(reaped).toBe(0);
      expect(await registry.list({ status: "retired" })).toHaveLength(1);
    });

    it("reaps a dead worker whose heartbeat is older than retainMs", async () => {
      const { registry, elapse } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await elapse(120);
      await registry.detectDead(50); // → dead

      const reaped = await registry.gc({ retainMs: 50 });
      expect(reaped).toBe(1);
      expect(await registry.list()).toHaveLength(0);
    });

    it("keeps a recently retired worker even when its heartbeat is old", async () => {
      const { registry, elapse } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
      await elapse(120);
      await registry.deregister("w-1");

      const reaped = await registry.gc({ retainMs: 50 });
      expect(reaped).toBe(0);
      expect(await registry.list({ status: "retired" })).toHaveLength(1);
    });

    it("keeps a worker with a fresh heartbeat", async () => {
      const { registry } = await fresh();
      await registry.register({ workerId: "w-1", capabilities: [], concurrency: 1 });

      const reaped = await registry.gc({ retainMs: 60_000 });
      expect(reaped).toBe(0);
      expect(await registry.list()).toHaveLength(1);
    });
  });
}
