import { describe, it, expect, beforeEach } from "bun:test";
import { FakeWallClock } from "../../shared/wall-clock.ts";
import { withLock } from "../with-lock.ts";
import { InMemoryWorkflowStorage } from "../in-memory-storage.ts";
import type { HeartbeatParams } from "../workflow-storage.ts";

describe("withLock", () => {
  let storage: InMemoryWorkflowStorage;

  beforeEach(() => {
    storage = new InMemoryWorkflowStorage();
  });

  it("acquires lock and executes fn", async () => {
    let executed = false;
    await withLock({
      storage,
      workflowId: "wf-1",
      fn: async () => {
        executed = true;
      },
    });
    expect(executed).toBe(true);
  });

  it("throws WorkflowLockError when lock is held", async () => {
    await storage.tryLock({ workflowId: "wf-1", lockDurationMs: 60_000 });
    try {
      await withLock({
        storage,
        workflowId: "wf-1",
        fn: async () => "unreachable",
      });
      expect.unreachable("should have thrown");
    } catch (error: any) {
      expect(error._tag).toBe("WorkflowLockError");
      expect(error.workflowId).toBe("wf-1");
    }
  });

  it("releases lock on success", async () => {
    await withLock({
      storage,
      workflowId: "wf-1",
      fn: async () => "ok",
    });
    // Lock should be released — can acquire again
    expect((await storage.tryLock({ workflowId: "wf-1", lockDurationMs: 60_000 })).acquired).toBe(
      true,
    );
  });

  it("releases lock when fn throws", async () => {
    try {
      await withLock({
        storage,
        workflowId: "wf-1",
        fn: async () => {
          throw new Error("boom");
        },
      });
    } catch {
      // expected
    }
    // Lock should be released
    expect((await storage.tryLock({ workflowId: "wf-1", lockDurationMs: 60_000 })).acquired).toBe(
      true,
    );
  });

  it("releases the fenced lock on external abort before a hung function settles", async () => {
    const controller = new AbortController();
    let finish!: () => void;
    let abandoned: unknown;
    const done = withLock({
      storage,
      workflowId: "wf-abandoned",
      fn: () =>
        new Promise<void>((resolve) => {
          finish = resolve;
        }),
      options: { signal: controller.signal, detachOnLockLoss: true },
    });
    const observed = done.catch((error: unknown) => {
      abandoned = error;
    });
    await Promise.resolve();
    await Promise.resolve();

    controller.abort(new Error("worker is draining"));
    await Promise.resolve();
    await Promise.resolve();

    expect(
      (await storage.tryLock({ workflowId: "wf-abandoned", lockDurationMs: 60_000 })).acquired,
    ).toBe(true);

    finish();
    await observed;
    expect(abandoned).toMatchObject({ _tag: "WorkflowLockLostError" });
  });

  it("hands user code that kept running past a lock loss to onDetach, and only that", async () => {
    const detached: Array<{ workflowId: string; work: Promise<unknown> }> = [];
    let finish!: () => void;
    const controller = new AbortController();
    const done = withLock({
      storage,
      workflowId: "wf-detached",
      fn: () =>
        new Promise<void>((resolve) => {
          finish = resolve;
        }),
      options: {
        signal: controller.signal,
        detachOnLockLoss: true,
        onDetach: (params) => detached.push(params),
      },
    });
    const observed = done.catch(() => undefined);
    await Promise.resolve();
    await Promise.resolve();
    controller.abort(new Error("worker is draining"));
    await observed;
    expect(detached.map((d) => d.workflowId)).toEqual(["wf-detached"]);

    let settled = false;
    void detached[0]!.work.then(() => (settled = true));
    finish();
    await detached[0]!.work;
    expect(settled).toBe(true);

    // A run that finished before it was abandoned detached nothing.
    const quiet: unknown[] = [];
    await withLock({
      storage,
      workflowId: "wf-finished",
      fn: async () => "ok",
      options: { detachOnLockLoss: true, onDetach: (params) => quiet.push(params) },
    });
    expect(quiet).toEqual([]);
  });

  it("heartbeat extends lock during execution", async () => {
    // FakeWallClock drives both the heartbeat interval and fn's own sleep, so
    // advancing time fires callbacks deterministically — no real 150ms wait,
    // no flake on slow CI boxes.
    const clock = FakeWallClock.create(0);
    const clockedStorage = new InMemoryWorkflowStorage({ clock });
    const heartbeatCalls: number[] = [];
    const original = clockedStorage.heartbeat.bind(clockedStorage);
    clockedStorage.heartbeat = async ({
      workflowId: wfId,
      lockDurationMs: durationMs,
      guard,
    }: HeartbeatParams) => {
      heartbeatCalls.push(clock.currentTimeMs());
      return original({ workflowId: wfId, lockDurationMs: durationMs, guard });
    };

    const done = withLock({
      storage: clockedStorage,
      workflowId: "wf-1",
      fn: () => new Promise<void>((resolve) => clock.setTimeout(() => resolve(), 150)),
      options: { heartbeatIntervalMs: 50, lockDurationMs: 200, clock },
    });

    // Hand control back so the async withLock body reaches the scheduled
    // setInterval / setTimeout before we advance the clock.
    await Promise.resolve();
    await Promise.resolve();
    clock.advance(150);
    await done;

    // Fired at 50, 100, and 150 — two minimum as heartbeat tops up before
    // fn's own sleep completes.
    expect(heartbeatCalls.length).toBeGreaterThanOrEqual(2);
  });

  it("heartbeat failure does not crash workflow", async () => {
    const clock = FakeWallClock.create(0);
    const clockedStorage = new InMemoryWorkflowStorage({ clock });
    clockedStorage.heartbeat = async () => {
      throw new Error("heartbeat storage error");
    };

    const done = withLock({
      storage: clockedStorage,
      workflowId: "wf-1",
      fn: () => new Promise<string>((resolve) => clock.setTimeout(() => resolve("done"), 100)),
      options: { heartbeatIntervalMs: 30, clock },
    });

    await Promise.resolve();
    await Promise.resolve();
    clock.advance(100);

    expect(await done).toBe("done");
  });

  it("aborts the run when a heartbeat never settles and the lease runs out", async () => {
    const clock = FakeWallClock.create(0);
    const clockedStorage = new InMemoryWorkflowStorage({ clock });
    clockedStorage.heartbeat = () => new Promise<void>(() => {});

    const lostReason = withLock({
      storage: clockedStorage,
      workflowId: "wf-1",
      fn: ({ signal }) =>
        new Promise<unknown>((resolve) =>
          signal.addEventListener("abort", () => resolve(signal.reason), { once: true }),
        ),
      options: { heartbeatIntervalMs: 50, lockDurationMs: 200, clock },
    });
    await Promise.resolve();
    await Promise.resolve();
    clock.advance(200);

    expect(await lostReason).toMatchObject({ _tag: "WorkflowLockLostError" });
  });

  it("returns lock loss at maxHoldMs even when the function ignores abort", async () => {
    const clock = FakeWallClock.create(0);
    const clockedStorage = new InMemoryWorkflowStorage({ clock });
    let finish!: () => void;
    let rejected: unknown;
    const done = withLock({
      storage: clockedStorage,
      workflowId: "wf-hung",
      fn: () =>
        new Promise<void>((resolve) => {
          finish = resolve;
        }),
      options: {
        heartbeatIntervalMs: 50,
        lockDurationMs: 200,
        maxHoldMs: 100,
        detachOnLockLoss: true,
        clock,
      },
    });
    const observed = done.catch((error: unknown) => {
      rejected = error;
    });
    await Promise.resolve();
    await Promise.resolve();

    clock.advance(100);
    await Promise.resolve();
    await Promise.resolve();
    const reacquiredAtMaxHold = (
      await clockedStorage.tryLock({ workflowId: "wf-hung", lockDurationMs: 200 })
    ).acquired;

    finish();
    await observed;

    expect(rejected).toMatchObject({ _tag: "WorkflowLockLostError" });
    expect(reacquiredAtMaxHold).toBe(true);
  });

  it("propagates fn return value", async () => {
    const result = await withLock({
      storage,
      workflowId: "wf-1",
      fn: async () => ({ answer: 42 }),
    });
    expect(result).toEqual({ answer: 42 });
  });

  it("propagates fn error without wrapping", async () => {
    const originalError = new Error("step failed");
    try {
      await withLock({
        storage,
        workflowId: "wf-1",
        fn: async () => {
          throw originalError;
        },
      });
      expect.unreachable("should have thrown");
    } catch (error) {
      expect(error).toBe(originalError);
    }
  });

  it("release from wrong instance is rejected", async () => {
    const instance1 = new InMemoryWorkflowStorage({ instanceId: "node-1" });
    const instance2 = new InMemoryWorkflowStorage({ instanceId: "node-2" });
    // Shared state: point instance2's locks at instance1's internal map
    (instance2 as any).locks = (instance1 as any).locks;

    await instance1.tryLock({ workflowId: "wf-1", lockDurationMs: 60_000 });
    // instance2 tries to release — should be rejected (different owner)
    await instance2.releaseLock({ workflowId: "wf-1" });
    // Lock should still be held — instance1 can't re-acquire
    expect((await instance1.tryLock({ workflowId: "wf-1", lockDurationMs: 60_000 })).acquired).toBe(
      false,
    );
  });

  it("heartbeat from wrong instance is rejected", async () => {
    const clock = FakeWallClock.create(0);
    const instance1 = new InMemoryWorkflowStorage({ instanceId: "node-1", clock });
    const instance2 = new InMemoryWorkflowStorage({ instanceId: "node-2", clock });
    // Shared state: point instance2's locks at instance1's internal map
    (instance2 as any).locks = (instance1 as any).locks;

    // instance1 acquires with short lock
    await instance1.tryLock({ workflowId: "wf-1", lockDurationMs: 100 });
    // instance2 tries to extend — should be rejected
    await instance2.heartbeat({ workflowId: "wf-1", lockDurationMs: 60_000 });
    // Advance past the original lock's expiry.
    clock.advance(150);
    // Lock should have expired (heartbeat from wrong instance didn't extend it)
    expect((await instance1.tryLock({ workflowId: "wf-1", lockDurationMs: 60_000 })).acquired).toBe(
      true,
    );
  });

  it("coarser default heartbeat: a 500ms run at the 30s default fires zero heartbeats", async () => {
    // Under the old 10s default a 500ms run would have fired zero heartbeats
    // too, but a 35s run would have hit 3. We're not exercising a 35s run
    // in a unit test — the point of the default change is that at any
    // sub-30s duration the heartbeat loop stays quiet. Instrument the count
    // to prove the defaults are wired through (no explicit options).
    const clock = FakeWallClock.create(0);
    const clockedStorage = new InMemoryWorkflowStorage({ clock });
    const calls: number[] = [];
    clockedStorage.heartbeat = async () => {
      calls.push(clock.currentTimeMs());
    };
    const done = withLock({
      storage: clockedStorage,
      workflowId: "wf-default",
      fn: () => new Promise<void>((resolve) => clock.setTimeout(() => resolve(), 500)),
      options: { clock },
    });
    await Promise.resolve();
    await Promise.resolve();
    clock.advance(500);
    await done;
    expect(calls.length).toBe(0);
  });
});
