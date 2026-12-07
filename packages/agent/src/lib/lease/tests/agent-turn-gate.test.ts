// ---------------------------------------------------------------------------
// AgentTurnGate — covers the strict policy (acquire/run/release lifecycle,
// reject on contention, lease release on body errors).
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import { AgentTurnGate, TurnInProgressError, TurnLeaseLostError } from "../agent-turn-gate.ts";
import { InMemoryLeaseStore } from "../in-memory-lease-store.ts";
import type { LeaseStore } from "../types.ts";

describe("AgentTurnGate — strict policy", () => {
  it("runs the body and returns its value when the lease is free", async () => {
    const gate = new AgentTurnGate({ leaseStore: new InMemoryLeaseStore() });
    const result = await gate.run({
      key: { namespaceId: "acme", threadId: "t-1" },
      ownerId: "worker-A",
      policy: "strict",
      run: async () => "ok",
    });
    expect(result).toBe("ok");
  });

  it("releases the lease after the body completes (next turn can acquire)", async () => {
    const store = new InMemoryLeaseStore();
    const gate = new AgentTurnGate({ leaseStore: store });
    await gate.run({
      key: { namespaceId: "acme", threadId: "t-1" },
      ownerId: "worker-A",
      policy: "strict",
      run: async () => "first",
    });
    const second = await gate.run({
      key: { namespaceId: "acme", threadId: "t-1" },
      ownerId: "worker-B",
      policy: "strict",
      run: async () => "second",
    });
    expect(second).toBe("second");
  });

  it("throws TurnInProgressError when contended", async () => {
    const store = new InMemoryLeaseStore();
    const gate = new AgentTurnGate({ leaseStore: store });
    // Pre-acquire the lease as worker-A so the gate's own acquire fails.
    await store.acquire({
      key: { namespaceId: "acme", threadId: "t-1" },
      ownerId: "worker-A",
      ttlMs: 60_000,
    });
    let caught: unknown = null;
    try {
      await gate.run({
        key: { namespaceId: "acme", threadId: "t-1" },
        ownerId: "worker-B",
        policy: "strict",
        run: async () => "should not reach",
      });
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(TurnInProgressError);
    if (caught instanceof TurnInProgressError) {
      expect(caught.currentLease.ownerId).toBe("worker-A");
    }
  });

  it("releases the lease even when the body throws", async () => {
    const store = new InMemoryLeaseStore();
    const gate = new AgentTurnGate({ leaseStore: store });
    let caught: unknown = null;
    try {
      await gate.run({
        key: { namespaceId: "acme", threadId: "t-1" },
        ownerId: "worker-A",
        policy: "strict",
        run: async () => {
          throw new Error("body failed");
        },
      });
    } catch (err) {
      caught = err;
    }
    expect((caught as Error).message).toBe("body failed");
    // Lease should be released — worker-B can now acquire.
    const second = await gate.run({
      key: { namespaceId: "acme", threadId: "t-1" },
      ownerId: "worker-B",
      policy: "strict",
      run: async () => "second",
    });
    expect(second).toBe("second");
  });
});

/** Yield to the event loop until `check` holds (bounded, no real waiting). */
async function until(check: () => boolean): Promise<void> {
  for (let i = 0; i < 200; i++) {
    if (check()) return;
    await new Promise((resolve) => setTimeout(resolve, 0));
  }
  throw new Error("condition not reached");
}

/** A lease store whose `renew` the test can fail or stall. */
class FlakyLeaseStore implements LeaseStore {
  mode: "ok" | "fail" | "stall" = "ok";
  renewals = 0;
  constructor(private readonly inner: LeaseStore) {}
  acquire(params: Parameters<LeaseStore["acquire"]>[0]) {
    return this.inner.acquire(params);
  }
  renew(params: Parameters<LeaseStore["renew"]>[0]) {
    this.renewals++;
    if (this.mode === "fail") return Promise.reject(new Error("connection lost"));
    if (this.mode === "stall") return new Promise<never>(() => {});
    return this.inner.renew(params);
  }
  release(params: Parameters<LeaseStore["release"]>[0]) {
    return this.inner.release(params);
  }
  get(key: Parameters<LeaseStore["get"]>[0]) {
    return this.inner.get(key);
  }
}

describe("AgentTurnGate — hold", () => {
  const key = { namespaceId: "acme", threadId: "t-1" };
  const TTL = 30_000;
  const PERIOD = TTL / 3;

  function setup() {
    const clock = FakeWallClock.create(1_700_000_000_000);
    const store = new FlakyLeaseStore(new InMemoryLeaseStore({ clock }));
    const gate = new AgentTurnGate({ leaseStore: store, defaultTtlMs: TTL, clock });
    return { clock, store, gate };
  }

  it("keeps the lease past its first expiry by renewing every third of the TTL", async () => {
    const { clock, store, gate } = setup();
    const held = await gate.hold({ key, ownerId: "worker-A", policy: "strict" });
    for (let tick = 1; tick <= 9; tick++) {
      clock.advance(PERIOD);
      await until(() => store.renewals === tick);
      await until(() => (store.get(key) as unknown) !== null);
    }
    // Three TTLs later the thread is still worker-A's.
    const other = await store.acquire({ key, ownerId: "worker-B", ttlMs: TTL });
    expect(other.acquired).toBe(false);
    expect(held.fence.signal.aborted).toBe(false);
    await held.release();
  });

  it("release stops the renewals and frees the thread", async () => {
    const { clock, store, gate } = setup();
    const held = await gate.hold({ key, ownerId: "worker-A", policy: "strict" });
    await held.release();
    await held.release();
    expect(clock.pendingCount()).toBe(0);
    clock.advance(TTL);
    expect(store.renewals).toBe(0);
    expect((await store.acquire({ key, ownerId: "worker-B", ttlMs: TTL })).acquired).toBe(true);
    expect(held.fence.signal.aborted).toBe(false);
  });

  it("aborts the fence when a renewal finds the thread taken over", async () => {
    const { clock, store, gate } = setup();
    const held = await gate.hold({ key, ownerId: "worker-A", policy: "strict" });
    // As after a pause longer than the TTL: the lease is gone and B has the thread.
    await store.release({ leaseId: held.lease.leaseId });
    const taken = await store.acquire({ key, ownerId: "worker-B", ttlMs: TTL });
    expect(taken.acquired).toBe(true);

    clock.advance(PERIOD);
    await until(() => held.fence.signal.aborted);
    expect(held.fence.signal.reason).toBeInstanceOf(TurnLeaseLostError);
    expect(clock.pendingCount()).toBe(0);
    // Releasing the lost lease leaves the new owner's alone.
    await held.release();
    expect((await store.get(key))?.ownerId).toBe("worker-B");
  });

  it("rides out one failed renewal", async () => {
    const { clock, store, gate } = setup();
    const held = await gate.hold({ key, ownerId: "worker-A", policy: "strict" });
    store.mode = "fail";
    clock.advance(PERIOD);
    await until(() => store.renewals === 1);
    store.mode = "ok";
    clock.advance(PERIOD);
    await until(() => store.renewals === 2);
    clock.advance(PERIOD);
    await until(() => store.renewals === 3);
    expect(held.fence.signal.aborted).toBe(false);
    expect((await store.acquire({ key, ownerId: "worker-B", ttlMs: TTL })).acquired).toBe(false);
    await held.release();
  });

  it("aborts the fence after two failed renewals in a row, before the lease can expire", async () => {
    const { clock, store, gate } = setup();
    const held = await gate.hold({ key, ownerId: "worker-A", policy: "strict" });
    store.mode = "fail";
    clock.advance(PERIOD);
    await until(() => store.renewals === 1);
    expect(held.fence.signal.aborted).toBe(false);
    clock.advance(PERIOD);
    await until(() => held.fence.signal.aborted);
    expect(held.fence.signal.reason).toBeInstanceOf(TurnLeaseLostError);
    // Two periods in: the lease itself is still unexpired, so nobody else
    // can have started a turn before this one was told to stop.
    expect((await store.get(key))!.expiresAt).toBeGreaterThan(clock.currentTimeMs());
    await held.release();
  });

  it("aborts the fence when a renewal stalls for a whole period", async () => {
    const { clock, store, gate } = setup();
    const held = await gate.hold({ key, ownerId: "worker-A", policy: "strict" });
    store.mode = "stall";
    clock.advance(PERIOD);
    await until(() => store.renewals === 1);
    expect(held.fence.signal.aborted).toBe(false);
    clock.advance(PERIOD);
    expect(held.fence.signal.aborted).toBe(true);
    await held.release();
  });

  it("run() hands the held lease to the body", async () => {
    const { gate } = setup();
    const seen = await gate.run({
      key,
      ownerId: "worker-A",
      policy: "strict",
      run: async (held) => ({ owner: held.lease.ownerId, aborted: held.fence.signal.aborted }),
    });
    expect(seen).toEqual({ owner: "worker-A", aborted: false });
  });
});
