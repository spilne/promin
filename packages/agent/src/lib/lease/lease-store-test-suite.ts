// ---------------------------------------------------------------------------
// Portable `LeaseStore` conformance suite. Every implementation
// (in-memory, Postgres, future variants) must pass.
//
// Usage:
//   import { leaseStoreTestSuite } from "@promin/agent/testing";
//   leaseStoreTestSuite(() => {
//     const clock = FakeWallClock.create(0);
//     return { store: new InMemoryLeaseStore({ clock }), advance: (ms) => clock.advance(ms) };
//   });
//
// Tests move time with the harness's `advance`: a `FakeWallClock` for the
// single-host store, and shifting the stored stamps back for Postgres,
// whose expiry runs on the database clock.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import type { LeaseStore } from "./types.ts";

export interface LeaseStoreHarness {
  readonly store: LeaseStore;
  /** Let `ms` pass, as far as the store's expiry is concerned. */
  advance(ms: number): void | Promise<void>;
  /** The store's current time, when the test can know it exactly. */
  now?(): number;
  /**
   * Whether the store's leases carry a fencing `epoch` (shared stores do,
   * the single-process one does not).
   */
  readonly epochs: boolean;
}

/** Builds a fresh, empty lease store harness. */
export type LeaseStoreFactory = () => LeaseStoreHarness | Promise<LeaseStoreHarness>;

export function leaseStoreTestSuite(factory: LeaseStoreFactory) {
  async function make(): Promise<LeaseStoreHarness> {
    return factory();
  }

  describe("LeaseStore conformance", () => {
    describe("acquire", () => {
      it("grants a lease on an unowned key", async () => {
        const { store, now } = await make();
        const r = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 60_000,
        });
        expect(r.acquired).toBe(true);
        if (r.acquired) {
          expect(r.lease.ownerId).toBe("worker-A");
          expect(r.lease.key.namespaceId).toBe("acme");
          expect(r.lease.key.threadId).toBe("t-1");
          if (now) expect(r.lease.acquiredAt).toBe(now());
          expect(r.lease.expiresAt).toBe(r.lease.acquiredAt + 60_000);
          expect(r.lease.leaseId).toBeTruthy();
        }
      });

      it("rejects when another owner holds an unexpired lease", async () => {
        const { store } = await make();
        await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 60_000,
        });
        const r = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-B",
          ttlMs: 60_000,
        });
        expect(r.acquired).toBe(false);
        if (!r.acquired) {
          expect(r.currentLease.ownerId).toBe("worker-A");
        }
      });

      it("steals an expired lease and grants a fresh one", async () => {
        const { store, advance } = await make();
        const first = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 1_000,
        });
        expect(first.acquired).toBe(true);
        await advance(1_500);
        const r = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-B",
          ttlMs: 60_000,
        });
        expect(r.acquired).toBe(true);
        if (r.acquired && first.acquired) {
          expect(r.lease.ownerId).toBe("worker-B");
          expect(r.lease.leaseId).not.toBe(first.lease.leaseId);
        }
      });

      it("rejects re-acquire by the SAME owner while their own lease is live", async () => {
        // Same-owner double acquire still rejects — caller should call
        // renew(), not acquire(), to keep it. Avoids accidental re-entry.
        const { store } = await make();
        await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 60_000,
        });
        const r = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 60_000,
        });
        expect(r.acquired).toBe(false);
      });

      it("treats namespaceId+threadId tuple as the key (different threads do not collide)", async () => {
        const { store } = await make();
        const a = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 60_000,
        });
        const b = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-2" },
          ownerId: "worker-B",
          ttlMs: 60_000,
        });
        const c = await store.acquire({
          key: { namespaceId: "globex", threadId: "t-1" },
          ownerId: "worker-C",
          ttlMs: 60_000,
        });
        expect(a.acquired).toBe(true);
        expect(b.acquired).toBe(true);
        expect(c.acquired).toBe(true);
      });
    });

    describe("renew", () => {
      it("moves expiry to now + ttlMs", async () => {
        const { store, advance } = await make();
        const acq = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 60_000,
        });
        if (!acq.acquired) throw new Error("setup: acquire failed");
        await advance(20_000);
        const before = (await store.get({ namespaceId: "acme", threadId: "t-1" }))!.expiresAt;
        const r = await store.renew({ leaseId: acq.lease.leaseId, ttlMs: 60_000 });
        expect(r.renewed).toBe(true);
        if (r.renewed) {
          // Not additive: 20 s into a 60 s lease, a renewal ends 60 s from
          // now, which is 20 s (and not 60 s) after the expiry it had.
          expect(r.lease.expiresAt).toBeGreaterThanOrEqual(before + 20_000);
          expect(r.lease.expiresAt).toBeLessThan(before + 60_000);
          expect(r.lease.leaseId).toBe(acq.lease.leaseId);
        }
      });

      it("keeps other owners out after a renewal", async () => {
        const { store, advance } = await make();
        const acq = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 10_000,
        });
        if (!acq.acquired) throw new Error("setup: acquire failed");
        await advance(8_000);
        await store.renew({ leaseId: acq.lease.leaseId, ttlMs: 10_000 });
        await advance(8_000);
        const other = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-B",
          ttlMs: 10_000,
        });
        expect(other.acquired).toBe(false);
      });

      it("renews a lease whose expiry passed while nobody took the thread", async () => {
        const { store, advance } = await make();
        const acq = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 1_000,
        });
        if (!acq.acquired) throw new Error("setup: acquire failed");
        await advance(2_000);
        const r = await store.renew({ leaseId: acq.lease.leaseId, ttlMs: 30_000 });
        expect(r.renewed).toBe(true);
        const other = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-B",
          ttlMs: 30_000,
        });
        expect(other.acquired).toBe(false);
      });

      it("refuses an unknown leaseId", async () => {
        const { store } = await make();
        const r = await store.renew({
          leaseId: "00000000-0000-0000-0000-000000000000",
          ttlMs: 30_000,
        });
        expect(r.renewed).toBe(false);
        if (!r.renewed) {
          expect(r.currentLease).toBeNull();
        }
      });

      it("refuses after another owner took the expired lease, naming that owner", async () => {
        const { store, advance } = await make();
        const a = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 1_000,
        });
        if (!a.acquired) throw new Error("setup: acquire failed");
        await advance(2_000);
        const b = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-B",
          ttlMs: 60_000,
        });
        if (!b.acquired) throw new Error("setup: steal failed");
        const r = await store.renew({ leaseId: a.lease.leaseId, ttlMs: 30_000 });
        expect(r.renewed).toBe(false);
        // The new owner's lease is untouched.
        const cur = await store.get({ namespaceId: "acme", threadId: "t-1" });
        expect(cur?.leaseId).toBe(b.lease.leaseId);
        expect(cur?.expiresAt).toBe(b.lease.expiresAt);
      });

      it("refuses after the lease was released", async () => {
        const { store } = await make();
        const a = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 60_000,
        });
        if (!a.acquired) throw new Error("setup: acquire failed");
        await store.release({ leaseId: a.lease.leaseId });
        const r = await store.renew({ leaseId: a.lease.leaseId, ttlMs: 30_000 });
        expect(r.renewed).toBe(false);
      });
    });

    describe("epoch", () => {
      it("grows with every lease granted on a thread, across release and takeover", async () => {
        const { store, advance, epochs } = await make();
        const key = { namespaceId: "acme", threadId: "t-1" };
        const first = await store.acquire({ key, ownerId: "worker-A", ttlMs: 1_000 });
        if (!first.acquired) throw new Error("setup: acquire failed");
        if (!epochs) {
          expect(first.lease.epoch).toBeUndefined();
          return;
        }
        await store.release({ leaseId: first.lease.leaseId });
        const second = await store.acquire({ key, ownerId: "worker-A", ttlMs: 1_000 });
        if (!second.acquired) throw new Error("setup: re-acquire failed");
        await advance(2_000);
        const third = await store.acquire({ key, ownerId: "worker-B", ttlMs: 1_000 });
        if (!third.acquired) throw new Error("setup: steal failed");
        expect(second.lease.epoch!).toBeGreaterThan(first.lease.epoch!);
        expect(third.lease.epoch!).toBeGreaterThan(second.lease.epoch!);
        // A renewal keeps the lease, and so its epoch.
        const renewed = await store.renew({ leaseId: third.lease.leaseId, ttlMs: 1_000 });
        expect(renewed.renewed && renewed.lease.epoch).toBe(third.lease.epoch!);
        expect((await store.get(key))?.epoch).toBe(third.lease.epoch!);
      });
    });

    describe("release", () => {
      it("releases a held lease so a new acquire succeeds", async () => {
        const { store } = await make();
        const a = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 60_000,
        });
        if (!a.acquired) throw new Error("setup: acquire failed");
        await store.release({ leaseId: a.lease.leaseId });
        const b = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-B",
          ttlMs: 60_000,
        });
        expect(b.acquired).toBe(true);
      });

      it("is a no-op for an unknown leaseId", async () => {
        const { store } = await make();
        await store.release({ leaseId: "00000000-0000-0000-0000-000000000000" });
        // Survives without throwing.
      });

      it("does not release if a different owner now holds the lease", async () => {
        const { store, advance } = await make();
        const a = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 1_000,
        });
        if (!a.acquired) throw new Error("setup: acquire failed");
        await advance(2_000);
        const b = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-B",
          ttlMs: 60_000,
        });
        if (!b.acquired) throw new Error("setup: steal failed");
        await store.release({ leaseId: a.lease.leaseId });
        const cur = await store.get({ namespaceId: "acme", threadId: "t-1" });
        expect(cur?.ownerId).toBe("worker-B");
      });
    });

    describe("get", () => {
      it("returns null when no lease exists", async () => {
        const { store } = await make();
        const r = await store.get({ namespaceId: "acme", threadId: "missing" });
        expect(r).toBeNull();
      });

      it("returns the current lease (even if expired)", async () => {
        const { store, advance } = await make();
        const a = await store.acquire({
          key: { namespaceId: "acme", threadId: "t-1" },
          ownerId: "worker-A",
          ttlMs: 1_000,
        });
        if (!a.acquired) throw new Error("setup");
        await advance(2_000);
        const cur = await store.get({ namespaceId: "acme", threadId: "t-1" });
        expect(cur?.ownerId).toBe("worker-A");
      });
    });

    describe("contention races (same key, two acquires)", () => {
      it("exactly one acquire wins when both run concurrently", async () => {
        const { store } = await make();
        const [a, b] = await Promise.all([
          store.acquire({
            key: { namespaceId: "acme", threadId: "t-1" },
            ownerId: "worker-A",
            ttlMs: 60_000,
          }),
          store.acquire({
            key: { namespaceId: "acme", threadId: "t-1" },
            ownerId: "worker-B",
            ttlMs: 60_000,
          }),
        ]);
        const winners = [a.acquired, b.acquired].filter((x) => x);
        expect(winners.length).toBe(1);
      });
    });
  });
}
