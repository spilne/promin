// ---------------------------------------------------------------------------
// Portable `CapacityStore` conformance suite. Every implementation
// (in-memory, Postgres, Redis) must pass.
//
// Usage:
//   import { capacityStoreTestSuite } from "@promin/agent/testing";
//   capacityStoreTestSuite(() => {
//     const clock = FakeWallClock.create(0);
//     const store = new InMemoryCapacityStore({ clock });
//     return { store, advance: (ms) => clock.advance(ms) };
//   });
//
// Tests move time with the harness's `advance`: a `FakeWallClock` for the
// single-process store, and shifting the stored cooldowns back for the
// shared stores, whose expiry runs on the database server's clock.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import type { CapacityStore } from "./capacity-store.ts";

export interface CapacityStoreHarness {
  readonly store: CapacityStore;
  /** Let `ms` pass, as far as the store's cooldowns are concerned. */
  advance(ms: number): void | Promise<void>;
  /**
   * A second store over the same backing data, as another replica would
   * open it. Omit for a store that cannot be shared.
   */
  peer?(): CapacityStore;
  /**
   * A store on the same backend under another pool: it must not see this
   * store's cooldowns. Omit for a store without pools.
   */
  otherPool?(): CapacityStore;
  /**
   * How far a remaining cooldown may fall short of what was set, for
   * time that passes on a real clock between the write and the read.
   * Default: `0` (a fake clock that only moves on `advance`).
   */
  readonly toleranceMs?: number;
}

/** Builds a fresh, empty capacity store harness. */
export type CapacityStoreFactory = () => CapacityStoreHarness | Promise<CapacityStoreHarness>;

export function capacityStoreTestSuite(factory: CapacityStoreFactory) {
  async function make(): Promise<CapacityStoreHarness> {
    return factory();
  }

  function expectRemaining(params: {
    harness: CapacityStoreHarness;
    actual: number | undefined;
    expected: number;
  }): void {
    const tolerance = params.harness.toleranceMs ?? 0;
    expect(params.actual).toBeDefined();
    expect(params.actual!).toBeLessThanOrEqual(params.expected);
    expect(params.actual!).toBeGreaterThanOrEqual(params.expected - tolerance);
  }

  describe("CapacityStore conformance", () => {
    it("starts with no slot in cooldown", async () => {
      const { store } = await make();
      expect((await store.getExhausted()).size).toBe(0);
    });

    it("lists a marked slot with the time left", async () => {
      const harness = await make();
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 30_000 });
      const exhausted = await harness.store.getExhausted();
      expect([...exhausted.keys()]).toEqual(["slot-0"]);
      expectRemaining({ harness, actual: exhausted.get("slot-0"), expected: 30_000 });
    });

    it("counts the time left down as time passes", async () => {
      const harness = await make();
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 30_000 });
      await harness.advance(10_000);
      const exhausted = await harness.store.getExhausted();
      expectRemaining({ harness, actual: exhausted.get("slot-0"), expected: 20_000 });
    });

    it("drops a slot once its cooldown has ended", async () => {
      const harness = await make();
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 5_000 });
      await harness.advance(5_000);
      expect((await harness.store.getExhausted()).has("slot-0")).toBe(false);
    });

    it("ignores a cooldown of zero or less", async () => {
      const { store } = await make();
      await store.markExhausted({ slotId: "slot-0", cooldownMs: 0 });
      await store.markExhausted({ slotId: "slot-1", cooldownMs: -1_000 });
      expect((await store.getExhausted()).size).toBe(0);
    });

    it("never shortens a cooldown: a shorter mark keeps the longer end", async () => {
      const harness = await make();
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 60_000 });
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 10_000 });
      const exhausted = await harness.store.getExhausted();
      expectRemaining({ harness, actual: exhausted.get("slot-0"), expected: 60_000 });
    });

    it("extends a cooldown when a later mark ends later", async () => {
      const harness = await make();
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 10_000 });
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 60_000 });
      const exhausted = await harness.store.getExhausted();
      expectRemaining({ harness, actual: exhausted.get("slot-0"), expected: 60_000 });
    });

    it("restarts a slot whose earlier cooldown has ended", async () => {
      const harness = await make();
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 5_000 });
      await harness.advance(6_000);
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 2_000 });
      const exhausted = await harness.store.getExhausted();
      expectRemaining({ harness, actual: exhausted.get("slot-0"), expected: 2_000 });
    });

    it("keeps each slot's cooldown separate", async () => {
      const harness = await make();
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 5_000 });
      await harness.store.markExhausted({ slotId: "slot-1", cooldownMs: 50_000 });
      await harness.advance(10_000);
      const exhausted = await harness.store.getExhausted();
      expect([...exhausted.keys()]).toEqual(["slot-1"]);
      expectRemaining({ harness, actual: exhausted.get("slot-1"), expected: 40_000 });
    });

    it("concurrent marks on one slot settle on the longest", async () => {
      const harness = await make();
      const cooldowns = Array.from({ length: 20 }, (_, i) => 1_000 * ((i * 7) % 20) + 1_000);
      await Promise.all(
        cooldowns.map((cooldownMs) =>
          harness.store.markExhausted({ slotId: "slot-0", cooldownMs }),
        ),
      );
      const exhausted = await harness.store.getExhausted();
      expectRemaining({
        harness,
        actual: exhausted.get("slot-0"),
        expected: Math.max(...cooldowns),
      });
    });

    it("a peer over the same data sees the cooldown", async () => {
      const harness = await make();
      if (!harness.peer) return;
      const peer = harness.peer();
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 30_000 });
      const seen = await peer.getExhausted();
      expectRemaining({ harness, actual: seen.get("slot-0"), expected: 30_000 });
      // And the other way round, through the same atomic update.
      await peer.markExhausted({ slotId: "slot-0", cooldownMs: 90_000 });
      expectRemaining({
        harness,
        actual: (await harness.store.getExhausted()).get("slot-0"),
        expected: 90_000,
      });
    });

    it("a store under another pool does not see the cooldown", async () => {
      const harness = await make();
      if (!harness.otherPool) return;
      const other = harness.otherPool();
      await harness.store.markExhausted({ slotId: "slot-0", cooldownMs: 30_000 });
      expect((await other.getExhausted()).size).toBe(0);
    });
  });
}
