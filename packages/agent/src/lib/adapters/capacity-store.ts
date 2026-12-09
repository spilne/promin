import { SystemWallClock, type WallClock } from "@promin/workflow";

/**
 * Coordination point for `rotatingLLM` slot exhaustion. When one process
 * trips a 429 (or sees `remainingTokens` near zero), it puts the slot in
 * cooldown; every other process sharing the store picks up the cooldown
 * the next time it consults the store and skips that slot until the
 * window ends.
 *
 * Only the cooldown window is shared. Per-slot remaining counts stay in
 * each process — they're best-effort load-distribution hints, and
 * cross-process correctness (no 429 storm after the first hit) comes from
 * the shared cooldown alone. Cheap path: read once per routing decision.
 * Write path: only on 429 / near-exhaustion (rare).
 *
 * Cooldowns are durations, not timestamps: the store anchors them on its
 * own clock, so replicas never compare their clocks with each other. The
 * shared stores (`PostgresCapacityStore`, `RedisCapacityStore`) compute
 * and compare expiry on the database server.
 *
 * Implementations: `InMemoryCapacityStore` (one process),
 * `PostgresCapacityStore` (`@promin/postgres`), `RedisCapacityStore`
 * (`@promin/redis/agent`). Each must pass `capacityStoreTestSuite` from
 * `@promin/agent/testing`.
 */
export interface CapacityStore {
  /**
   * Put `slotId` in cooldown for `cooldownMs` from now, measured on the
   * store's clock. Atomic: when the slot is already cooling down, the
   * later end wins, so a fresh 429 with a longer reset extends the
   * cooldown and a shorter one never shrinks it. A `cooldownMs` of zero
   * or less is a no-op.
   */
  markExhausted(params: { slotId: string; cooldownMs: number }): Promise<void>;

  /**
   * The slots in cooldown right now, each mapped to the milliseconds left
   * on the store's clock. Slots whose cooldown has ended are never
   * returned.
   */
  getExhausted(): Promise<ReadonlyMap<string, number>>;
}

export interface InMemoryCapacityStoreConfig {
  /** Time source. Default: `SystemWallClock`. Tests pass a `FakeWallClock`. */
  clock?: WallClock;
}

/**
 * Single-process `CapacityStore` for development and single-pod
 * deployments. Auto-evicts entries whose cooldown has ended at read time
 * so the map doesn't grow unbounded.
 */
export class InMemoryCapacityStore implements CapacityStore {
  private readonly cooldowns = new Map<string, number>();
  private readonly clock: WallClock;

  constructor(config: InMemoryCapacityStoreConfig = {}) {
    this.clock = config.clock ?? SystemWallClock;
  }

  async markExhausted(params: { slotId: string; cooldownMs: number }): Promise<void> {
    if (!(params.cooldownMs > 0)) return;
    const until = this.clock.currentTimeMs() + params.cooldownMs;
    const existing = this.cooldowns.get(params.slotId);
    if (existing === undefined || until > existing) {
      this.cooldowns.set(params.slotId, until);
    }
  }

  async getExhausted(): Promise<ReadonlyMap<string, number>> {
    const now = this.clock.currentTimeMs();
    const out = new Map<string, number>();
    for (const [id, until] of this.cooldowns) {
      if (until > now) {
        out.set(id, until - now);
      } else {
        this.cooldowns.delete(id);
      }
    }
    return out;
  }
}
