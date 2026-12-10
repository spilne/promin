// ---------------------------------------------------------------------------
// The storage's clock for durable timers.
//
// A sleep's wake time, a signal wait's deadline and a run's deadline must
// mean the same instant to every process that later judges them: the worker
// that suspends the run, the leader whose scanner finds it due, and the
// worker that resumes it. Their own clocks can disagree by minutes. Storage
// that knows the time (`serverTime`: the database server's clock, or the one
// injected into a single-host store) is the reference: `storageAlignedClock`
// measures how far this process's clock is from it and returns a clock
// shifted by that much, whose timers still run on this process's clock.
// ---------------------------------------------------------------------------

import type { WallClock } from "../shared/wall-clock.ts";
import { hasCapability } from "./workflow-storage.ts";

/** `clock` with its readings shifted by `offsetMs`; timers are unchanged. */
export function offsetClock(params: {
  readonly clock: WallClock;
  readonly offsetMs: number;
}): WallClock {
  const { clock, offsetMs } = params;
  return {
    now: () => new Date(clock.currentTimeMs() + offsetMs),
    currentTimeMs: () => clock.currentTimeMs() + offsetMs,
    setTimeout: (fn, ms) => clock.setTimeout(fn, ms),
    setInterval: (fn, ms) => clock.setInterval(fn, ms),
  };
}

/**
 * `clock` aligned with `storage`'s clock: the offset is measured once, from
 * the midpoint of one `serverTimeMs` round trip (so it is off by at most half
 * that round trip). A storage without `serverTime`, a failed read, or no
 * offset at all returns `clock` itself.
 */
export async function storageAlignedClock(params: {
  readonly storage: object;
  readonly clock: WallClock;
}): Promise<WallClock> {
  const { storage, clock } = params;
  if (!hasCapability(storage, "serverTime")) return clock;
  const sentAt = clock.currentTimeMs();
  let serverMs: number;
  try {
    serverMs = await storage.serverTimeMs();
  } catch {
    return clock;
  }
  if (!Number.isFinite(serverMs)) return clock;
  const offsetMs = Math.round(serverMs - (sentAt + clock.currentTimeMs()) / 2);
  return offsetMs === 0 ? clock : offsetClock({ clock, offsetMs });
}

/** `storage`'s current time, or `clock`'s when the storage can't tell. */
export async function storageNow(params: {
  readonly storage: object;
  readonly clock: WallClock;
}): Promise<Date> {
  const { storage, clock } = params;
  if (!hasCapability(storage, "serverTime")) return clock.now();
  try {
    const ms = await storage.serverTimeMs();
    return Number.isFinite(ms) ? new Date(ms) : clock.now();
  } catch {
    return clock.now();
  }
}
