// ---------------------------------------------------------------------------
// AgentTurnGate — high-level API on top of LeaseStore: one turn at a time
// per thread, across every process sharing the store.
//
// Policy:
//
//   strict  — try-acquire once. Held → throw `TurnInProgress`. Caller
//             surfaces 409 with the current owner. Matches OpenAI
//             Assistants API semantics.
//
// `hold()` takes the lease and keeps it: it renews on a timer and watches
// for the lease being lost — taken over by another owner, or not renewable
// for so long that its expiry can no longer be ruled out. A lost lease
// aborts `fence.signal`; the turn must stop and write nothing more
// (`LocalAgent` threads take the fence and refuse transcript writes under
// an aborted one). `fence.epoch` additionally lets the memory store refuse
// a write from a holder that could not stop in time.
//
// `run()` wraps a body in `hold()`: the lease is always released, even on
// error. (A crashed process is handled by lease expiry on the store side.)
// ---------------------------------------------------------------------------

import { SystemWallClock, type WallClock } from "@promin/workflow";
import type { LeaseStore, ThreadLease, ThreadLeaseKey } from "./types.ts";

export type AgentTurnPolicy = "strict";

/**
 * Default lease TTL when caller doesn't specify. It bounds how long a
 * thread stays blocked after the process running its turn died; a live
 * turn of any length keeps its lease by renewing it.
 */
export const DEFAULT_TURN_LEASE_TTL_MS = 5 * 60 * 1000;

/** Renewals per TTL: a held lease is renewed every `ttl / 3`. */
const RENEWALS_PER_TTL = 3;

export class TurnInProgressError extends Error {
  readonly _tag = "TurnInProgress";
  readonly currentLease: ThreadLease;
  constructor(currentLease: ThreadLease) {
    super(
      `Thread ${currentLease.key.namespaceId}/${currentLease.key.threadId} ` +
        `is already being processed by ${currentLease.ownerId} ` +
        `(lease expires at ${new Date(currentLease.expiresAt).toISOString()}).`,
    );
    this.currentLease = currentLease;
    this.name = "TurnInProgressError";
  }
}

/**
 * The turn no longer holds its thread's lease: another owner took the
 * thread, or the lease could not be renewed in time. The turn stops and
 * writes nothing more. It is the abort reason of `TurnFence.signal`.
 */
export class TurnLeaseLostError extends Error {
  readonly _tag = "TurnLeaseLost";
  readonly key: ThreadLeaseKey;
  /** Who holds the thread now, when the store could tell. */
  readonly currentLease: ThreadLease | null;
  constructor(params: {
    readonly key: ThreadLeaseKey;
    readonly currentLease: ThreadLease | null;
    readonly cause: "taken_over" | "not_renewed";
  }) {
    super(
      `Lost the turn lease of thread ${params.key.namespaceId}/${params.key.threadId}: ` +
        (params.cause === "taken_over"
          ? params.currentLease
            ? `${params.currentLease.ownerId} holds it now.`
            : "it is no longer held."
          : "it could not be renewed before it expires."),
    );
    this.key = params.key;
    this.currentLease = params.currentLease;
    this.name = "TurnLeaseLostError";
  }
}

/**
 * What a turn carries to prove it may still write to its thread.
 * `signal` aborts (with a `TurnLeaseLostError` reason) when the lease is
 * lost. `epoch` is the lease's fencing token, when its store issues one.
 */
export interface TurnFence {
  readonly signal: AbortSignal;
  readonly epoch?: number;
}

/** A lease `AgentTurnGate.hold` keeps renewed until `release()`. */
export interface HeldTurnLease {
  readonly lease: ThreadLease;
  readonly fence: TurnFence;
  /** Stop renewing and release the lease. Idempotent; never throws. */
  release(): Promise<void>;
}

export interface AgentTurnGateConfig {
  readonly leaseStore: LeaseStore;
  /** Default TTL when caller doesn't specify. Default: 5 minutes. */
  readonly defaultTtlMs?: number;
  /** Drives the renewal timer. Default: `SystemWallClock`. Tests pass a `FakeWallClock`. */
  readonly clock?: WallClock;
}

export interface AcquireParams {
  readonly key: ThreadLeaseKey;
  readonly ownerId: string;
  /** Per-call TTL override (rare — most callers use the gate default). */
  readonly ttlMs?: number;
  readonly policy: AgentTurnPolicy;
}

export interface RunParams<T> extends AcquireParams {
  /** The turn body. `held.fence` goes to the turn it runs. */
  readonly run: (held: HeldTurnLease) => Promise<T>;
}

export class AgentTurnGate {
  /** The store behind the gate (a clustered host checks that it is shared). */
  readonly leaseStore: LeaseStore;
  private readonly defaultTtlMs: number;
  private readonly clock: WallClock;

  constructor(config: AgentTurnGateConfig) {
    this.leaseStore = config.leaseStore;
    this.defaultTtlMs = config.defaultTtlMs ?? DEFAULT_TURN_LEASE_TTL_MS;
    this.clock = config.clock ?? SystemWallClock;
  }

  /** Run `params.run` while holding the thread's lease; released afterwards, whatever happened. */
  async run<T>(params: RunParams<T>): Promise<T> {
    const held = await this.hold(params);
    try {
      return await params.run(held);
    } finally {
      await held.release();
    }
  }

  /**
   * Take the lease once, without renewing it — for a short critical
   * section that ends well inside the TTL. The caller MUST `release()` it.
   * 'strict' throws `TurnInProgressError` on contention.
   */
  async acquire(params: AcquireParams): Promise<ThreadLease> {
    const result = await this.leaseStore.acquire({
      key: params.key,
      ownerId: params.ownerId,
      ttlMs: params.ttlMs ?? this.defaultTtlMs,
    });
    if (!result.acquired) {
      throw new TurnInProgressError(result.currentLease);
    }
    return result.lease;
  }

  /**
   * Take the lease and keep it until `release()`: renewed every third of
   * its TTL. The lease counts as lost — `fence.signal` aborts — when a
   * renewal reports another owner (or nobody) holds the thread, or when
   * renewals have failed for so long that the next one could come after
   * the expiry: one failed renewal is ridden out, a second in a row is not.
   * 'strict' throws `TurnInProgressError` on contention.
   */
  async hold(params: AcquireParams): Promise<HeldTurnLease> {
    const ttlMs = params.ttlMs ?? this.defaultTtlMs;
    const clock = this.clock;
    // Read before the store call: the lease cannot expire earlier than this.
    let validUntil = clock.currentTimeMs() + ttlMs;
    const lease = await this.acquire({ ...params, ttlMs });
    const periodMs = Math.max(1, Math.floor(ttlMs / RENEWALS_PER_TTL));
    const lost = new AbortController();
    let released = false;
    let renewing = false;

    const lose = (cause: "taken_over" | "not_renewed", currentLease: ThreadLease | null) => {
      if (released || lost.signal.aborted) return;
      timer.clear();
      lost.abort(new TurnLeaseLostError({ key: lease.key, currentLease, cause }));
    };
    /** Another renewal period would end past the last expiry we know of. */
    const overdue = () => clock.currentTimeMs() + periodMs >= validUntil;

    const timer = clock.setInterval(() => {
      if (released || lost.signal.aborted) return;
      if (renewing) {
        // The previous renewal is still out (a stalled connection).
        if (overdue()) lose("not_renewed", null);
        return;
      }
      renewing = true;
      const startedAt = clock.currentTimeMs();
      this.leaseStore.renew({ leaseId: lease.leaseId, ttlMs }).then(
        (result) => {
          renewing = false;
          if (result.renewed) validUntil = startedAt + ttlMs;
          else lose("taken_over", result.currentLease);
        },
        () => {
          renewing = false;
          if (overdue()) lose("not_renewed", null);
        },
      );
    }, periodMs);
    timer.unref?.();

    return {
      lease,
      fence: {
        signal: lost.signal,
        ...(lease.epoch !== undefined && { epoch: lease.epoch }),
      },
      release: async () => {
        if (released) return;
        released = true;
        timer.clear();
        await this.release(lease.leaseId);
      },
    };
  }

  /**
   * Release a lease the caller holds. Best-effort — failures are
   * swallowed (lease will expire on its own at TTL).
   */
  async release(leaseId: string): Promise<void> {
    await this.leaseStore.release({ leaseId }).catch(() => {});
  }
}
