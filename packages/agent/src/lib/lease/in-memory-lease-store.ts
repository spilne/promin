// ---------------------------------------------------------------------------
// InMemoryLeaseStore — single-process LeaseStore for tests, dev and hosts
// that run one instance. Same contract as PostgresLeaseStore (in
// @promin/postgres); both pass `leaseStoreTestSuite`.
//
// Concurrency: per-call `acquire` / `renew` / `release` are synchronous
// JS — there's only one event-loop turn between read and write — so no
// explicit lock is needed within a single process.
//
// Leases carry no `epoch`: the fencing token only means something between
// processes, and a counter kept here would restart below what a durable
// memory store has already recorded.
// ---------------------------------------------------------------------------

import { randomUUID } from "node:crypto";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import type {
  AcquireResult,
  LeaseStore,
  RenewResult,
  ThreadLease,
  ThreadLeaseKey,
} from "./types.ts";

export interface InMemoryLeaseStoreConfig {
  /** Time source. Default: `SystemWallClock`. Tests pass a `FakeWallClock`. */
  readonly clock?: WallClock;
}

export class InMemoryLeaseStore implements LeaseStore {
  private readonly clock: WallClock;
  /** Keyed by `${namespaceId}|${threadId}`. */
  private readonly byKey = new Map<string, ThreadLease>();
  /** leaseId → key, for fast renew/release lookup. */
  private readonly leaseIdToKey = new Map<string, string>();

  constructor(config: InMemoryLeaseStoreConfig = {}) {
    this.clock = config.clock ?? SystemWallClock;
  }

  async acquire(params: {
    key: ThreadLeaseKey;
    ownerId: string;
    ttlMs: number;
  }): Promise<AcquireResult> {
    const k = encodeKey(params.key);
    const now = this.clock.currentTimeMs();
    const existing = this.byKey.get(k);
    if (existing && existing.expiresAt > now) {
      return { acquired: false, currentLease: existing };
    }
    if (existing) {
      // Stealing an expired lease — invalidate the prior lease id so
      // the dead owner's `release()` becomes a no-op.
      this.leaseIdToKey.delete(existing.leaseId);
    }
    const lease: ThreadLease = {
      key: { namespaceId: params.key.namespaceId, threadId: params.key.threadId },
      ownerId: params.ownerId,
      leaseId: randomUUID(),
      acquiredAt: now,
      expiresAt: now + params.ttlMs,
    };
    this.byKey.set(k, lease);
    this.leaseIdToKey.set(lease.leaseId, k);
    return { acquired: true, lease };
  }

  async renew(params: { leaseId: string; ttlMs: number }): Promise<RenewResult> {
    const k = this.leaseIdToKey.get(params.leaseId);
    if (!k) {
      return { renewed: false, currentLease: null };
    }
    const current = this.byKey.get(k);
    if (!current || current.leaseId !== params.leaseId) {
      this.leaseIdToKey.delete(params.leaseId);
      return { renewed: false, currentLease: current ?? null };
    }
    const updated: ThreadLease = {
      ...current,
      expiresAt: this.clock.currentTimeMs() + params.ttlMs,
    };
    this.byKey.set(k, updated);
    return { renewed: true, lease: updated };
  }

  async release(params: { leaseId: string }): Promise<void> {
    const k = this.leaseIdToKey.get(params.leaseId);
    if (!k) return;
    const current = this.byKey.get(k);
    if (current && current.leaseId === params.leaseId) {
      this.byKey.delete(k);
    }
    this.leaseIdToKey.delete(params.leaseId);
  }

  async get(key: ThreadLeaseKey): Promise<ThreadLease | null> {
    return this.byKey.get(encodeKey(key)) ?? null;
  }
}

function encodeKey(k: ThreadLeaseKey): string {
  return `${k.namespaceId}|${k.threadId}`;
}
