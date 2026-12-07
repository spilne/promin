// ---------------------------------------------------------------------------
// Per-thread lease — coordination primitive for horizontally-scaled agent
// runtimes. When N replicas share one MemoryStore (via PgMemoryStore),
// two inbound messages on the same thread can land on different workers
// and run in parallel, racing on every layer: message append order,
// memory writes, auto-compact / auto-distill triggers, working-memory
// upserts.
//
// Before running a turn, the agent runtime claims a lease on the
// (namespace, thread) tuple. One owner at a time. AgentTurnGate puts
// the `strict` policy on top of this primitive: try-acquire; held →
// reject (HTTP 409 with current owner), matching OpenAI Assistants
// semantics.
//
// Holding the lease is what lets a turn write. A holder keeps it by
// renewing it; one that can no longer renew must stop (`AgentTurnGate.hold`
// aborts the turn). For the case where it cannot stop in time — a process
// paused past its expiry — a shared store also hands out an `epoch` with
// every lease, a fencing token: the memory store refuses a transcript write
// that carries an epoch older than one it has already seen on the thread.
//
// Implementations:
//   - InMemoryLeaseStore  — one process (tests, dev, single-instance hosts)
//   - PostgresLeaseStore  — several processes; expiry on the database clock
//
// Both must pass `leaseStoreTestSuite`.
// ---------------------------------------------------------------------------

/**
 * Identifies which thread to lease. Same shape as `ThreadKey` in the
 * memory store except `resourceId` is dropped — leases are scoped to
 * `(namespaceId, threadId)`, matching how `agent_thread` is keyed.
 */
export interface ThreadLeaseKey {
  readonly namespaceId: string;
  readonly threadId: string;
}

/**
 * A live lease on a thread. `leaseId` is the unique handle returned to
 * the holder; `release()` and `renew()` require it. `expiresAt` is
 * when the lease becomes claimable again by anyone.
 */
export interface ThreadLease {
  readonly key: ThreadLeaseKey;
  /** Worker / process / actor that holds the lease. */
  readonly ownerId: string;
  /** Unique handle for release / renew. Random per acquire(). */
  readonly leaseId: string;
  /** Millisecond unix epoch — when the lease was first granted. */
  readonly acquiredAt: number;
  /** Millisecond unix epoch — when the lease expires unless renewed. */
  readonly expiresAt: number;
  /**
   * Fencing token: greater than the epoch of every lease the store granted
   * on this thread before, across process restarts. Only stores shared by
   * several processes set it; `InMemoryLeaseStore` leaves it out (its one
   * process has nobody to fence against, and a counter that restarts would
   * fall below what a durable memory store already recorded).
   */
  readonly epoch?: number;
}

/**
 * Outcome of `acquire()`. `acquired: true` means the caller now holds
 * the lease and must `release()` it. `acquired: false` means another
 * owner held a non-expired lease; the caller MUST NOT proceed.
 */
export type AcquireResult =
  | { readonly acquired: true; readonly lease: ThreadLease }
  | { readonly acquired: false; readonly currentLease: ThreadLease };

/**
 * Outcome of `renew()`. `renewed: false` means the lease is no longer the
 * caller's: it was released, or it expired and another owner took the
 * thread. `currentLease` is the thread's lease now, when the store can
 * tell (else null). The caller must stop its turn.
 */
export type RenewResult =
  | { readonly renewed: true; readonly lease: ThreadLease }
  | { readonly renewed: false; readonly currentLease: ThreadLease | null };

export interface LeaseStore {
  /**
   * Try to claim a lease on `key` for `ownerId`. Atomically:
   *   - if no row exists, create one with the requested TTL
   *   - if a row exists and has expired (expiresAt <= now), steal it
   *   - if a row exists and has not expired, leave it alone
   *
   * Returns `acquired: true` only on the first or stolen path. Stealing
   * an expired lease is intentional — a worker that crashed mid-turn
   * loses its lease after TTL and the next worker resumes the thread
   * from the journal (caller is responsible for journal-driven replay).
   * "Now" is the store's own clock: the database server's for a shared
   * store, never the calling process's.
   */
  acquire(params: {
    readonly key: ThreadLeaseKey;
    readonly ownerId: string;
    /** TTL from now, in milliseconds. Recommended: 5 minutes default. */
    readonly ttlMs: number;
  }): Promise<AcquireResult>;

  /**
   * Keep a lease the caller holds: `expiresAt` becomes now + `ttlMs`.
   * Succeeds while the thread's lease is still `leaseId` — also after its
   * expiry passed, as long as nobody acquired the thread meanwhile (no
   * other turn ran, so nothing was interleaved). A holder that renews on a
   * timer therefore survives a missed renewal.
   */
  renew(params: { readonly leaseId: string; readonly ttlMs: number }): Promise<RenewResult>;

  /**
   * Release a lease the caller holds. No-op when `leaseId` does not
   * match the current lease (already released, expired and stolen,
   * or never existed).
   */
  release(params: { readonly leaseId: string }): Promise<void>;

  /**
   * Inspect the current lease for a key (for tests + observability).
   * Returns `null` when no row exists. Returns the row even when
   * expired — callers that care about liveness must check `expiresAt`.
   */
  get(key: ThreadLeaseKey): Promise<ThreadLease | null>;
}
