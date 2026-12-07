// ---------------------------------------------------------------------------
// PostgresLeaseStore — `LeaseStore` over the `agent_thread_lease` table,
// shared by every process on the database.
//
// Atomic claim via `INSERT ... ON CONFLICT DO UPDATE WHERE expires_at <= now`:
//   - first acquire on a key inserts a row → returns it
//   - acquire when the existing lease has expired → updates the row to the
//     new lease (steal) → returns it
//   - acquire when the existing lease is live → ON CONFLICT path's WHERE
//     fails → no row updated → RETURNING yields no rows → loser does a
//     follow-up SELECT to surface the current owner
//
// Every time comes from the database server (`clock_timestamp()`): the
// processes sharing a thread never compare their own clocks. Each granted
// lease draws its `epoch` from `agent_thread_lease_epoch_seq`, so it is
// greater than that of any lease granted before, and stays so after the
// lease row is deleted on release.
//
// Doesn't pin a PG connection per held lease (unlike pg_try_advisory_lock),
// so concurrent active turns are bounded by table contention, not pool
// size. The cost is a TTL-vs-realtime failover gap: a crashed worker's
// lease releases at expiresAt, not at TCP-disconnect time.
// ---------------------------------------------------------------------------

import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import type {
  AcquireResult,
  LeaseStore,
  RenewResult,
  ThreadLease,
  ThreadLeaseKey,
} from "@promin/agent";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { execRaw } from "../exec-raw.ts";

export interface PostgresLeaseStoreConfig {
  readonly db: DrizzleDb;
}

/** Epoch milliseconds on the database clock. */
const DB_NOW_MS = sql`(extract(epoch from clock_timestamp()) * 1000)::bigint`;

/** Acquire attempts when the lease keeps vanishing between the claim and the owner lookup. */
const ACQUIRE_ATTEMPTS = 3;

interface Row {
  namespace_id: string;
  thread_id: string;
  lease_id: string;
  owner_id: string;
  acquired_at: string | number;
  expires_at: string | number;
  epoch: string | number;
}

export class PostgresLeaseStore implements LeaseStore {
  private readonly db: DrizzleDb;

  constructor(config: PostgresLeaseStoreConfig) {
    this.db = config.db;
  }

  async acquire(params: {
    key: ThreadLeaseKey;
    ownerId: string;
    ttlMs: number;
  }): Promise<AcquireResult> {
    for (let attempt = 1; ; attempt++) {
      const leaseId = randomUUID();
      // Atomic insert-or-steal-if-expired. The conflict filter only updates
      // when the existing row is past its expiry on the database clock;
      // otherwise the upsert no-ops and RETURNING yields zero rows.
      const [claimed] = (await execRaw(
        this.db,
        sql`INSERT INTO agent_thread_lease
              (namespace_id, thread_id, lease_id, owner_id, acquired_at, expires_at, epoch)
            SELECT ${params.key.namespaceId}, ${params.key.threadId}, ${leaseId}, ${params.ownerId},
                   now_ms, now_ms + ${params.ttlMs}::bigint,
                   nextval('agent_thread_lease_epoch_seq')
            FROM (SELECT ${DB_NOW_MS} AS now_ms) t
            ON CONFLICT (namespace_id, thread_id) DO UPDATE
              SET lease_id = EXCLUDED.lease_id,
                  owner_id = EXCLUDED.owner_id,
                  acquired_at = EXCLUDED.acquired_at,
                  expires_at = EXCLUDED.expires_at,
                  epoch = EXCLUDED.epoch
              WHERE agent_thread_lease.expires_at <= ${DB_NOW_MS}
            RETURNING *`,
      )) as Row[];
      if (claimed) return { acquired: true, lease: decode(claimed) };

      // Lost contention — fetch the live owner to surface in the response.
      const live = await this.get(params.key);
      if (live) return { acquired: false, currentLease: live };
      // The holder released between the two statements: claim again.
      if (attempt >= ACQUIRE_ATTEMPTS) {
        throw new Error(
          `Could not settle the lease of thread ${params.key.namespaceId}/${params.key.threadId} ` +
            `after ${ACQUIRE_ATTEMPTS} attempts.`,
        );
      }
    }
  }

  async renew(params: { leaseId: string; ttlMs: number }): Promise<RenewResult> {
    // The row still carries this lease id only while nobody else acquired
    // the thread, so an expiry that passed unclaimed is renewable.
    const [row] = (await execRaw(
      this.db,
      sql`UPDATE agent_thread_lease
          SET expires_at = ${DB_NOW_MS} + ${params.ttlMs}::bigint
          WHERE lease_id = ${params.leaseId}
          RETURNING *`,
    )) as Row[];
    if (row) return { renewed: true, lease: decode(row) };
    return { renewed: false, currentLease: null };
  }

  async release(params: { leaseId: string }): Promise<void> {
    // Delete only if leaseId matches — protects against deleting
    // someone else's lease that came in after a steal.
    await execRaw(this.db, sql`DELETE FROM agent_thread_lease WHERE lease_id = ${params.leaseId}`);
  }

  async get(key: ThreadLeaseKey): Promise<ThreadLease | null> {
    const [row] = (await execRaw(
      this.db,
      sql`SELECT * FROM agent_thread_lease
          WHERE namespace_id = ${key.namespaceId} AND thread_id = ${key.threadId}`,
    )) as Row[];
    return row ? decode(row) : null;
  }
}

function decode(r: Row): ThreadLease {
  return {
    key: { namespaceId: r.namespace_id, threadId: r.thread_id },
    ownerId: r.owner_id,
    leaseId: r.lease_id,
    acquiredAt: Number(r.acquired_at),
    expiresAt: Number(r.expires_at),
    epoch: Number(r.epoch),
  };
}
