// ---------------------------------------------------------------------------
// SqliteLeaseStore — `LeaseStore` over SQLite tables, for the processes on
// one host that share a database file.
//
// Acquire reads and claims inside one `BEGIN IMMEDIATE` transaction, so of
// concurrent acquires — on any connection to the file — exactly one gets
// the thread. SQLite has no server clock: expiry uses
// the injected `WallClock`, which the processes sharing the file (one
// host, one clock) agree on.
//
// Each granted lease takes the next value of a counter row as its `epoch`,
// in the same transaction, so epochs keep growing after a lease row is
// deleted on release and after a restart.
// ---------------------------------------------------------------------------

import { randomUUID } from "node:crypto";
import type {
  AcquireResult,
  LeaseStore,
  RenewResult,
  ThreadLease,
  ThreadLeaseKey,
} from "@promin/agent";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import type { SqliteDatabase } from "../sqlite-database.ts";

interface Row {
  namespace_id: string;
  thread_id: string;
  lease_id: string;
  owner_id: string;
  acquired_at: number;
  expires_at: number;
  epoch: number;
}

export class SqliteLeaseStore implements LeaseStore {
  private constructor(
    private readonly db: SqliteDatabase,
    private readonly clock: WallClock,
  ) {
    this.db.run(`
      CREATE TABLE IF NOT EXISTS agent_thread_lease (
        namespace_id TEXT    NOT NULL,
        thread_id    TEXT    NOT NULL,
        lease_id     TEXT    NOT NULL,
        owner_id     TEXT    NOT NULL,
        acquired_at  INTEGER NOT NULL,
        expires_at   INTEGER NOT NULL,
        epoch        INTEGER NOT NULL,
        PRIMARY KEY (namespace_id, thread_id)
      )
    `);
    this.db.run(
      `CREATE INDEX IF NOT EXISTS agent_thread_lease_lease_idx ON agent_thread_lease (lease_id)`,
    );
    this.db.run(`
      CREATE TABLE IF NOT EXISTS agent_thread_lease_epoch (
        id    INTEGER NOT NULL PRIMARY KEY CHECK (id = 1),
        epoch INTEGER NOT NULL
      )
    `);
    this.db.run(`INSERT OR IGNORE INTO agent_thread_lease_epoch (id, epoch) VALUES (1, 0)`);
  }

  /** Create the store, creating its tables if needed. Default clock: `SystemWallClock`. */
  static make(params: { db: SqliteDatabase; clock?: WallClock }): SqliteLeaseStore {
    return new SqliteLeaseStore(params.db, params.clock ?? SystemWallClock);
  }

  async acquire(params: {
    key: ThreadLeaseKey;
    ownerId: string;
    ttlMs: number;
  }): Promise<AcquireResult> {
    const now = this.clock.currentTimeMs();
    const leaseId = randomUUID();
    // The write lock is taken up front, so two processes cannot both read
    // "free" and then both claim.
    this.db.run("BEGIN IMMEDIATE");
    try {
      const live = this.db
        .query<Row>(`SELECT * FROM agent_thread_lease WHERE namespace_id = ? AND thread_id = ?`)
        .get(params.key.namespaceId, params.key.threadId);
      if (live && live.expires_at > now) {
        this.db.run("COMMIT");
        return { acquired: false, currentLease: decode(live) };
      }
      const next = this.db
        .query<{ epoch: number }>(
          `UPDATE agent_thread_lease_epoch SET epoch = epoch + 1 WHERE id = 1 RETURNING epoch`,
        )
        .get();
      const claimed = this.db
        .query<Row>(
          `INSERT INTO agent_thread_lease
             (namespace_id, thread_id, lease_id, owner_id, acquired_at, expires_at, epoch)
           VALUES (?, ?, ?, ?, ?, ?, ?)
           ON CONFLICT (namespace_id, thread_id) DO UPDATE SET
             lease_id = excluded.lease_id,
             owner_id = excluded.owner_id,
             acquired_at = excluded.acquired_at,
             expires_at = excluded.expires_at,
             epoch = excluded.epoch
           RETURNING *`,
        )
        .get(
          params.key.namespaceId,
          params.key.threadId,
          leaseId,
          params.ownerId,
          now,
          now + params.ttlMs,
          Number(next!.epoch),
        );
      this.db.run("COMMIT");
      return { acquired: true, lease: decode(claimed!) };
    } catch (err) {
      this.db.run("ROLLBACK");
      throw err;
    }
  }

  async renew(params: { leaseId: string; ttlMs: number }): Promise<RenewResult> {
    // The row still carries this lease id only while nobody else acquired
    // the thread, so an expiry that passed unclaimed is renewable.
    const row = this.db
      .query<Row>(`UPDATE agent_thread_lease SET expires_at = ? WHERE lease_id = ? RETURNING *`)
      .get(this.clock.currentTimeMs() + params.ttlMs, params.leaseId);
    if (row) return { renewed: true, lease: decode(row) };
    return { renewed: false, currentLease: null };
  }

  async release(params: { leaseId: string }): Promise<void> {
    this.db.query(`DELETE FROM agent_thread_lease WHERE lease_id = ?`).run(params.leaseId);
  }

  async get(key: ThreadLeaseKey): Promise<ThreadLease | null> {
    const row = this.db
      .query<Row>(`SELECT * FROM agent_thread_lease WHERE namespace_id = ? AND thread_id = ?`)
      .get(key.namespaceId, key.threadId);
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
