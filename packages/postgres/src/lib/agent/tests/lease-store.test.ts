// ---------------------------------------------------------------------------
// PostgresLeaseStore — runs the @promin/agent leaseStoreTestSuite
// against a real PG container, plus what only matters when several
// connections (processes) share the table: contention, and expiry that
// follows the database clock whatever the callers' clocks say.
// ---------------------------------------------------------------------------

import { afterEach, beforeAll, describe, expect, it } from "bun:test";
import { leaseStoreTestSuite } from "@promin/agent/testing";
import { migrate } from "../../migrate.ts";
import { PostgresLeaseStore } from "../lease-store.ts";
import { PostgresTestContainer } from "../../test-utils.ts";

const pg = new PostgresTestContainer();

beforeAll(async () => {
  await pg.start();
  await migrate(pg.db);
}, 60_000);

afterEach(async () => {
  await pg.sql`TRUNCATE agent_thread_lease`;
});

/** Let `ms` pass for every stored lease: expiry runs on the database clock. */
async function advance(ms: number): Promise<void> {
  await pg.sql`UPDATE agent_thread_lease
               SET acquired_at = acquired_at - ${ms}, expires_at = expires_at - ${ms}`;
}

leaseStoreTestSuite(() => ({
  store: new PostgresLeaseStore({ db: pg.db }),
  advance,
  epochs: true,
}));

describe("PostgresLeaseStore — Postgres-specific", () => {
  const key = { namespaceId: "acme", threadId: "t-1" };

  it("two stores against the same db see each other's writes", async () => {
    const a = new PostgresLeaseStore({ db: pg.db });
    const b = new PostgresLeaseStore({ db: pg.db });
    const ra = await a.acquire({ key, ownerId: "worker-A", ttlMs: 60_000 });
    expect(ra.acquired).toBe(true);
    const rb = await b.acquire({ key, ownerId: "worker-B", ttlMs: 60_000 });
    expect(rb.acquired).toBe(false);
    if (!rb.acquired) {
      expect(rb.currentLease.ownerId).toBe("worker-A");
    }
  });

  it("under high concurrency, exactly one of N acquires wins", async () => {
    const stores = Array.from({ length: 10 }, () => new PostgresLeaseStore({ db: pg.db }));
    const results = await Promise.all(
      stores.map((s, i) =>
        s.acquire({
          key: { namespaceId: "acme", threadId: "t-race" },
          ownerId: `worker-${i}`,
          ttlMs: 60_000,
        }),
      ),
    );
    const winners = results.filter((r) => r.acquired);
    expect(winners.length).toBe(1);
    const losers = results.filter((r) => !r.acquired);
    expect(losers.length).toBe(9);
    // All losers should agree on who won.
    const winnerOwner = winners[0]!.acquired ? winners[0]!.lease.ownerId : "";
    for (const l of losers) {
      if (!l.acquired) {
        expect(l.currentLease.ownerId).toBe(winnerOwner);
      }
    }
  });

  it("stamps and compares expiry on the database clock", async () => {
    const store = new PostgresLeaseStore({ db: pg.db });
    const [{ before }] = (await pg.sql`
      SELECT (extract(epoch from clock_timestamp()) * 1000)::bigint AS before
    `) as unknown as Array<{ before: string }>;
    const acquired = await store.acquire({ key, ownerId: "worker-A", ttlMs: 60_000 });
    const [{ after }] = (await pg.sql`
      SELECT (extract(epoch from clock_timestamp()) * 1000)::bigint AS after
    `) as unknown as Array<{ after: string }>;
    if (!acquired.acquired) throw new Error("setup");
    expect(acquired.lease.acquiredAt).toBeGreaterThanOrEqual(Number(before));
    expect(acquired.lease.acquiredAt).toBeLessThanOrEqual(Number(after));
    expect(acquired.lease.expiresAt).toBe(acquired.lease.acquiredAt + 60_000);
  });

  it("a caller whose own clock runs far ahead cannot take a live lease", async () => {
    // The lease has a minute left on the database clock. A process whose
    // wall clock is an hour fast sees no difference: it never supplies a time.
    const realNow = Date.now;
    const a = await new PostgresLeaseStore({ db: pg.db }).acquire({
      key,
      ownerId: "worker-A",
      ttlMs: 60_000,
    });
    expect(a.acquired).toBe(true);
    Date.now = () => realNow() + 3_600_000;
    try {
      const b = await new PostgresLeaseStore({ db: pg.db }).acquire({
        key,
        ownerId: "worker-B",
        ttlMs: 60_000,
      });
      expect(b.acquired).toBe(false);
    } finally {
      Date.now = realNow;
    }
  });

  it("epochs keep growing across threads and across released leases", async () => {
    const store = new PostgresLeaseStore({ db: pg.db });
    const epochs: number[] = [];
    for (const threadId of ["t-1", "t-2", "t-1", "t-2"]) {
      const r = await store.acquire({
        key: { namespaceId: "acme", threadId },
        ownerId: "worker-A",
        ttlMs: 60_000,
      });
      if (!r.acquired) throw new Error("setup");
      epochs.push(r.lease.epoch!);
      await store.release({ leaseId: r.lease.leaseId });
    }
    expect([...epochs].sort((x, y) => x - y)).toEqual(epochs);
    expect(new Set(epochs).size).toBe(4);
  });

  it("release is bounded to the holder's leaseId — won't drop a stolen lease", async () => {
    const store = new PostgresLeaseStore({ db: pg.db });
    const a = await store.acquire({ key, ownerId: "worker-A", ttlMs: 1_000 });
    if (!a.acquired) throw new Error("setup");
    await advance(5_000);
    const b = await store.acquire({ key, ownerId: "worker-B", ttlMs: 60_000 });
    if (!b.acquired) throw new Error("setup steal");

    // Worker A's stale release should NOT remove B's lease.
    await store.release({ leaseId: a.lease.leaseId });
    const cur = await store.get(key);
    expect(cur?.ownerId).toBe("worker-B");
  });
});
