// ---------------------------------------------------------------------------
// SqliteLeaseStore — runs the @promin/agent leaseStoreTestSuite, plus what
// matters for processes sharing one database file: two stores on the same
// database see one another, and epochs outlive the store instance.
// ---------------------------------------------------------------------------

import { Database } from "bun:sqlite";
import { describe, expect, it } from "bun:test";
import { leaseStoreTestSuite } from "@promin/agent/testing";
import { FakeWallClock } from "@promin/workflow";
import { SqliteLeaseStore } from "../lease-store.ts";

leaseStoreTestSuite(() => {
  const clock = FakeWallClock.create(1_700_000_000_000);
  return {
    store: SqliteLeaseStore.make({ db: new Database(":memory:"), clock }),
    advance: (ms: number) => clock.advance(ms),
    now: () => clock.currentTimeMs(),
    epochs: true,
  };
});

describe("SqliteLeaseStore — one database, several stores", () => {
  const key = { namespaceId: "acme", threadId: "t-1" };

  it("two stores on one database contend for the same thread", async () => {
    const db = new Database(":memory:");
    const clock = FakeWallClock.create(0);
    const a = SqliteLeaseStore.make({ db, clock });
    const b = SqliteLeaseStore.make({ db, clock });
    expect((await a.acquire({ key, ownerId: "process-A", ttlMs: 60_000 })).acquired).toBe(true);
    const second = await b.acquire({ key, ownerId: "process-B", ttlMs: 60_000 });
    expect(second.acquired).toBe(false);
    if (!second.acquired) expect(second.currentLease.ownerId).toBe("process-A");
  });

  it("a new store on the same database continues the epochs", async () => {
    const db = new Database(":memory:");
    const clock = FakeWallClock.create(0);
    const first = await SqliteLeaseStore.make({ db, clock }).acquire({
      key,
      ownerId: "process-A",
      ttlMs: 1_000,
    });
    if (!first.acquired) throw new Error("setup");
    clock.advance(2_000);
    const second = await SqliteLeaseStore.make({ db, clock }).acquire({
      key,
      ownerId: "process-B",
      ttlMs: 1_000,
    });
    if (!second.acquired) throw new Error("setup");
    expect(second.lease.epoch!).toBeGreaterThan(first.lease.epoch!);
  });
});
