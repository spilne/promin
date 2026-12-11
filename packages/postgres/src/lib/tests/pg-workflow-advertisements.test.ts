// ---------------------------------------------------------------------------
// PgWorkflowAdvertisementRegistry — conformance against the shared
// WorkflowAdvertisementRegistry suite, plus Pg-specific behaviour
// (multi-replica catalog sharing).
// ---------------------------------------------------------------------------

import { beforeAll, beforeEach, describe, expect, it } from "bun:test";
import { sql } from "drizzle-orm";
import { InMemoryWorkerRegistry } from "@promin/workflow/distributed";
import { workflowAdvertisementRegistryTestSuite } from "@promin/workflow/testing";
import { migrate } from "../migrate.ts";
import { PgWorkflowAdvertisementRegistry } from "../pg-workflow-advertisements.ts";
import { PostgresWorkerRegistry } from "../postgres-worker-registry.ts";
import { postgresDescribe } from "../test-utils.ts";

postgresDescribe("PgWorkflowAdvertisementRegistry conformance", (pg) => {
  // Create the schema once; truncate between tests so each `it()` sees
  // an empty registry (the conformance suite's factory expects that
  // and the in-memory ref impl gets it for free).
  beforeAll(async () => {
    await new PgWorkflowAdvertisementRegistry({ db: pg.db }).ensureTable();
  });
  beforeEach(async () => {
    await pg.db.execute(sql`TRUNCATE TABLE wf_workflow_advertisements`);
  });

  const factory = async () => new PgWorkflowAdvertisementRegistry({ db: pg.db });

  workflowAdvertisementRegistryTestSuite(factory, { serverClock: true });

  describe("PgWorkflowAdvertisementRegistry — Pg-specific", () => {
    it("two registry instances on the same DB share state — multi-replica catalog", async () => {
      // The whole point of moving from in-memory to Pg: two Zorya
      // processes pointed at the same DB see one consolidated catalog.
      const a = new PgWorkflowAdvertisementRegistry({ db: pg.db });
      await a.ensureTable();
      await a.upsert({
        workerId: "worker-a",
        workflows: [
          { name: "alpha", version: "1", steps: [{ name: "s", kind: "single", dependsOn: [] }] },
        ],
      });

      const b = new PgWorkflowAdvertisementRegistry({ db: pg.db });
      await b.upsert({
        workerId: "worker-b",
        workflows: [
          { name: "beta", version: "1", steps: [{ name: "s", kind: "single", dependsOn: [] }] },
        ],
      });

      // Either instance sees BOTH worker advertisements.
      const fromA = await a.distinct();
      const fromB = await b.distinct();
      expect(fromA.map((w) => w.name).sort()).toEqual(["alpha", "beta"]);
      expect(fromB.map((w) => w.name).sort()).toEqual(["alpha", "beta"]);
    });

    it("upsert is atomic — a mid-replace error leaves prior advertisement intact", async () => {
      const reg = new PgWorkflowAdvertisementRegistry({ db: pg.db });
      await reg.ensureTable();
      await reg.upsert({
        workerId: "worker-1",
        workflows: [
          { name: "stable", version: "1", steps: [{ name: "s", kind: "single", dependsOn: [] }] },
        ],
      });
      // Second upsert with bad payload — the steps field is required
      // notNull jsonb; pass undefined as the steps array element to
      // force a constraint failure inside the transaction. Note: this
      // smells like a force-fault, but it's the contract we want to
      // pin: any throw inside the txn must roll the delete back.
      await expect(
        reg.upsert({
          workerId: "worker-1",
          workflows: [
            // biome-ignore lint/suspicious/noExplicitAny: deliberate fault
            { name: "broken", version: "1", steps: undefined as any },
          ],
        }),
      ).rejects.toThrow();
      // Original row still there.
      const distinct = await reg.distinct();
      expect(distinct.map((w) => w.name)).toEqual(["stable"]);
    });

    it("expires advertisements on the database clock: every replica agrees, prune withdraws them", async () => {
      // Expiry is about the server's NOW(), so this test uses real time.
      const ttlMs = 300;
      const a = new PgWorkflowAdvertisementRegistry({ db: pg.db, ttlMs });
      const b = new PgWorkflowAdvertisementRegistry({ db: pg.db, ttlMs });
      await a.ensureTable();
      const steps = [{ name: "s", kind: "single", dependsOn: [] }];
      await a.upsert({ workerId: "dead", workflows: [{ name: "gone", steps }] });
      expect((await b.distinct()).map((w) => w.name)).toEqual(["gone"]);

      await new Promise((r) => setTimeout(r, ttlMs + 100));
      await a.upsert({ workerId: "live", workflows: [{ name: "here", steps }] });
      expect((await a.distinct()).map((w) => w.name)).toEqual(["here"]);
      expect((await b.list()).map((e) => e.workerId)).toEqual(["live"]);

      expect(await b.prune()).toBe(1);
      const rows = await pg.sql<
        { worker_id: string }[]
      >`SELECT worker_id FROM wf_workflow_advertisements WHERE withdrawn_at IS NULL`;
      expect(rows.map((r) => r.worker_id)).toEqual(["live"]);
      // Withdrawn, the expired workflow is still known.
      expect((await a.known()).map((w) => w.name).sort()).toEqual(["gone", "here"]);
    });
  });
});

postgresDescribe("PgWorkflowAdvertisementRegistry.touchWithHeartbeat", { migrate }, (pg) => {
  const steps = [{ name: "s", kind: "single" as const, dependsOn: [] }];

  beforeEach(async () => {
    await pg.db.execute(sql`TRUNCATE TABLE wf_workflow_advertisements, wf_worker_registry`);
  });

  /** Whether the worker's heartbeat and advertisement were stamped within the last second. */
  async function freshness(workerId: string) {
    const [row] = await pg.sql<{ heartbeat: boolean; advertised: boolean }[]>`
      SELECT EXISTS (SELECT 1 FROM wf_worker_registry WHERE worker_id = ${workerId}
          AND last_heartbeat_at > NOW() - INTERVAL '1 second') AS heartbeat,
        EXISTS (SELECT 1 FROM wf_workflow_advertisements WHERE worker_id = ${workerId}
          AND advertised_at > NOW() - INTERVAL '1 second') AS advertised`;
    return row!;
  }

  it("bumps the heartbeat and the advertisement in one statement", async () => {
    const registry = await PostgresWorkerRegistry.create({ db: pg.db });
    const ads = new PgWorkflowAdvertisementRegistry({ db: pg.db });
    await registry.register({ workerId: "w1", capabilities: [], concurrency: 1 });
    await ads.upsert({ workerId: "w1", workflows: [{ name: "a", steps }] });
    await pg.db.execute(sql`
      UPDATE wf_worker_registry SET last_heartbeat_at = NOW() - INTERVAL '5 seconds';
      UPDATE wf_workflow_advertisements SET advertised_at = NOW() - INTERVAL '5 seconds'`);
    expect(await freshness("w1")).toEqual({ heartbeat: false, advertised: false });

    expect(await ads.touchWithHeartbeat({ workerId: "w1", registry })).toEqual({
      registered: true,
      advertised: true,
    });
    expect(await freshness("w1")).toEqual({ heartbeat: true, advertised: true });
  });

  it("answers what the separate calls would: a retired worker, a withdrawn advertisement", async () => {
    const registry = await PostgresWorkerRegistry.create({ db: pg.db });
    const ads = new PgWorkflowAdvertisementRegistry({ db: pg.db });
    expect(await ads.touchWithHeartbeat({ workerId: "nobody", registry })).toEqual({
      registered: false,
      advertised: false,
    });

    await registry.register({ workerId: "w1", capabilities: [], concurrency: 1 });
    await ads.upsert({ workerId: "w1", workflows: [{ name: "a", steps }] });
    await ads.remove("w1");
    expect(await ads.touchWithHeartbeat({ workerId: "w1", registry })).toEqual({
      registered: true,
      advertised: false,
    });

    await ads.upsert({ workerId: "w1", workflows: [{ name: "a", steps }] });
    await registry.deregister("w1");
    expect(await ads.touchWithHeartbeat({ workerId: "w1", registry })).toEqual({
      registered: false,
      advertised: true,
    });
  });

  it("declines a registry it can't write with (the caller makes both calls)", async () => {
    const ads = new PgWorkflowAdvertisementRegistry({ db: pg.db });
    const registry = new InMemoryWorkerRegistry();
    expect(await ads.touchWithHeartbeat({ workerId: "w1", registry })).toBeUndefined();
  });
});
