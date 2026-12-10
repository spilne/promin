import { expect, it } from "bun:test";
import { sql } from "drizzle-orm";
import { postgresDescribe } from "@promin/postgres/testing";
import type { SandboxReserveParams } from "@promin/container";
import { PostgresSandboxCoordinator } from "./sandbox-coordinator.ts";

const reserve = (overrides?: Partial<SandboxReserveParams>): SandboxReserveParams => ({
  namespace: "tenant-a",
  sessionId: "session-1",
  requestHash: "a".repeat(64),
  leaseToken: "lease-1",
  maxConcurrent: 1,
  activeTtlMs: 60_000,
  replayTtlMs: 86_400_000,
  ...overrides,
});

postgresDescribe(
  "PostgresSandboxCoordinator",
  {
    migrate: async (db) => {
      await new PostgresSandboxCoordinator({ db }).ensureSchema();
    },
  },
  (pg) => {
    it("admits only one replica for a session and detects a changed request", async () => {
      const first = new PostgresSandboxCoordinator({ db: pg.db });
      const second = new PostgresSandboxCoordinator({ db: pg.db });
      const outcomes = await Promise.all([
        first.reserve(reserve({ namespace: "race", leaseToken: "lease-a" })),
        second.reserve(reserve({ namespace: "race", leaseToken: "lease-b" })),
      ]);
      expect(outcomes.filter(({ outcome }) => outcome === "acquired")).toHaveLength(1);
      expect(outcomes.filter(({ outcome }) => outcome === "duplicate")).toEqual([
        { outcome: "duplicate", state: "active" },
      ]);
      expect(
        await second.reserve(
          reserve({
            namespace: "race",
            requestHash: "b".repeat(64),
            leaseToken: "lease-c",
          }),
        ),
      ).toEqual({ outcome: "mismatch" });
    });

    it("shares namespace quota and fences settlement to the active lease", async () => {
      const first = new PostgresSandboxCoordinator({ db: pg.db });
      const second = new PostgresSandboxCoordinator({ db: pg.db });
      expect(await first.reserve(reserve({ namespace: "quota" }))).toEqual({
        outcome: "acquired",
      });
      expect(
        await second.reserve(
          reserve({ namespace: "quota", sessionId: "session-2", leaseToken: "lease-2" }),
        ),
      ).toEqual({ outcome: "quota" });
      expect(
        await second.settle({
          namespace: "quota",
          sessionId: "session-1",
          leaseToken: "wrong-lease",
        }),
      ).toBe(false);
      expect(
        await first.settle({
          namespace: "quota",
          sessionId: "session-1",
          leaseToken: "lease-1",
        }),
      ).toBe(true);
      expect(
        await second.reserve(
          reserve({ namespace: "quota", sessionId: "session-2", leaseToken: "lease-2" }),
        ),
      ).toEqual({ outcome: "acquired" });
      expect(await first.reserve(reserve({ namespace: "quota", leaseToken: "lease-3" }))).toEqual({
        outcome: "duplicate",
        state: "terminal",
      });
    });

    it("recovers quota from an expired lease without reopening that session", async () => {
      const first = new PostgresSandboxCoordinator({ db: pg.db });
      const second = new PostgresSandboxCoordinator({ db: pg.db });
      expect(await first.reserve(reserve({ namespace: "expired" }))).toEqual({
        outcome: "acquired",
      });
      await pg.db.execute(sql`UPDATE zorya_sandbox_session
        SET active_until = clock_timestamp() - interval '1 second'
        WHERE namespace = 'expired' AND session_id = 'session-1'`);

      expect(
        await second.reserve(
          reserve({ namespace: "expired", sessionId: "session-2", leaseToken: "lease-2" }),
        ),
      ).toEqual({ outcome: "acquired" });
      expect(await first.reserve(reserve({ namespace: "expired", leaseToken: "lease-3" }))).toEqual(
        {
          outcome: "duplicate",
          state: "terminal",
        },
      );
      expect(
        await first.settle({
          namespace: "expired",
          sessionId: "session-1",
          leaseToken: "lease-1",
        }),
      ).toBe(false);
    });

    it("prunes dormant replay rows and safely races admission for an empty namespace", async () => {
      const coordinator = new PostgresSandboxCoordinator({ db: pg.db });
      expect(await coordinator.reserve(reserve({ namespace: "dormant" }))).toEqual({
        outcome: "acquired",
      });
      await pg.db.execute(sql`UPDATE zorya_sandbox_session
        SET active_until = clock_timestamp() - interval '1 second',
            replay_until = clock_timestamp() - interval '1 second'
        WHERE namespace = 'dormant'`);
      await pg.db.execute(
        sql`INSERT INTO zorya_sandbox_namespace (namespace) VALUES ('cleanup-race')`,
      );

      const [pruned, admitted] = await Promise.all([
        coordinator.prune(),
        coordinator.reserve(reserve({ namespace: "cleanup-race", leaseToken: "race-lease" })),
      ]);
      expect(pruned.sessions).toBeGreaterThanOrEqual(1);
      expect(admitted).toEqual({ outcome: "acquired" });
      const dormantSessions = (await pg.db.execute(
        sql`SELECT count(*)::integer AS count FROM zorya_sandbox_session WHERE namespace = 'dormant'`,
      )) as unknown as Array<{ count: number }>;
      const dormantNamespaces = (await pg.db.execute(
        sql`SELECT count(*)::integer AS count FROM zorya_sandbox_namespace WHERE namespace = 'dormant'`,
      )) as unknown as Array<{ count: number }>;
      const liveSessions = (await pg.db.execute(
        sql`SELECT count(*)::integer AS count FROM zorya_sandbox_session WHERE namespace = 'cleanup-race'`,
      )) as unknown as Array<{ count: number }>;
      expect(dormantSessions[0]?.count).toBe(0);
      expect(dormantNamespaces[0]?.count).toBe(0);
      expect(liveSessions[0]?.count).toBe(1);
    });
  },
);
