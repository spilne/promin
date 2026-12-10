import { sql } from "drizzle-orm";
import { execRaw, type DrizzleDb } from "@spilne/perfect-postgres";
import type {
  SandboxCoordinator,
  SandboxReservation,
  SandboxReserveParams,
  SandboxSettleParams,
} from "@promin/container";

export interface PostgresSandboxCoordinatorConfig {
  readonly db: DrizzleDb;
}

/** Postgres-backed sandbox admission shared by every runner replica. */
export class PostgresSandboxCoordinator implements SandboxCoordinator {
  constructor(private readonly config: PostgresSandboxCoordinatorConfig) {}

  async ensureSchema(): Promise<void> {
    await execRaw(
      this.config.db,
      sql`CREATE TABLE IF NOT EXISTS zorya_sandbox_namespace (
        namespace text PRIMARY KEY,
        created_at timestamptz NOT NULL DEFAULT clock_timestamp()
      )`,
    );
    await execRaw(
      this.config.db,
      sql`CREATE TABLE IF NOT EXISTS zorya_sandbox_session (
        namespace text NOT NULL REFERENCES zorya_sandbox_namespace(namespace) ON DELETE CASCADE,
        session_id text NOT NULL,
        request_hash text NOT NULL,
        state text NOT NULL CHECK (state IN ('active', 'terminal')),
        lease_token text,
        active_until timestamptz NOT NULL,
        replay_until timestamptz NOT NULL,
        created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        PRIMARY KEY (namespace, session_id),
        CHECK (
          (state = 'active' AND lease_token IS NOT NULL) OR
          (state = 'terminal' AND lease_token IS NULL)
        )
      )`,
    );
    await execRaw(
      this.config.db,
      sql`CREATE INDEX IF NOT EXISTS zorya_sandbox_session_active_idx
          ON zorya_sandbox_session (namespace, active_until)
          WHERE state = 'active'`,
    );
    await execRaw(
      this.config.db,
      sql`CREATE INDEX IF NOT EXISTS zorya_sandbox_session_replay_idx
          ON zorya_sandbox_session (replay_until)
          WHERE state = 'terminal'`,
    );
  }

  async reserve(params: SandboxReserveParams): Promise<SandboxReservation> {
    validateReserve(params);
    return this.config.db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as DrizzleDb;
      await execRaw(
        tx,
        sql`INSERT INTO zorya_sandbox_namespace (namespace)
            VALUES (${params.namespace})
            ON CONFLICT (namespace) DO UPDATE
            SET namespace = EXCLUDED.namespace`,
      );
      await execRaw(
        tx,
        sql`UPDATE zorya_sandbox_session
            SET state = 'terminal', lease_token = NULL, updated_at = clock_timestamp()
            WHERE namespace = ${params.namespace}
              AND state = 'active'
              AND active_until <= clock_timestamp()`,
      );
      await execRaw(
        tx,
        sql`DELETE FROM zorya_sandbox_session
            WHERE namespace = ${params.namespace}
              AND state = 'terminal'
              AND replay_until <= clock_timestamp()`,
      );

      const [existing] = await execRaw(
        tx,
        sql`SELECT request_hash, state FROM zorya_sandbox_session
            WHERE namespace = ${params.namespace} AND session_id = ${params.sessionId}`,
      );
      if (existing) {
        if (existing.request_hash !== params.requestHash) return { outcome: "mismatch" };
        return {
          outcome: "duplicate",
          state: existing.state === "active" ? "active" : "terminal",
        };
      }

      const [count] = await execRaw(
        tx,
        sql`SELECT count(*)::integer AS count FROM zorya_sandbox_session
            WHERE namespace = ${params.namespace} AND state = 'active'`,
      );
      if (Number(count?.count ?? 0) >= params.maxConcurrent) return { outcome: "quota" };

      await execRaw(
        tx,
        sql`INSERT INTO zorya_sandbox_session (
              namespace, session_id, request_hash, state, lease_token, active_until, replay_until
            ) VALUES (
              ${params.namespace},
              ${params.sessionId},
              ${params.requestHash},
              'active',
              ${params.leaseToken},
              clock_timestamp() + (${params.activeTtlMs} * interval '1 millisecond'),
              clock_timestamp() + (${params.replayTtlMs} * interval '1 millisecond')
            )`,
      );
      return { outcome: "acquired" };
    });
  }

  async settle(params: SandboxSettleParams): Promise<boolean> {
    const rows = await execRaw(
      this.config.db,
      sql`UPDATE zorya_sandbox_session
          SET state = 'terminal', lease_token = NULL, updated_at = clock_timestamp()
          WHERE namespace = ${params.namespace}
            AND session_id = ${params.sessionId}
            AND state = 'active'
            AND lease_token = ${params.leaseToken}
            AND active_until > clock_timestamp()
          RETURNING session_id`,
    );
    return rows.length === 1;
  }

  /** Remove replay rows for dormant namespaces without blocking live admissions. */
  async prune(): Promise<{ sessions: number; namespaces: number }> {
    return this.config.db.transaction(async (rawTx) => {
      const tx = rawTx as unknown as DrizzleDb;
      await execRaw(
        tx,
        sql`UPDATE zorya_sandbox_session
            SET state = 'terminal', lease_token = NULL, updated_at = clock_timestamp()
            WHERE state = 'active' AND active_until <= clock_timestamp()`,
      );
      const sessions = await execRaw(
        tx,
        sql`DELETE FROM zorya_sandbox_session
            WHERE state = 'terminal' AND replay_until <= clock_timestamp()
            RETURNING namespace`,
      );
      const namespaces = await execRaw(
        tx,
        sql`WITH empty_namespace AS (
              SELECT n.namespace
              FROM zorya_sandbox_namespace AS n
              WHERE NOT EXISTS (
                SELECT 1 FROM zorya_sandbox_session AS s WHERE s.namespace = n.namespace
              )
              FOR UPDATE SKIP LOCKED
            )
            DELETE FROM zorya_sandbox_namespace AS n
            USING empty_namespace AS e
            WHERE n.namespace = e.namespace
            RETURNING n.namespace`,
      );
      return { sessions: sessions.length, namespaces: namespaces.length };
    });
  }
}

function validateReserve(params: SandboxReserveParams): void {
  if (
    !params.namespace ||
    !params.sessionId ||
    !params.requestHash ||
    !params.leaseToken ||
    !Number.isSafeInteger(params.maxConcurrent) ||
    params.maxConcurrent < 1 ||
    !Number.isSafeInteger(params.activeTtlMs) ||
    params.activeTtlMs < 1 ||
    !Number.isSafeInteger(params.replayTtlMs) ||
    params.replayTtlMs < 1
  ) {
    throw new Error("Invalid sandbox reservation");
  }
}
