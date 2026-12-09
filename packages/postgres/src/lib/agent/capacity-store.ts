// ---------------------------------------------------------------------------
// PostgresCapacityStore — `CapacityStore` over the `agent_llm_capacity`
// table, shared by every replica on the database, so a 429 one replica
// hits puts that API key in cooldown for all of them.
//
// Every time comes from the database server (`clock_timestamp()`): a
// replica sends the cooldown as a duration, the server adds it to its own
// time, and reads compare against the same clock. The write is one
// `INSERT ... ON CONFLICT DO UPDATE SET cooldown_until = GREATEST(...)`,
// so concurrent marks settle on the latest end and never shorten it.
//
// Rows are keyed by (pool, slot), so the table holds at most one row per
// slot ever used; ended cooldowns are filtered on read and overwritten by
// the next mark.
// ---------------------------------------------------------------------------

import { sql } from "drizzle-orm";
import type { CapacityStore } from "@promin/agent";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { execRaw } from "../exec-raw.ts";

export interface PostgresCapacityStoreConfig {
  readonly db: DrizzleDb;
  /**
   * Namespace for the slot ids, so several rotating pools (one per
   * provider or model, say) can share the table without their default
   * `slot-<n>` ids colliding. Every replica of one pool uses the same
   * value. Default: `"default"`.
   */
  readonly pool?: string;
}

/** Epoch milliseconds on the database clock. */
const DB_NOW_MS = sql`(extract(epoch from clock_timestamp()) * 1000)::bigint`;

export class PostgresCapacityStore implements CapacityStore {
  private readonly db: DrizzleDb;
  private readonly pool: string;

  constructor(config: PostgresCapacityStoreConfig) {
    this.db = config.db;
    this.pool = config.pool ?? "default";
  }

  async markExhausted(params: { slotId: string; cooldownMs: number }): Promise<void> {
    const cooldownMs = Math.ceil(params.cooldownMs);
    if (!(cooldownMs > 0)) return;
    await execRaw(
      this.db,
      sql`INSERT INTO agent_llm_capacity (pool, slot_id, cooldown_until)
          VALUES (${this.pool}, ${params.slotId}, ${DB_NOW_MS} + ${cooldownMs}::bigint)
          ON CONFLICT (pool, slot_id) DO UPDATE
            SET cooldown_until = GREATEST(agent_llm_capacity.cooldown_until,
                                          EXCLUDED.cooldown_until)`,
    );
  }

  async getExhausted(): Promise<ReadonlyMap<string, number>> {
    const rows = (await execRaw(
      this.db,
      sql`SELECT slot_id, cooldown_until - now_ms AS remaining_ms
          FROM agent_llm_capacity, (SELECT ${DB_NOW_MS} AS now_ms) t
          WHERE pool = ${this.pool} AND cooldown_until > now_ms`,
    )) as Array<{ slot_id: string; remaining_ms: string | number }>;
    return new Map(rows.map((r) => [r.slot_id, Number(r.remaining_ms)]));
  }
}
