// ---------------------------------------------------------------------------
// PostgresCapacityStore — runs the @promin/agent capacityStoreTestSuite
// against a real PG container, plus what only matters when several
// replicas share the table: expiry on the database clock and rotatingLLM
// instances coordinating through it.
// ---------------------------------------------------------------------------

import { afterEach, beforeAll, describe, expect, it } from "bun:test";
import { LLMHttpError, rotatingLLM, type LLMProvider } from "@promin/agent";
import { capacityStoreTestSuite } from "@promin/agent/testing";
import { migrate } from "../../migrate.ts";
import { PostgresCapacityStore } from "../capacity-store.ts";
import { PostgresTestContainer } from "../../test-utils.ts";

const pg = new PostgresTestContainer();

beforeAll(async () => {
  await pg.start();
  await migrate(pg.db);
}, 60_000);

afterEach(async () => {
  await pg.sql`TRUNCATE agent_llm_capacity`;
});

/** Let `ms` pass for every cooldown: expiry runs on the database clock. */
async function advance(ms: number): Promise<void> {
  await pg.sql`UPDATE agent_llm_capacity SET cooldown_until = cooldown_until - ${ms}`;
}

capacityStoreTestSuite(() => ({
  store: new PostgresCapacityStore({ db: pg.db, pool: "keys" }),
  advance,
  peer: () => new PostgresCapacityStore({ db: pg.db, pool: "keys" }),
  otherPool: () => new PostgresCapacityStore({ db: pg.db, pool: "other-keys" }),
  toleranceMs: 5_000,
}));

describe("PostgresCapacityStore — Postgres-specific", () => {
  it("stamps the cooldown on the database clock", async () => {
    const store = new PostgresCapacityStore({ db: pg.db });
    const [{ before }] = (await pg.sql`
      SELECT (extract(epoch from clock_timestamp()) * 1000)::bigint AS before
    `) as unknown as Array<{ before: string }>;
    await store.markExhausted({ slotId: "slot-0", cooldownMs: 30_000 });
    const [{ after }] = (await pg.sql`
      SELECT (extract(epoch from clock_timestamp()) * 1000)::bigint AS after
    `) as unknown as Array<{ after: string }>;
    const [row] = (await pg.sql`
      SELECT cooldown_until FROM agent_llm_capacity WHERE slot_id = 'slot-0'
    `) as unknown as Array<{ cooldown_until: string }>;
    expect(Number(row!.cooldown_until)).toBeGreaterThanOrEqual(Number(before) + 30_000);
    expect(Number(row!.cooldown_until)).toBeLessThanOrEqual(Number(after) + 30_000);
  });

  it("a 429 on one replica's rotatingLLM steers another replica off that key", async () => {
    const replicaOne = scripted();
    const replicaTwo = scripted();
    const llmOne = rotatingLLM(replicaOne.slots, {
      strategy: "round-robin",
      capacityStore: new PostgresCapacityStore({ db: pg.db, pool: "openai" }),
    });
    const llmTwo = rotatingLLM(replicaTwo.slots, {
      strategy: "round-robin",
      capacityStore: new PostgresCapacityStore({ db: pg.db, pool: "openai" }),
    });

    replicaOne.rateLimitNext(0);
    await llmOne.chat({ messages: [{ role: "user", content: "hi" }] });
    await llmTwo.chat({ messages: [{ role: "user", content: "hi" }] });

    expect(replicaTwo.calls).toEqual([1]);
  });
});

/** Two scripted key slots that record which one answered. */
function scripted(): { slots: LLMProvider[]; calls: number[]; rateLimitNext(i: number): void } {
  const calls: number[] = [];
  let failing: number | undefined;
  const slots = [0, 1].map(
    (i): LLMProvider => ({
      chat: async () => {
        if (failing === i) {
          failing = undefined;
          throw new LLMHttpError({
            status: 429,
            provider: "openai",
            body: "",
            retryAfterMs: 60_000,
          });
        }
        calls.push(i);
        return { content: `slot ${i}`, finishReason: "stop" };
      },
    }),
  );
  return {
    slots,
    calls,
    rateLimitNext: (i) => {
      failing = i;
    },
  };
}
