// ---------------------------------------------------------------------------
// RedisCapacityStore — runs the @promin/agent capacityStoreTestSuite
// against a real Redis container, plus the Redis-specific parts: cooldowns
// on the server clock, the pool key's own expiry, and rotatingLLM
// replicas coordinating through one pool.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { LLMHttpError, rotatingLLM, type LLMProvider } from "@promin/agent";
import { capacityStoreTestSuite } from "@promin/agent/testing";
import { RedisCapacityStore } from "../redis-capacity-store.ts";
import { redisDescribe, uniquePrefix } from "../../tests/redis-test-utils.ts";

/** Lower every cooldown end in `key` by `ms`: expiry runs on the server clock. */
const ADVANCE_LUA = `
local entries = redis.call('ZRANGE', KEYS[1], 0, -1)
for _, member in ipairs(entries) do
  redis.call('ZINCRBY', KEYS[1], -tonumber(ARGV[1]), member)
end
return #entries
`;

redisDescribe("RedisCapacityStore", (ctx) => {
  capacityStoreTestSuite(() => {
    const redis = ctx.client();
    const prefix = uniquePrefix("capacity");
    const store = new RedisCapacityStore({ redis, prefix, pool: "keys" });
    return {
      store,
      advance: async (ms) => {
        await redis.eval(ADVANCE_LUA, 1, store.key, ms);
      },
      peer: () => new RedisCapacityStore({ redis: ctx.client(), prefix, pool: "keys" }),
      otherPool: () => new RedisCapacityStore({ redis, prefix, pool: "other-keys" }),
      toleranceMs: 5_000,
    };
  });

  describe("Redis-specific", () => {
    it("keeps a pool in one hash-tagged key that expires with its last cooldown", async () => {
      const redis = ctx.client();
      const store = new RedisCapacityStore({ redis, prefix: uniquePrefix("ttl"), pool: "openai" });
      expect(store.key).toEndWith(":capacity:{openai}");
      await store.markExhausted({ slotId: "slot-0", cooldownMs: 30_000 });
      await store.markExhausted({ slotId: "slot-1", cooldownMs: 90_000 });
      const ttl = Number(await redis.eval("return redis.call('PTTL', KEYS[1])", 1, store.key));
      expect(ttl).toBeGreaterThan(80_000);
      expect(ttl).toBeLessThanOrEqual(90_000);
    });

    it("a 429 on one replica's rotatingLLM steers another replica off that key", async () => {
      const prefix = uniquePrefix("rotate");
      const replicaOne = scripted();
      const replicaTwo = scripted();
      const llmOne = rotatingLLM(replicaOne.slots, {
        strategy: "round-robin",
        capacityStore: new RedisCapacityStore({ redis: ctx.client(), prefix, pool: "openai" }),
      });
      const llmTwo = rotatingLLM(replicaTwo.slots, {
        strategy: "round-robin",
        capacityStore: new RedisCapacityStore({ redis: ctx.client(), prefix, pool: "openai" }),
      });

      replicaOne.rateLimitNext(0);
      await llmOne.chat({ messages: [{ role: "user", content: "hi" }] });
      await llmTwo.chat({ messages: [{ role: "user", content: "hi" }] });

      expect(replicaTwo.calls).toEqual([1]);
    });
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
