// ---------------------------------------------------------------------------
// RedisCapacityStore — `CapacityStore` on one sorted set per pool:
//
//   <prefix>:capacity:{<pool>}  — ZSET, member = slot id,
//                                  score = cooldown end (ms, Redis server clock)
//
// Every replica of a `rotatingLLM` pool shares the set, so a 429 one
// replica hits puts that API key in cooldown for all of them. Both the
// mark and the read are one Lua script that takes the time from `TIME`
// on the Redis server: replicas send a duration and never compare their
// own clocks. The mark keeps the later end (a shorter cooldown never
// shrinks a longer one), drops ended entries, and sets the key's expiry
// to the latest end so an idle pool's key disappears on its own.
//
// One key per pool, so a pool lives in one cluster slot (Cluster safe).
// ---------------------------------------------------------------------------

import type { CapacityStore } from "@promin/agent";
import type { RedisStoreClient } from "../redis-client.ts";

const NOW_MS_LUA = `
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
`;

/** KEYS: [set]  ARGV: [slot_id, cooldown_ms] */
const MARK_LUA = `${NOW_MS_LUA}
local untilMs = now + tonumber(ARGV[2])
local current = redis.call('ZSCORE', KEYS[1], ARGV[1])
if (not current) or tonumber(current) < untilMs then
  redis.call('ZADD', KEYS[1], untilMs, ARGV[1])
end
redis.call('ZREMRANGEBYSCORE', KEYS[1], '-inf', now)
local last = redis.call('ZRANGE', KEYS[1], -1, -1, 'WITHSCORES')
if last[2] then
  redis.call('PEXPIREAT', KEYS[1], math.ceil(tonumber(last[2])))
end
return 1
`;

/**
 * KEYS: [set]
 * Returns a flat list: slot id, remaining ms, slot id, remaining ms, ...
 */
const READ_LUA = `${NOW_MS_LUA}
local entries = redis.call('ZRANGEBYSCORE', KEYS[1], '(' .. now, '+inf', 'WITHSCORES')
local out = {}
for i = 1, #entries, 2 do
  out[#out + 1] = entries[i]
  out[#out + 1] = tostring(math.ceil(tonumber(entries[i + 1]) - now))
end
return out
`;

export interface RedisCapacityStoreConfig {
  redis: RedisStoreClient;
  /**
   * Namespace for the slot ids, so several rotating pools (one per
   * provider or model, say) can share one Redis without their default
   * `slot-<n>` ids colliding. Every replica of one pool uses the same
   * value. Default: `"default"`.
   */
  pool?: string;
  /** Key prefix. Default: `"agent"`. */
  prefix?: string;
}

export class RedisCapacityStore implements CapacityStore {
  private readonly redis: RedisStoreClient;
  /** The pool's sorted set. */
  readonly key: string;

  constructor(config: RedisCapacityStoreConfig) {
    this.redis = config.redis;
    this.key = `${config.prefix ?? "agent"}:capacity:{${config.pool ?? "default"}}`;
  }

  async markExhausted(params: { slotId: string; cooldownMs: number }): Promise<void> {
    const cooldownMs = Math.ceil(params.cooldownMs);
    if (!(cooldownMs > 0)) return;
    await this.redis.eval(MARK_LUA, 1, this.key, params.slotId, cooldownMs);
  }

  async getExhausted(): Promise<ReadonlyMap<string, number>> {
    const flat = (await this.redis.eval(READ_LUA, 1, this.key)) as string[];
    const out = new Map<string, number>();
    for (let i = 0; i + 1 < flat.length; i += 2) out.set(flat[i]!, Number(flat[i + 1]));
    return out;
  }
}
