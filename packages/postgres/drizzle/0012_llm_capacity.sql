-- Shared cooldowns for rotatingLLM slots (PostgresCapacityStore).
--
-- cooldown_until is a millisecond epoch on the database clock: replicas
-- send a duration and the server adds it to its own time, so no replica's
-- clock decides when a slot is usable again.
CREATE TABLE IF NOT EXISTS "agent_llm_capacity" (
  "pool" text NOT NULL,
  "slot_id" text NOT NULL,
  "cooldown_until" bigint NOT NULL,
  CONSTRAINT "agent_llm_capacity_pkey" PRIMARY KEY ("pool", "slot_id")
);
