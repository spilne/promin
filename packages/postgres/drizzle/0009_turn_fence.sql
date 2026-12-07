-- Fencing for agent thread turns.
--
-- Every lease granted on a thread carries an epoch drawn from one sequence,
-- so it is greater than the epoch of any lease granted before, on any thread,
-- and survives the lease row (which is deleted on release). A thread keeps
-- the highest epoch that wrote its transcript; a turn whose lease was taken
-- over carries a lower one and its transcript writes are refused.
CREATE SEQUENCE IF NOT EXISTS agent_thread_lease_epoch_seq AS bigint;
--> statement-breakpoint
ALTER TABLE agent_thread_lease
  ADD COLUMN IF NOT EXISTS epoch bigint NOT NULL DEFAULT 0;
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS agent_thread_lease_lease_idx ON agent_thread_lease (lease_id);
--> statement-breakpoint
ALTER TABLE agent_thread
  ADD COLUMN IF NOT EXISTS turn_epoch bigint NOT NULL DEFAULT 0;
