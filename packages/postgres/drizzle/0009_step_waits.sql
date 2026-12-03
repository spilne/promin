-- Every wait of a journaled step parked on several at once (its parallel
-- branches each parked). The step's own wait columns keep the one with the
-- earliest deadline; the signal scanner matches a delivered signal against
-- these too. Idempotent, so an upgraded database and a fresh one agree.
ALTER TABLE wf_workflow_steps ADD COLUMN IF NOT EXISTS waits jsonb;
