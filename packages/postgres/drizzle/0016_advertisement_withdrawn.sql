-- Known workflows: a withdrawn or expired advertisement is kept (marked
-- withdrawn) for the known-workflow retention, so the server accepts runs
-- of a workflow while no worker is online (scale to zero).
ALTER TABLE "wf_workflow_advertisements" ADD COLUMN IF NOT EXISTS "withdrawn_at" timestamp with time zone;
