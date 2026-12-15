-- A step reset invalidates earlier queue tasks even if cleanup is interrupted.
ALTER TABLE "wf_workflows" ADD COLUMN IF NOT EXISTS "step_generations" jsonb;
