-- Poison starts: how many times a start was claimed without completing and
-- why its last claim ended. A start claimed too often is parked
-- (status 'parked') instead of being handed out again.
ALTER TABLE "wf_workflow_starts" ADD COLUMN IF NOT EXISTS "claim_count" integer NOT NULL DEFAULT 0;
--> statement-breakpoint
ALTER TABLE "wf_workflow_starts" ADD COLUMN IF NOT EXISTS "last_error" text;
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "wf_workflow_starts_parked_idx" ON "wf_workflow_starts" USING btree ("enqueued_at") WHERE "wf_workflow_starts"."status" = 'parked';
