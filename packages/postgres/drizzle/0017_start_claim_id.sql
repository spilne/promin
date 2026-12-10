-- A retried claim call finds the starts an earlier call with its claim id
-- took by equality on an indexed column, not by a LIKE prefix scan over
-- every claimed row's token.
ALTER TABLE "wf_workflow_starts" ADD COLUMN IF NOT EXISTS "claim_id" text;
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "wf_workflow_starts_claim_id_idx" ON "wf_workflow_starts" USING btree ("claim_id") WHERE "wf_workflow_starts"."status" = 'claimed';
