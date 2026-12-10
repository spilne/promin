-- Start-queue fairness: a start's namespace and whether its run is already
-- in flight (a wake-up), and a generated lane column (version, namespace)
-- with the index claim skip-scans: continuations first, then round-robin
-- across a workflow's namespaces. Adding the stored column rewrites
-- wf_workflow_starts once (ACCESS EXCLUSIVE); old writers need no change.
ALTER TABLE "wf_workflow_starts" ADD COLUMN IF NOT EXISTS "namespace" text DEFAULT '' NOT NULL;
--> statement-breakpoint
ALTER TABLE "wf_workflow_starts" ADD COLUMN IF NOT EXISTS "continuation" boolean DEFAULT false NOT NULL;
--> statement-breakpoint
ALTER TABLE "wf_workflow_starts" ADD COLUMN IF NOT EXISTS "lane" text GENERATED ALWAYS AS (coalesce('=' || version, '~') || chr(31) || namespace) STORED;
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "wf_workflow_starts_lane_idx" ON "wf_workflow_starts" USING btree ("workflow_name", "lane", "continuation" DESC, "enqueued_at", "id") WHERE "wf_workflow_starts"."status" = 'pending';
