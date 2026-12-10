-- A worker's registration carries the incarnation of its process start, so
-- a register retried after the worker retired cannot mark it active again;
-- and gc reaps retired rows through their own index instead of a COALESCE
-- no index can serve.
ALTER TABLE "wf_worker_registry" ADD COLUMN IF NOT EXISTS "incarnation" text;
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "wf_worker_registry_retired_idx" ON "wf_worker_registry" USING btree ("retired_at") WHERE "wf_worker_registry"."status" = 'retired';
