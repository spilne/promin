-- Files of a conversation. Their bytes are blobs, listed in "chunks".
CREATE TABLE IF NOT EXISTS "agent_file" (
  "namespace_id" text NOT NULL,
  "thread_id" text NOT NULL,
  "name" text NOT NULL,
  "media_type" text NOT NULL,
  "size" bigint NOT NULL,
  "chunks" jsonb NOT NULL,
  "created_at" timestamp with time zone NOT NULL DEFAULT now(),
  PRIMARY KEY ("namespace_id", "thread_id", "name")
);
--> statement-breakpoint
-- Background jobs that conversations started. While a job runs, "cost_usd" is
-- the most it may cost; "claimable_at" is when another worker may take it.
CREATE TABLE IF NOT EXISTS "agent_job" (
  "id" text PRIMARY KEY,
  "seq" bigint GENERATED ALWAYS AS IDENTITY,
  "namespace_id" text NOT NULL,
  "thread_id" text NOT NULL,
  "kind" text NOT NULL,
  "title" text NOT NULL,
  "input" jsonb NOT NULL,
  "status" text NOT NULL DEFAULT 'queued',
  "epoch" bigint NOT NULL DEFAULT 0,
  "attempts" integer NOT NULL DEFAULT 0,
  "state" jsonb,
  "result" text,
  "cost_usd" double precision NOT NULL DEFAULT 0,
  "cancel_requested" boolean NOT NULL DEFAULT false,
  "reported" boolean NOT NULL DEFAULT false,
  "claimable_at" timestamp with time zone NOT NULL DEFAULT now(),
  "created_at" timestamp with time zone NOT NULL DEFAULT now(),
  "finished_at" timestamp with time zone
);
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "agent_job_thread_idx" ON "agent_job" ("namespace_id", "thread_id", "seq");
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "agent_job_open_idx" ON "agent_job" ("seq") WHERE "status" IN ('queued', 'running');
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "agent_job_unreported_idx" ON "agent_job" ("seq")
  WHERE NOT "reported" AND "status" NOT IN ('queued', 'running');
