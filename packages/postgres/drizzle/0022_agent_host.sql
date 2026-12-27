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
  "started_by" text,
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
--> statement-breakpoint
-- What an agent has to deal with. Whoever holds a thread's lease works through
-- its rows in order. A row of kind 'stop' ends what came before it.
CREATE TABLE IF NOT EXISTS "agent_inbox" (
  "namespace_id" text NOT NULL,
  "id" text NOT NULL,
  "seq" bigint GENERATED ALWAYS AS IDENTITY,
  "thread_id" text NOT NULL,
  "kind" text NOT NULL,
  "payload" jsonb NOT NULL,
  "state" jsonb,
  "attempts" integer NOT NULL DEFAULT 0,
  "held" boolean NOT NULL DEFAULT false,
  "received_at" timestamp with time zone NOT NULL DEFAULT now(),
  "done_at" timestamp with time zone,
  PRIMARY KEY ("namespace_id", "id")
);
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "agent_inbox_open_idx" ON "agent_inbox" ("namespace_id", "thread_id", "seq") WHERE "done_at" IS NULL;
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "agent_inbox_thread_idx" ON "agent_inbox" ("namespace_id", "thread_id", "seq");
--> statement-breakpoint
-- What people taught an agent, for its later conversations.
CREATE TABLE IF NOT EXISTS "agent_lesson" (
  "namespace_id" text NOT NULL,
  "id" text NOT NULL,
  "text" text NOT NULL,
  "thread_id" text NOT NULL,
  "created_at" timestamp with time zone NOT NULL DEFAULT now(),
  PRIMARY KEY ("namespace_id", "id")
);
--> statement-breakpoint
CREATE INDEX IF NOT EXISTS "agent_lesson_search_idx" ON "agent_lesson" USING gin (to_tsvector('english', "text"));
