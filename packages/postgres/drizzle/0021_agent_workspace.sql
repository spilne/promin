-- Workspaces: what is needed to rebuild a lost sandbox, and the output
-- of every finished tool call, so that a replayed call does not run twice.
CREATE TABLE IF NOT EXISTS "agent_workspace" (
  "id" text PRIMARY KEY,
  "image" text NOT NULL,
  "base_commit" text NOT NULL,
  "epoch" bigint NOT NULL DEFAULT 0,
  "checkpoint" text,
  "files" jsonb NOT NULL DEFAULT '[]'::jsonb,
  "inflight" text,
  "created_at" timestamp with time zone NOT NULL DEFAULT now(),
  "updated_at" timestamp with time zone NOT NULL DEFAULT now()
);
--> statement-breakpoint
CREATE TABLE IF NOT EXISTS "agent_workspace_call" (
  "workspace_id" text NOT NULL REFERENCES "agent_workspace" ("id") ON DELETE CASCADE,
  "call_id" text NOT NULL,
  "output" text NOT NULL,
  "created_at" timestamp with time zone NOT NULL DEFAULT now(),
  PRIMARY KEY ("workspace_id", "call_id")
);
