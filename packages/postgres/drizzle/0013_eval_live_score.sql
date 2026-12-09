CREATE TABLE "eval_live_score" (
  "score_id" text NOT NULL,
  "namespace_id" text NOT NULL,
  "agent_id" text NOT NULL,
  "agent_version" text,
  "run_id" text NOT NULL,
  "thread_id" text,
  "resource_id" text,
  "scorer_id" text NOT NULL,
  "value" double precision NOT NULL,
  "threshold" double precision,
  "passed" boolean,
  "reason" text,
  "label" text,
  "metadata" jsonb,
  "sampled_at" bigint NOT NULL,
  CONSTRAINT "eval_live_score_pkey" PRIMARY KEY ("score_id")
);

CREATE INDEX "eval_live_score_ns_agent_sampled_idx"
  ON "eval_live_score" ("namespace_id", "agent_id", "sampled_at");
CREATE INDEX "eval_live_score_sampled_idx"
  ON "eval_live_score" ("sampled_at");
