-- When a failed item is tried again, and how the turn of an item ended: an
-- attempt after that only tells people.
ALTER TABLE "agent_inbox" ADD COLUMN IF NOT EXISTS "available_at" timestamp with time zone NOT NULL DEFAULT now();
--> statement-breakpoint
ALTER TABLE "agent_inbox" ADD COLUMN IF NOT EXISTS "outcome" jsonb;
