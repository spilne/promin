ALTER TABLE "wf_schedule_ticks" ADD COLUMN "incarnation" text;
ALTER TABLE "wf_schedule_ticks" ADD COLUMN "schedule_name" text;
ALTER TABLE "wf_schedule_ticks" ADD COLUMN "metadata" jsonb;

UPDATE "wf_schedule_ticks" AS ticks
SET "incarnation" = schedules."incarnation"
FROM "wf_schedules" AS schedules
WHERE ticks."schedule_id" = schedules."id"
  AND ticks."incarnation" IS NULL;

DELETE FROM "wf_schedule_ticks" WHERE "incarnation" IS NULL;

DELETE FROM "wf_schedule_ticks" AS older
USING "wf_schedule_ticks" AS newer
WHERE older.ctid < newer.ctid
  AND older."schedule_id" = newer."schedule_id"
  AND older."incarnation" = newer."incarnation"
  AND older."tick_number" = newer."tick_number";

ALTER TABLE "wf_schedule_ticks" ALTER COLUMN "incarnation" SET NOT NULL;

CREATE UNIQUE INDEX "wf_schedule_ticks_identity_idx"
  ON "wf_schedule_ticks" ("schedule_id", "incarnation", "tick_number");
CREATE INDEX "wf_schedule_ticks_recent_idx"
  ON "wf_schedule_ticks" ("schedule_id", "fired_at" DESC);
