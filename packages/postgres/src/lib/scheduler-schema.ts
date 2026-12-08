// ---------------------------------------------------------------------------
// Drizzle schema for durable scheduler
// ---------------------------------------------------------------------------

import {
  pgTable,
  text,
  integer,
  boolean,
  jsonb,
  timestamp,
  index,
  uniqueIndex,
  bigint,
} from "drizzle-orm/pg-core";

export const durableSchedules = pgTable(
  "wf_schedules",
  {
    id: text("id").primaryKey(),
    namespace: text("namespace"),
    name: text("name"),
    cron: text("cron"),
    rrule: text("rrule"),
    intervalMs: bigint("interval_ms", { mode: "number" }),
    timezone: text("timezone").notNull().default("UTC"),
    maxCatchUp: integer("max_catch_up").notNull().default(0),
    jitterMs: integer("jitter_ms").notNull().default(0),
    enabled: boolean("enabled").notNull().default(true),
    startAt: timestamp("start_at", { withTimezone: true }),
    endAt: timestamp("end_at", { withTimezone: true }),
    metadata: jsonb("metadata"),
    /** Stable actor/effective references assigned to unattended ticks. */
    securityContext: jsonb("security_context"),
    lastFiredAt: timestamp("last_fired_at", { withTimezone: true }),
    nextRun: timestamp("next_run", { withTimezone: true }),
    tickCount: bigint("tick_count", { mode: "number" }).notNull().default(0),
    /** Token of this incarnation of the id: set on insert, kept by updates. */
    incarnation: text("incarnation").notNull(),
    /** Last failure to fire, cleared by the next fire that goes through. */
    lastError: text("last_error"),
    lastErrorAt: timestamp("last_error_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    index("wf_schedules_enabled_idx").on(t.enabled),
    index("wf_schedules_due_idx").on(t.namespace, t.nextRun),
  ],
);

/**
 * Leader leases (`PgLeaderLeaseStore`). `holder` is null once released;
 * `epoch` is the fencing token and only ever increases.
 */
export const leaderLeases = pgTable("wf_leader_leases", {
  leaseKey: text("lease_key").primaryKey(),
  holder: text("holder"),
  epoch: bigint("epoch", { mode: "number" }).notNull(),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
});

export const durableScheduleTicks = pgTable(
  "wf_schedule_ticks",
  {
    scheduleId: text("schedule_id")
      .notNull()
      .references(() => durableSchedules.id, { onDelete: "cascade" }),
    incarnation: text("incarnation").notNull(),
    scheduleName: text("schedule_name"),
    scheduledAt: timestamp("scheduled_at", { withTimezone: true }).notNull(),
    firedAt: timestamp("fired_at", { withTimezone: true }).notNull().defaultNow(),
    catchUp: boolean("catch_up").notNull().default(false),
    tickNumber: bigint("tick_number", { mode: "number" }).notNull().default(0),
    metadata: jsonb("metadata"),
  },
  (t) => [
    uniqueIndex("wf_schedule_ticks_identity_idx").on(t.scheduleId, t.incarnation, t.tickNumber),
    index("wf_schedule_ticks_schedule_idx").on(t.scheduleId),
    index("wf_schedule_ticks_recent_idx").on(t.scheduleId, t.firedAt.desc()),
  ],
);
