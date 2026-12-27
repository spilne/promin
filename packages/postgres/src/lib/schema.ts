// ---------------------------------------------------------------------------
// Drizzle schema for durable workflow storage
// ---------------------------------------------------------------------------

import {
  pgTable,
  text,
  integer,
  smallint,
  jsonb,
  timestamp,
  bigint,
  bigserial,
  boolean,
  doublePrecision,
  index,
  uniqueIndex,
  unique,
  primaryKey,
  foreignKey,
  check,
  customType,
} from "drizzle-orm/pg-core";
import { sql } from "drizzle-orm";
import { createLookupTable, type LookupBinding } from "./lookup-table.ts";
import type { RunPrincipalRef, RunSecurityContext } from "@promin/workflow";
import {
  WorkflowStatusIds,
  StepStatusIds,
  StepTypeIds,
  AttemptTypeIds,
} from "./workflow-lookups.ts";

// ---------------------------------------------------------------------------
// Lookup tables
// ---------------------------------------------------------------------------

export const workflowStatusTable = createLookupTable("wf_workflow_status");
export const stepStatusTable = createLookupTable("wf_step_status");
export const stepTypeTable = createLookupTable("wf_step_type");
export const attemptTypeTable = createLookupTable("wf_attempt_type");

// ---------------------------------------------------------------------------
// Lookup bindings — for seeding and validation
// ---------------------------------------------------------------------------

export const LOOKUP_BINDINGS: LookupBinding[] = [
  { lookup: WorkflowStatusIds, table: workflowStatusTable },
  { lookup: StepStatusIds, table: stepStatusTable },
  { lookup: StepTypeIds, table: stepTypeTable },
  { lookup: AttemptTypeIds, table: attemptTypeTable },
];

// ---------------------------------------------------------------------------
// Core tables
// ---------------------------------------------------------------------------

export const workflows = pgTable(
  "wf_workflows",
  {
    workflowId: text("workflow_id").primaryKey(),
    workflowName: text("workflow_name").notNull(),
    workflowType: text("workflow_type"),
    namespace: text("namespace"),
    // Stable actor/effective references only; roles and credentials never persist here.
    securityContext: jsonb("security_context"),
    version: text("version"),
    // Lineage: the parent run (child workflows) and what started this run.
    // `run_source` holds the small-int `RUN_SOURCE_CODES` value.
    parentWorkflowId: text("parent_workflow_id"),
    runSource: smallint("run_source"),
    runSourceId: text("run_source_id"),
    run: integer("run").notNull().default(1),
    statusId: integer("status_id").notNull().default(WorkflowStatusIds.id.pending),
    input: jsonb("input").notNull(),
    metadata: jsonb("metadata"),
    result: jsonb("result"),
    error: text("error"),
    // `_tag` of the error that failed the run; "WorkflowCancelledError"
    // for a cancelled run.
    errorTag: text("error_tag"),
    // What started the run's rollback: 'failure' or 'cancel'. `cancelWorkflow`
    // stores 'cancel', so only a really cancelled run can be reopened for a
    // cancel rollback (the tag alone proves nothing: a step can fail with it).
    compensationOrigin: text("compensation_origin"),
    // `saveStepProgress` records of the run's steps: `{ <step>: { run, phase,
    // attempt, at, nextAttemptAt?, holder? } }`. Null until a step reports.
    stepProgress: jsonb("step_progress"),
    stepGenerations: jsonb("step_generations").$type<Record<string, number>>(),
    // Structured reason attached when the workflow ended via a `.tripwire()`
    // step. Present only for `status_id = tripwire (6)`; null otherwise.
    tripwire: jsonb("tripwire"),
    // Per-call idempotency key — caller-supplied dedup token that resolves
    // to this workflow_id while unexpired. Lets auto-minted ids dedup
    // without the caller knowing them ahead of time.
    idempotencyKey: text("idempotency_key"),
    idempotencyExpiresAt: timestamp("idempotency_expires_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    startedAt: timestamp("started_at", { withTimezone: true }),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
    completedAt: timestamp("completed_at", { withTimezone: true }),
  },
  (t) => [
    index("wf_workflows_name_status_idx").on(t.workflowName, t.statusId),
    // Status filters (counts, dashboard metrics, status-filtered run lists)
    // with the recency sort `listWorkflows` applies: one index walk serves
    // both, instead of sorting every row of that status.
    index("wf_workflows_status_started_at_idx").on(t.statusId, t.startedAt.desc().nullsLast()),
    index("wf_workflows_status_completed_at_idx").on(t.statusId, t.completedAt.desc().nullsLast()),
    index("wf_workflows_type_idx").on(t.workflowType),
    // Default `listWorkflows` order, unscoped and namespace-scoped.
    index("wf_workflows_started_at_idx").on(t.startedAt.desc().nullsLast()),
    index("wf_workflows_namespace_started_at_idx").on(t.namespace, t.startedAt.desc().nullsLast()),
    // `purgeCompleted` scans terminal rows (completed, failed, tripwire).
    index("wf_workflows_purge_idx")
      .on(t.completedAt)
      .where(
        sql`${t.statusId} IN (${sql.raw(
          [
            WorkflowStatusIds.id.completed,
            WorkflowStatusIds.id.failed,
            WorkflowStatusIds.id.tripwire,
          ].join(", "),
        )})`,
      ),
    // The retention sweep pages ended runs oldest first by (completed_at, workflow_id).
    index("wf_workflows_retention_idx")
      .on(t.completedAt, t.workflowId)
      .where(
        sql`${t.statusId} IN (${sql.raw(
          [
            WorkflowStatusIds.id.completed,
            WorkflowStatusIds.id.failed,
            WorkflowStatusIds.id.tripwire,
          ].join(", "),
        )})`,
      ),
    index("wf_workflows_parent_idx")
      .on(t.parentWorkflowId)
      .where(sql`${t.parentWorkflowId} IS NOT NULL`),
    // Coordinator recovery (`listOrphanedRuns`): pending / running /
    // compensating runs in workflow-id order.
    index("wf_workflows_active_idx")
      .on(t.workflowId)
      .where(
        sql`${t.statusId} IN (${sql.raw(
          [
            WorkflowStatusIds.id.pending,
            WorkflowStatusIds.id.running,
            WorkflowStatusIds.id.compensating,
          ].join(", "),
        )})`,
      ),
    // Suspended runs in workflow-id order (`listUpdateWakeups`).
    index("wf_workflows_suspended_idx")
      .on(t.workflowId)
      .where(sql`${t.statusId} = ${sql.raw(String(WorkflowStatusIds.id.suspended))}`),
    // Cancelled runs whose cancel is not settled (`listOrphanedRuns`).
    index("wf_workflows_cancel_owed_idx")
      .on(t.workflowId)
      .where(
        sql`${t.statusId} = ${sql.raw(String(WorkflowStatusIds.id.failed))} AND ${t.compensationOrigin} = 'cancel'`,
      ),
    index("wf_workflows_run_source_idx")
      .on(t.runSource, t.runSourceId)
      .where(sql`${t.runSource} IS NOT NULL`),
    uniqueIndex("wf_workflows_idempotency_key_idx")
      .on(sql`COALESCE(${t.namespace}, '')`, t.workflowName, t.idempotencyKey)
      .where(sql`${t.idempotencyKey} IS NOT NULL`),
  ],
);

export const workflowRuns = pgTable(
  "wf_workflow_runs",
  {
    workflowId: text("workflow_id")
      .notNull()
      .references(() => workflows.workflowId, { onDelete: "cascade" }),
    run: integer("run").notNull(),
    statusId: integer("status_id").notNull(),
    result: jsonb("result"),
    error: text("error"),
    // Tripwire reason preserved from the archived run. Null unless the
    // archived run ended via .tripwire().
    tripwire: jsonb("tripwire"),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    startedAt: timestamp("started_at", { withTimezone: true }),
    completedAt: timestamp("completed_at", { withTimezone: true }),
  },
  (t) => [primaryKey({ columns: [t.workflowId, t.run] })],
);

export const workflowSteps = pgTable(
  "wf_workflow_steps",
  {
    workflowId: text("workflow_id")
      .notNull()
      .references(() => workflows.workflowId, { onDelete: "cascade" }),
    stepName: text("step_name").notNull(),
    run: integer("run").notNull().default(1),
    statusId: integer("status_id").notNull().default(StepStatusIds.id.pending),
    stepTypeId: integer("step_type_id").notNull().default(StepTypeIds.id.single),
    dependsOn: jsonb("depends_on").$type<string[]>().notNull().default([]),
    result: jsonb("result"),
    error: text("error"),
    // `_tag` of the error that failed the step.
    errorTag: text("error_tag"),
    startedAt: timestamp("started_at", { withTimezone: true }),
    completedAt: timestamp("completed_at", { withTimezone: true }),
    durationMs: bigint("duration_ms", { mode: "number" }),
    attempt: integer("attempt").notNull().default(0),
    wakeAt: timestamp("wake_at", { withTimezone: true }),
    signalName: text("signal_name"),
    signalTimeoutAt: timestamp("signal_timeout_at", { withTimezone: true }),
    // JSON Schema snapshot the suspend point waited on. Written by
    // `ctx.validatedSignal` / `ctx.approval` from `sig.schema.jsonSchema`;
    // read by the server's signal-delivery path to validate inbound
    // payloads before calling `deliverSignal`. Null for plain
    // `ctx.signal()` callers (pass-through, no validation).
    signalJsonSchema: jsonb("signal_json_schema"),
    // Step-kind-specific audit data (e.g. `.match()` writes the chosen
    // case). Opaque JSON; queryable with `metadata->>'<key>'`. Null for
    // steps that don't produce audit data.
    metadata: jsonb("metadata"),
    // Compensation ledger: the step's rollback ran (`compensated`) or
    // failed (`compensation_failed`), with its error and when. Null until
    // the run rolls this step back; `resetSteps` clears it.
    compensationStatus: text("compensation_status"),
    compensationError: text("compensation_error"),
    compensatedAt: timestamp("compensated_at", { withTimezone: true }),
  },
  (t) => [
    primaryKey({ columns: [t.workflowId, t.stepName, t.run] }),
    check(
      "wf_workflow_steps_compensation_status_check",
      sql`${t.compensationStatus} IN ('compensated', 'compensation_failed')`,
    ),
    // Sleep scanner (`listDueTimers`): sleeping steps by wake time.
    index("wf_workflow_steps_wake_at_idx")
      .on(t.wakeAt)
      .where(sql`${t.statusId} = ${sql.raw(String(StepStatusIds.id.sleeping))}`),
    // Sleep scanner (`listDueTimers`): signal waits by their timeout.
    index("wf_workflow_steps_signal_timeout_idx")
      .on(t.signalTimeoutAt)
      .where(
        sql`${t.statusId} = ${sql.raw(String(StepStatusIds.id.waiting_for_signal))} AND ${t.signalTimeoutAt} IS NOT NULL`,
      ),
    // Sleep scanner keyset walks (`listDueTimers`): due steps in
    // (workflow_id, step_name) order, so a page stops at its limit.
    index("wf_workflow_steps_sleep_keyset_idx")
      .on(t.workflowId, t.stepName, t.wakeAt, t.run)
      .where(sql`${t.statusId} = ${sql.raw(String(StepStatusIds.id.sleeping))}`),
    index("wf_workflow_steps_signal_timeout_keyset_idx")
      .on(t.workflowId, t.stepName, t.signalTimeoutAt, t.run)
      .where(
        sql`${t.statusId} = ${sql.raw(String(StepStatusIds.id.waiting_for_signal))} AND ${t.signalTimeoutAt} IS NOT NULL`,
      ),
    // Signal scanner (`listSignalWakeups`): waiting steps, joined to
    // delivered signals on (workflow_id, signal_name).
    index("wf_workflow_steps_waiting_signal_idx")
      .on(t.workflowId, t.signalName)
      .where(sql`${t.statusId} = ${sql.raw(String(StepStatusIds.id.waiting_for_signal))}`),
  ],
);

export const workflowStepTasks = pgTable(
  "wf_workflow_step_tasks",
  {
    workflowId: text("workflow_id").notNull(),
    stepName: text("step_name").notNull(),
    run: integer("run").notNull().default(1),
    taskIndex: integer("task_index").notNull(),
    statusId: integer("status_id").notNull().default(StepStatusIds.id.pending),
    input: jsonb("input"),
    result: jsonb("result"),
    error: text("error"),
    startedAt: timestamp("started_at", { withTimezone: true }),
    completedAt: timestamp("completed_at", { withTimezone: true }),
    attempt: integer("attempt").notNull().default(0),
  },
  (t) => [primaryKey({ columns: [t.workflowId, t.stepName, t.run, t.taskIndex] })],
);

export const workflowSignals = pgTable(
  "wf_workflow_signals",
  {
    workflowId: text("workflow_id")
      .notNull()
      .references(() => workflows.workflowId, { onDelete: "cascade" }),
    signalName: text("signal_name").notNull(),
    payload: jsonb("payload").notNull(),
    deliveredAt: timestamp("delivered_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [uniqueIndex("wf_signals_workflow_signal_idx").on(t.workflowId, t.signalName)],
);

export const workflowLocks = pgTable("wf_workflow_locks", {
  workflowId: text("workflow_id").primaryKey(),
  lockedAt: timestamp("locked_at", { withTimezone: true }).notNull().defaultNow(),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
  lockedBy: text("locked_by"),
  /** The acquire attempt that took the lock: a repeat of it gets the lock back. */
  attemptId: text("attempt_id"),
  /**
   * Monotonic fence token. Bumped on every successful `tryLock`, carried by
   * subsequent mutating calls, validated against this row before the write
   * commits. Lets a new holder safely take over after the previous one's
   * lock expired without risk of the stale holder committing late writes.
   */
  fenceToken: bigserial("fence_token", { mode: "number" }).notNull(),
});

/**
 * SQL of `wf_step_queue.lane`: namespace, concurrency scope/key/limit and
 * group fields and fairness key, each marked so NULL and '' differ. Tasks of
 * one lane are indistinguishable to claim's admission checks. Keep in sync
 * with `drizzle/0003_claim_lanes.sql` (the drift test compares the shape).
 */
export const STEP_QUEUE_LANE_SQL =
  `coalesce('=' || namespace, '~') || chr(31) || coalesce('=' || concurrency_scope, '~') || chr(31) || ` +
  `coalesce('=' || concurrency_key, '~') || chr(31) || coalesce('=' || concurrency_limit::text, '~') || chr(31) || ` +
  `coalesce('=' || group_name, '~') || chr(31) || coalesce('=' || group_max_concurrent::text, '~') || chr(31) || ` +
  `coalesce('=' || group_max_starts::text, '~') || chr(31) || coalesce('=' || group_window_ms::text, '~') || chr(31) || ` +
  `coalesce('=' || fairness_key, '~')`;

/**
 * SQL of `wf_workflow_starts.lane`: the start's version and namespace,
 * never NULL, so one workflow's (version, namespace) lanes are distinct
 * values of one column. Keep in sync with `drizzle/0018_start_lanes.sql`.
 */
export const WORKFLOW_START_LANE_SQL = `coalesce('=' || version, '~') || chr(31) || namespace`;

export const stepQueue = pgTable(
  "wf_step_queue",
  {
    id: bigserial("id", { mode: "number" }).primaryKey(),
    workflowId: text("workflow_id").notNull(),
    stepName: text("step_name").notNull(),
    namespace: text("namespace"),
    // Capabilities this task requires (empty = any worker). Workers claim
    // tasks where `needs <@ capabilities`. Replaces the old `queue` column.
    needs: text("needs").array().notNull().default([]),
    priority: integer("priority").notNull().default(5),
    input: jsonb("input"),
    // Results of the step's declared dependencies only, and their order
    // (the first is the step's `prev`).
    deps: jsonb("deps"),
    dependsOn: text("depends_on").array().notNull().default([]),
    // The definition's per-attempt timeout, enforced by the worker.
    timeoutMs: integer("timeout_ms"),
    // The runner's attempt number, forwarded on enqueue.
    attempt: integer("attempt").notNull().default(1),
    // Claims not given back with release(); requeueStuck dead-letters a
    // task once this reaches the queue's maxDeliveries.
    deliveries: integer("deliveries").notNull().default(0),
    // The workflow run the task belongs to; a settled task of an earlier
    // run is never taken as the current run's outcome.
    run: integer("run").notNull().default(1),
    // When the coordinator took the settled outcome (consume). Until then
    // the task keeps its (workflow_id, step_name) slot.
    consumedAt: timestamp("consumed_at", { withTimezone: true }),
    status: text("status").notNull().default("pending"),
    result: jsonb("result"),
    error: text("error"),
    errorTag: text("error_tag"),
    // Step audit metadata reported with the outcome, for the step row.
    stepMetadata: jsonb("step_metadata"),
    durationMs: bigint("duration_ms", { mode: "number" }),
    claimedBy: text("claimed_by"),
    claimedAt: timestamp("claimed_at", { withTimezone: true }),
    claimToken: text("claim_token"),
    heartbeatAt: timestamp("heartbeat_at", { withTimezone: true }),
    // The latest progress details a heartbeat carried; kept across requeues
    // so the next delivery of the task can resume from them.
    heartbeatDetails: jsonb("heartbeat_details"),
    completedAt: timestamp("completed_at", { withTimezone: true }),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    version: text("version"),
    // Search-attribute payload — parity with wf_workflows.metadata. Never
    // read by the platform for control flow; consumer-namespaced. No GIN
    // index added speculatively; lift to one when a query path becomes hot.
    metadata: jsonb("metadata"),
    // Per-task concurrency keys — caps how many tasks with the same
    // `(concurrency_scope, concurrency_key)` can be `running` at once.
    // `concurrency_limit` is the cap; null on any of the three disables
    // enforcement for this task.
    concurrencyKey: text("concurrency_key"),
    concurrencyScope: text("concurrency_scope"),
    concurrencyLimit: integer("concurrency_limit"),
    // Named rate-limit / concurrency group (see StepGroupOption): at most
    // `group_max_concurrent` of the group running and `group_max_starts`
    // claims per `group_window_ms`, across workers; `fairness_key`
    // interleaves keys of the group round-robin on claim. All null = no group.
    groupName: text("group_name"),
    groupMaxConcurrent: integer("group_max_concurrent"),
    groupMaxStarts: integer("group_max_starts"),
    groupWindowMs: integer("group_window_ms"),
    fairnessKey: text("fairness_key"),
    // The columns claim's admission pre-checks and fair ranking read, joined
    // (see STEP_QUEUE_LANE_SQL). Generated, so every writer keeps it current.
    lane: text("lane").generatedAlwaysAs(sql.raw(STEP_QUEUE_LANE_SQL)),
  },
  (t) => [
    index("wf_step_queue_dequeue_idx").on(t.status, t.priority, t.createdAt),
    index("wf_step_queue_workflow_idx").on(t.workflowId),
    index("wf_step_queue_namespace_idx").on(t.namespace),
    // Partial unique index — enqueue dedupes on (workflow_id, step_name)
    // while a prior task is unconsumed (pending, running, or settled and
    // not yet consumed). Consumed rows stay outside the predicate so step
    // retries and fresh runs enqueue new tasks.
    uniqueIndex("wf_step_queue_active_uniq")
      .on(t.workflowId, t.stepName)
      .where(sql`${t.consumedAt} IS NULL`),
    // GIN index powers `needs <@ capabilities` subset filter on claim.
    // Partial on status='pending' — claim only reads pending rows.
    index("wf_step_queue_needs_idx")
      .using("gin", t.needs)
      .where(sql`${t.status} = 'pending'`),
    // Hot path for the concurrency-count subquery during claim.
    index("wf_step_queue_concurrency_running_idx")
      .on(t.concurrencyScope, t.concurrencyKey)
      .where(sql`${t.status} = 'running' AND ${t.concurrencyKey} IS NOT NULL`),
    // Group usage during claim: a group's running tasks and recent starts.
    index("wf_step_queue_group_started_idx")
      .on(t.groupName, t.claimedAt)
      .where(sql`${t.groupName} IS NOT NULL`),
    // Claim order: walking this index in order lets the claim stop after
    // `limit` matching rows instead of sorting every pending task.
    index("wf_step_queue_pending_order_idx")
      .on(t.priority.desc(), t.createdAt.asc(), t.id.asc())
      .where(sql`${t.status} = 'pending'`),
    // Claim's lane probe: the pending rows of one lane in claim order, and
    // the distinct lanes by a skip scan over the leading column.
    index("wf_step_queue_lane_idx")
      .on(t.lane, t.priority.desc(), t.createdAt.asc(), t.id.asc())
      .where(sql`${t.status} = 'pending'`),
    // "Is any pending task in a group?" without walking the pending rows.
    index("wf_step_queue_pending_group_idx")
      .on(t.groupName)
      .where(sql`${t.status} = 'pending' AND ${t.groupName} IS NOT NULL`),
    // requeueStuck({ mode: "worker" }) — a dead worker's running tasks.
    index("wf_step_queue_running_claimed_by_idx")
      .on(t.claimedBy)
      .where(sql`${t.status} = 'running'`),
    // purge() — terminal tasks by completion time.
    index("wf_step_queue_terminal_completed_idx")
      .on(t.completedAt)
      .where(sql`${t.status} IN ('completed', 'failed')`),
  ],
);

export const stepAttempts = pgTable(
  "wf_step_attempts",
  {
    workflowId: text("workflow_id").notNull(),
    stepName: text("step_name").notNull(),
    run: integer("run").notNull().default(1),
    attempt: integer("attempt").notNull(),
    attemptTypeId: integer("attempt_type_id").notNull(),
    statusId: integer("status_id").notNull(),
    result: jsonb("result"),
    error: text("error"),
    durationMs: bigint("duration_ms", { mode: "number" }),
    startedAt: timestamp("started_at", { withTimezone: true }).notNull(),
    completedAt: timestamp("completed_at", { withTimezone: true }).notNull(),
    executorId: text("executor_id"),
  },
  (t) => [
    primaryKey({ columns: [t.workflowId, t.stepName, t.run, t.attempt, t.attemptTypeId] }),
    index("wf_step_attempts_workflow_idx").on(t.workflowId),
  ],
);

// Activity journal for .journaled() steps — one row per ctx.activity /
// ctx.sleep / ctx.signal invocation. stepType/phase/wakeAt support
// durable sleep and signal suspension alongside completed activity entries.
export const activityJournal = pgTable(
  "wf_activity_journal",
  {
    workflowId: text("workflow_id").notNull(),
    stepName: text("step_name").notNull(),
    activityIndex: integer("activity_index").notNull(),
    // `branch_path` is the position of this entry inside a `ctx.parallel`
    // tree. `""` means "at top-level in the body" — the default, matching
    // every pre-parallel workflow. Parallel branches encode as `"0"`,
    // `"1.0"`, `"2.3"` for nested structure. Included in the PK so
    // concurrent branches at the same `activity_index` don't collide.
    branchPath: text("branch_path").notNull().default(""),
    activityName: text("activity_name").notNull(),
    stepType: text("step_type").notNull().default("activity"),
    phase: text("phase").notNull().default("completed"),
    // Canonicalized-+-hashed fingerprint of the activity input, opt-in via
    // `ActivityOptions.payloadHash` or pipeline-level `payloadHash: true`.
    // NULL when hashing was never requested.
    payloadHash: text("payload_hash"),
    wakeAt: timestamp("wake_at", { withTimezone: true }),
    exit: jsonb("exit"),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    primaryKey({ columns: [t.workflowId, t.stepName, t.activityIndex, t.branchPath] }),
    foreignKey({
      name: "wf_activity_journal_workflow_id_fkey",
      columns: [t.workflowId],
      foreignColumns: [workflows.workflowId],
    }).onDelete("cascade"),
    // Mirrors `JOURNAL_STEP_TYPES` in @promin/workflow.
    check(
      "wf_activity_journal_step_type_check",
      sql`${t.stepType} IN ('activity', 'sleep', 'signal', 'compensation', 'child')`,
    ),
    // Sleep scanner hot path — pending sleeps whose wake time has passed.
    index("wf_activity_journal_due_sleeps_idx")
      .on(t.wakeAt)
      .where(sql`${t.stepType} = 'sleep' AND ${t.phase} = 'pending'`),
    // Signal delivery lookup by (workflow, step, signal name).
    index("wf_activity_journal_pending_signals_idx")
      .on(t.workflowId, t.stepName, t.activityName)
      .where(sql`${t.stepType} = 'signal' AND ${t.phase} = 'pending'`),
  ],
);

// ---------------------------------------------------------------------------
// Workflow definition registry — stores serialized WorkflowDAG entries
// so coordinators can resolve definitions from a shared store.
// ---------------------------------------------------------------------------

export const workflowRegistry = pgTable(
  "wf_workflow_registry",
  {
    name: text("name").notNull(),
    version: text("version").notNull(),
    dagJson: jsonb("dag_json").notNull(),
    idempotency: jsonb("idempotency"),
    // Lifecycle status — `inactive` (registered but not the chosen one),
    // `active` (current target for `findActive(name)`), `archived`
    // (rolled-back / drained). Partial unique index enforces
    // at-most-one-active per name.
    status: text("status").notNull().default("inactive"),
    activeAt: timestamp("active_at", { withTimezone: true }),
    archivedAt: timestamp("archived_at", { withTimezone: true }),
    contentHash: text("content_hash"),
    registeredAt: timestamp("registered_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    primaryKey({ columns: [t.name, t.version] }),
    index("wf_workflow_registry_name_idx").on(t.name),
    uniqueIndex("wf_workflow_registry_active_uniq")
      .on(t.name)
      .where(sql`${t.status} = 'active'`),
    uniqueIndex("wf_workflow_registry_content_hash_uniq")
      .on(t.name, t.contentHash)
      .where(sql`${t.contentHash} IS NOT NULL`),
  ],
);

// ---------------------------------------------------------------------------
// Workflows authored as JSON (`WorkflowSchema`) in a visual editor: one
// mutable draft per name, fenced by `revision`, plus immutable published
// versions whose compiled workflows the version registry above serves.
// Timestamps are millisecond epochs (BIGINT), as in the SQLite store.
// ---------------------------------------------------------------------------

export const workflowSchemaDraft = pgTable("wf_workflow_schema_draft", {
  name: text("name").primaryKey(),
  schema: jsonb("schema").$type<Record<string, unknown>>().notNull(),
  revision: integer("revision").notNull(),
  createdAt: bigint("created_at", { mode: "number" }).notNull(),
  updatedAt: bigint("updated_at", { mode: "number" }).notNull(),
});

export const workflowSchemaVersion = pgTable(
  "wf_workflow_schema_version",
  {
    name: text("name").notNull(),
    version: text("version").notNull(),
    sequence: integer("sequence").notNull(),
    schema: jsonb("schema").$type<Record<string, unknown>>().notNull(),
    contentHash: text("content_hash").notNull(),
    publishedAt: bigint("published_at", { mode: "number" }).notNull(),
  },
  (t) => [
    primaryKey({ columns: [t.name, t.version] }),
    uniqueIndex("wf_workflow_schema_version_sequence_uniq").on(t.name, t.sequence),
  ],
);

// ---------------------------------------------------------------------------
// Worker registry — persisted view of active workers across the fleet so a
// horizontally-scaled Zorya (or any other observer) sees the same worker
// set from every instance. Workers heartbeat into the same table; readers
// (ops dashboards, capability-based dispatchers) query it. InMemory version
// stays available for single-process deployments.
// ---------------------------------------------------------------------------

export const workerRegistry = pgTable(
  "wf_worker_registry",
  {
    workerId: text("worker_id").primaryKey(),
    status: text("status").notNull().default("active"), // active | draining | dead | retired
    capabilities: text("capabilities").array().notNull().default([]),
    concurrency: integer("concurrency").notNull().default(1),
    metadata: jsonb("metadata"),
    startedAt: timestamp("started_at", { withTimezone: true }).notNull().defaultNow(),
    lastHeartbeatAt: timestamp("last_heartbeat_at", { withTimezone: true }).notNull().defaultNow(),
    // Set by deregister() on a graceful stop; the row is kept for the
    // retention window, then reaped by gc(). NULL for non-retired rows.
    retiredAt: timestamp("retired_at", { withTimezone: true }),
    // The registration's incarnation (one per worker process start): a
    // late register of a retired incarnation is ignored.
    incarnation: text("incarnation"),
  },
  (t) => [
    // Hot path: detectDead scans stale heartbeats among non-dead rows.
    index("wf_worker_registry_heartbeat_idx").on(t.lastHeartbeatAt),
    // gc's reap of retired rows.
    index("wf_worker_registry_retired_idx")
      .on(t.retiredAt)
      .where(sql`${t.status} = 'retired'`),
    // Capability-aware lookups ('which workers can do summarize?').
    index("wf_worker_registry_caps_idx").using("gin", t.capabilities),
    // Status-filtered list() queries.
    index("wf_worker_registry_status_idx").on(t.status),
  ],
);

// ---------------------------------------------------------------------------
// Namespace registry — the authoritative list of namespaces, with lifecycle
// status and a capability policy (PostgresNamespaceRegistry).
// ---------------------------------------------------------------------------

export const namespaceRegistry = pgTable(
  "wf_namespace_registry",
  {
    id: text("id").primaryKey(),
    displayName: text("display_name").notNull(),
    description: text("description"),
    status: text("status").notNull().default("active"), // active | archived
    capabilities: jsonb("capabilities")
      .notNull()
      .default(sql`'{}'::jsonb`),
    metadata: jsonb("metadata")
      .notNull()
      .default(sql`'{}'::jsonb`),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    check("wf_namespace_registry_status_check", sql`${t.status} IN ('active', 'archived')`),
    // Status-filtered list() queries, ordered by id.
    index("wf_namespace_registry_status_idx").on(t.status, t.id),
  ],
);

// ---------------------------------------------------------------------------
// Workflow advertisements — workers publish their workflow definitions
// (name, version, DAG steps, optional sample input) on connect.
// Postgres-backed so multi-replica deployments share one catalog;
// readers populate dashboards + dispatch lookups via `distinct()`.
// ---------------------------------------------------------------------------

export const workflowAdvertisements = pgTable(
  "wf_workflow_advertisements",
  {
    workerId: text("worker_id").notNull(),
    workflowName: text("workflow_name").notNull(),
    // Nullable version is part of the conceptual key; we expose it via a
    // partial unique index pair below (the row PK is a composite).
    version: text("version"),
    // JSON payload of the AdvertisedWorkflow.steps array — kept as jsonb
    // for flexible querying and forward-compat (steps gain new fields).
    steps: jsonb("steps").notNull(),
    sampleInput: jsonb("sample_input"),
    advertisedAt: timestamp("advertised_at", { withTimezone: true }).notNull().defaultNow(),
    // Set when the worker withdrew the advertisement or it expired: out of
    // the live views, still a known workflow for the retention.
    withdrawnAt: timestamp("withdrawn_at", { withTimezone: true }),
  },
  (t) => [
    // Composite uniqueness: a worker can advertise one (name, version)
    // pair at a time. Two indexes because Postgres treats NULL as
    // distinct in unique constraints — we want NULL versions to also
    // dedupe per (worker, name).
    uniqueIndex("wf_workflow_advertisements_worker_name_version_idx")
      .on(t.workerId, t.workflowName, t.version)
      .where(sql`${t.version} IS NOT NULL`),
    uniqueIndex("wf_workflow_advertisements_worker_name_nullver_idx")
      .on(t.workerId, t.workflowName)
      .where(sql`${t.version} IS NULL`),
    // Dashboard's "show every workflow" + dispatch's "find by name"
    // both pivot on (workflow_name, version).
    index("wf_workflow_advertisements_workflow_idx").on(t.workflowName, t.version),
  ],
);

// ---------------------------------------------------------------------------
// Workflow start queue — pending start-workflow requests that a worker
// must claim. Used by the queued / split deployment shape: dashboard
// triggers create the storage row + push a start onto this queue;
// workflow-mode workers poll, claim, and execute. Postgres-backed for
// multi-replica deployments where the dashboard server doesn't run
// workflows in-process.
// ---------------------------------------------------------------------------

export const workflowStarts = pgTable(
  "wf_workflow_starts",
  {
    id: text("id").primaryKey(),
    workflowId: text("workflow_id").notNull(),
    workflowName: text("workflow_name").notNull(),
    version: text("version"),
    metadata: jsonb("metadata"),
    enqueuedAt: timestamp("enqueued_at", { withTimezone: true }).notNull().defaultNow(),
    // A released start (`release({ delayMs })`) is not claimable before
    // this time. NULL means claimable now.
    availableAt: timestamp("available_at", { withTimezone: true }),
    claimedAt: timestamp("claimed_at", { withTimezone: true }),
    claimedBy: text("claimed_by"),
    // Fencing token of the current claim. `heartbeat` and `complete` only
    // act when they carry it, so a claimant whose claim went stale can't
    // touch the start another worker now owns.
    claimToken: text("claim_token"),
    // The claim call's id, when it sent one: a retried call finds the
    // starts the earlier one took by it.
    claimId: text("claim_id"),
    // Last proof of life from the claimant (set on claim, refreshed by
    // `heartbeat`). A claim whose heartbeat is older than `reclaimAfterMs`
    // goes back to pending.
    heartbeatAt: timestamp("heartbeat_at", { withTimezone: true }),
    // Enqueued again while claimed: completing the claim puts the start
    // back to pending instead of deleting it.
    requeued: boolean("requeued").notNull().default(false),
    // Claims that did not complete. Released with an error, a start backs
    // off by it; at the queue's `maxClaims` it is parked.
    claimCount: integer("claim_count").notNull().default(0),
    // Why the last claim ended without completing.
    lastError: text("last_error"),
    // status: 'pending' (waiting for a worker) | 'claimed' (in flight) |
    // 'parked' (claimed `maxClaims` times; never handed out again).
    // Completion deletes the row to keep the queue tight.
    status: text("status").notNull().default("pending"),
    // The run's namespace ('' = none): claims round-robin across a
    // workflow's namespaces.
    namespace: text("namespace").notNull().default(""),
    // The run is already in flight (a wake-up): claimed before new triggers.
    continuation: boolean("continuation").notNull().default(false),
    // (version, namespace) as one non-null value (see
    // WORKFLOW_START_LANE_SQL), so claim can skip-scan a workflow's lanes.
    lane: text("lane").generatedAlwaysAs(sql.raw(WORKFLOW_START_LANE_SQL)),
  },
  (t) => [
    // One record per run: enqueue of a run already queued is a no-op.
    uniqueIndex("wf_workflow_starts_workflow_id_key").on(t.workflowId),
    // Claim's lane reads: a workflow's lanes by a skip scan, and one lane's
    // claimable starts of each kind oldest first.
    index("wf_workflow_starts_lane_idx")
      .on(t.workflowName, t.lane, t.continuation.desc(), t.enqueuedAt.asc(), t.id.asc())
      .where(sql`${t.status} = 'pending'`),
    // Hot path: workers claim by (workflow_name, enqueued_at) over the
    // pending partition only. Partial index keeps the scan tight even
    // when the queue accumulates inflight + completed history.
    index("wf_workflow_starts_pending_idx")
      .on(t.workflowName, t.enqueuedAt)
      .where(sql`${t.status} = 'pending'`),
    // Claims across several workflow names: pending starts oldest first, so
    // `ORDER BY enqueued_at LIMIT n` stops after n matches instead of
    // sorting every pending row of those names.
    index("wf_workflow_starts_pending_enqueued_idx")
      .on(t.enqueuedAt)
      .where(sql`${t.status} = 'pending'`),
    // Stale-claim sweeper: claims whose last heartbeat is past the
    // reclaim window.
    index("wf_workflow_starts_heartbeat_idx")
      .on(t.heartbeatAt)
      .where(sql`${t.status} = 'claimed'`),
    // A retried claim call: the starts claimed under its claim id.
    index("wf_workflow_starts_claim_id_idx")
      .on(t.claimId)
      .where(sql`${t.status} = 'claimed'`),
    // Parked starts, for the maintenance sweep that fails their runs.
    index("wf_workflow_starts_parked_idx")
      .on(t.enqueuedAt)
      .where(sql`${t.status} = 'parked'`),
  ],
);

// ---------------------------------------------------------------------------
// State machine tables
// ---------------------------------------------------------------------------

export const machines = pgTable(
  "sm_machines",
  {
    id: text("id").primaryKey(),
    name: text("name").notNull(),
    machineType: text("machine_type"),
    namespace: text("namespace"),
    current: text("current_state").notNull(),
    context: jsonb("context").notNull(),
    version: text("version"),
    metadata: jsonb("metadata"),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
    /** Committed transition count; `transition` compares and bumps it. */
    revision: integer("revision").notNull().default(0),
  },
  (t) => [
    index("sm_machines_name_idx").on(t.name),
    index("sm_machines_current_idx").on(t.current),
    index("sm_machines_type_idx").on(t.machineType),
    index("sm_machines_namespace_idx").on(t.namespace),
  ],
);

export const machineEvents = pgTable(
  "sm_machine_events",
  {
    id: bigserial("id", { mode: "number" }).primaryKey(),
    machineId: text("machine_id")
      .notNull()
      .references(() => machines.id, { onDelete: "cascade" }),
    event: text("event").notNull(),
    fromState: text("from_state").notNull(),
    toState: text("to_state").notNull(),
    context: jsonb("context").notNull(),
    eventData: jsonb("event_data"),
    metadata: jsonb("metadata"),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [index("sm_machine_events_machine_idx").on(t.machineId)],
);

/**
 * Lease rows for `PgStateMachineStorage.tryLock`. A row is held while
 * `expires_at` is in the future (server clock); an expired row is taken
 * over by the next `tryLock`.
 */
export const machineLocks = pgTable("sm_machine_locks", {
  machineId: text("machine_id").primaryKey(),
  lockedBy: text("locked_by").notNull(),
  expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
});

// ---------------------------------------------------------------------------
// Public-bearer signal tokens — authorization sidecar for deliverSignal.
//
// A signal token grants one-shot delivery rights to a public completer for
// a specific (workflow_id, signal_name). The completion route validates
// the bearer, then calls `storage.deliverSignal({ workflowId, signalName,
// payload })` to resume the workflow through the existing signal mechanic —
// no new suspend semantics.
// ---------------------------------------------------------------------------

export const signalTokens = pgTable(
  "wf_signal_tokens",
  {
    tokenId: text("token_id").primaryKey(),
    workflowId: text("workflow_id").notNull(),
    signalName: text("signal_name").notNull(),
    bearer: text("bearer").notNull(),
    tags: text("tags")
      .array()
      .notNull()
      .default(sql`'{}'::text[]`),
    idempotencyKey: text("idempotency_key"),
    expiresAt: timestamp("expires_at", { withTimezone: true }).notNull(),
    completedAt: timestamp("completed_at", { withTimezone: true }),
    completedValue: jsonb("completed_value"),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    foreignKey({
      name: "wf_signal_tokens_workflow_id_fkey",
      columns: [t.workflowId],
      foreignColumns: [workflows.workflowId],
    }).onDelete("cascade"),
    uniqueIndex("wf_signal_tokens_idempotency_key_idx")
      .on(t.workflowId, t.idempotencyKey)
      .where(sql`${t.idempotencyKey} IS NOT NULL`),
    index("wf_signal_tokens_workflow_idx").on(t.workflowId),
    index("wf_signal_tokens_expired_idx")
      .on(t.expiresAt)
      .where(sql`${t.completedAt} IS NULL`),
    index("wf_signal_tokens_tags_gin_idx").using("gin", t.tags),
  ],
);

// ---------------------------------------------------------------------------
// Generic typed streams — bidirectional append-only channels per workflow.
// Output (workflow → subscribers) and input (subscribers → workflow) share
// this table; direction is convention at the API layer.
// ---------------------------------------------------------------------------

export const workflowStreams = pgTable(
  "wf_streams",
  {
    workflowId: text("workflow_id").notNull(),
    streamId: text("stream_id").notNull(),
    chunkIndex: integer("chunk_index").notNull(),
    payload: jsonb("payload").notNull(),
    appendedBy: text("appended_by").notNull().default("workflow"),
    appendedAt: timestamp("appended_at", { withTimezone: true }).notNull().defaultNow(),
    // The appender's id for the chunk: a repeated append answers this row.
    chunkId: text("chunk_id"),
  },
  (t) => [
    primaryKey({ columns: [t.workflowId, t.streamId, t.chunkIndex] }),
    uniqueIndex("wf_streams_chunk_id_idx")
      .on(t.workflowId, t.streamId, t.chunkId)
      .where(sql`${t.chunkId} IS NOT NULL`),
    foreignKey({
      name: "wf_streams_workflow_id_fkey",
      columns: [t.workflowId],
      foreignColumns: [workflows.workflowId],
    }).onDelete("cascade"),
  ],
);

// ---------------------------------------------------------------------------
// Versioned registry — the one store behind agents, roles, skills, DAGs and
// prompt fragments (`PostgresVersionedRegistry`). Rows are keyed by `kind`.
//
// registry_head: one row per (kind, id) — the active version, the id's kill
// switch, and the next per-id sequence number.
// registry_version: one row per immutable version. `body` is the kind's
// JSON body, `body_hash` its canonical hash (identical bodies reuse a
// version), `facets` the strings `list` filters on, `seq` the per-id order
// (latest = highest seq; never a timestamp). Removed versions stay as
// tombstones and heads are never deleted, so a label or a sequence number
// is never bound to another body. `id` is `COLLATE "C"` (byte order, the
// order `list` pages in).
// ---------------------------------------------------------------------------

export const registryHead = pgTable(
  "registry_head",
  {
    kind: text("kind").notNull(),
    // COLLATE "C" in the migration: the primary key serves `list`'s id order.
    id: text("id").notNull(),
    /** NULL while the id has no live version; the head itself is never deleted. */
    activeVersion: text("active_version"),
    /** Earlier active versions, oldest first — removing the active one falls back here. */
    history: jsonb("history").notNull(),
    enabled: boolean("enabled").notNull(),
    nextSeq: integer("next_seq").notNull(),
  },
  (t) => [primaryKey({ columns: [t.kind, t.id] })],
);

export const registryVersion = pgTable(
  "registry_version",
  {
    kind: text("kind").notNull(),
    id: text("id").notNull(),
    version: text("version").notNull(),
    seq: integer("seq").notNull(),
    body: jsonb("body").notNull(),
    bodyHash: text("body_hash").notNull(),
    facets: jsonb("facets").notNull(),
    trust: text("trust").notNull(),
    source: text("source"),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
    /** A removed version is a tombstone: its label stays bound to its body. */
    removed: boolean("removed").notNull(),
  },
  (t) => [
    primaryKey({ columns: [t.kind, t.id, t.version] }),
    uniqueIndex("registry_version_seq_idx").on(t.kind, t.id, t.seq),
    // register() without a version reuses the version holding the same body.
    index("registry_version_hash_idx").on(t.kind, t.id, t.bodyHash),
    // list() filters: `facets @> [...]`.
    index("registry_version_facets_idx").using("gin", t.facets),
  ],
);

// ---------------------------------------------------------------------------
// Remote deployments — live remote Zorya deployments that self-registered
// to expose agents here (`PostgresRemoteDeploymentRegistry`). Heartbeats
// and expiry use the database clock so every replica agrees.
// ---------------------------------------------------------------------------

export const remoteDeployment = pgTable(
  "remote_deployment",
  {
    deploymentId: text("deployment_id").primaryKey(),
    endpoint: text("endpoint").notNull(),
    agents: jsonb("agents").notNull(),
    auth: jsonb("auth"),
    registeredAt: bigint("registered_at", { mode: "number" }).notNull(),
    lastHeartbeat: bigint("last_heartbeat", { mode: "number" }).notNull(),
    ttlMs: bigint("ttl_ms", { mode: "number" }).notNull(),
  },
  (t) => [index("remote_deployment_heartbeat_idx").on(t.lastHeartbeat)],
);

// ---------------------------------------------------------------------------
// Managed knowledge bases — a base row plus one row per source with its full
// text and ingestion state. Base ids are unique per namespace. The chunks
// themselves live in whatever retriever the host wires (in memory, rebuilt
// from these rows, or a pgvector table). Deleting a base deletes its sources
// in the same transaction.
//
// Sources double as the ingestion queue: `pending` rows wait for a worker,
// which claims one (`ingesting`, `claimed_by`, `claimed_at`) and records the
// outcome while it still holds the claim. `claimed_at` is stamped and
// compared on the database server's clock only.
// ---------------------------------------------------------------------------

export const knowledgeBase = pgTable(
  "knowledge_base",
  {
    namespaceId: text("namespace_id").notNull(),
    id: text("id").notNull(),
    description: text("description"),
    tags: jsonb("tags").$type<string[]>().notNull(),
    metadata: jsonb("metadata").$type<Record<string, unknown>>().notNull(),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
    updatedAt: bigint("updated_at", { mode: "number" }).notNull(),
  },
  (t) => [primaryKey({ columns: [t.namespaceId, t.id] })],
);

export const knowledgeBaseSource = pgTable(
  "knowledge_base_source",
  {
    namespaceId: text("namespace_id").notNull(),
    baseId: text("base_id").notNull(),
    sourceId: text("source_id").notNull(),
    title: text("title"),
    uri: text("uri"),
    mimeType: text("mime_type"),
    tags: jsonb("tags").$type<string[]>().notNull(),
    metadata: jsonb("metadata").$type<Record<string, unknown>>().notNull(),
    text: text("text").notNull(),
    status: text("status").$type<"pending" | "ingesting" | "ready" | "failed">().notNull(),
    error: text("error"),
    chunkCount: integer("chunk_count").notNull(),
    indexedVersion: text("indexed_version"),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
    updatedAt: bigint("updated_at", { mode: "number" }).notNull(),
    /** Worker holding the ingestion claim; set while `status` is `ingesting`. */
    claimedBy: text("claimed_by"),
    /** Database-server epoch ms of the claim. */
    claimedAt: bigint("claimed_at", { mode: "number" }),
  },
  (t) => [
    primaryKey({ columns: [t.namespaceId, t.baseId, t.sourceId] }),
    index("knowledge_base_source_queue_idx")
      .on(t.updatedAt)
      .where(sql`${t.status} IN ('pending', 'ingesting')`),
  ],
);

// ---------------------------------------------------------------------------
// Agent memory — three-scope cascade × four-tier model. Mirrors
// SqliteMemoryStore's 6 tables. Single-table-per-tier with a `scope`
// column keeps queries simple while supporting per-scope indexes.
// All timestamps are millisecond unix epochs (BIGINT) for clock-parity
// with the SQLite implementation, so the same conformance suite passes.
// ---------------------------------------------------------------------------

export const agentNamespace = pgTable("agent_namespace", {
  namespaceId: text("namespace_id").primaryKey(),
  staticRules: text("static_rules"),
  workingMemory: text("working_memory"),
  inheritFromParent: boolean("inherit_from_parent").notNull().default(true),
  metadata: jsonb("metadata"),
  createdAt: bigint("created_at", { mode: "number" }).notNull(),
  updatedAt: bigint("updated_at", { mode: "number" }).notNull(),
});

export const agentResource = pgTable(
  "agent_resource",
  {
    namespaceId: text("namespace_id").notNull(),
    resourceId: text("resource_id").notNull(),
    staticRules: text("static_rules"),
    workingMemory: text("working_memory"),
    inheritFromParent: boolean("inherit_from_parent").notNull().default(true),
    metadata: jsonb("metadata"),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
    updatedAt: bigint("updated_at", { mode: "number" }).notNull(),
  },
  (t) => [primaryKey({ columns: [t.namespaceId, t.resourceId] })],
);

export const agentThread = pgTable(
  "agent_thread",
  {
    namespaceId: text("namespace_id").notNull(),
    threadId: text("thread_id").notNull(),
    resourceId: text("resource_id"),
    title: text("title"),
    workingMemory: text("working_memory"),
    inheritFromParent: boolean("inherit_from_parent").notNull().default(true),
    metadata: jsonb("metadata"),
    archivedAt: bigint("archived_at", { mode: "number" }),
    /** Messages in the thread; kept by `appendMessages` (messages are never deleted one by one). */
    messageCount: integer("message_count").notNull().default(0),
    /** Time of the newest message, or of creation before the first one. */
    lastActiveAt: bigint("last_active_at", { mode: "number" }).notNull(),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
    updatedAt: bigint("updated_at", { mode: "number" }).notNull(),
    /** Highest turn-lease epoch that wrote the transcript; a lower one is refused. */
    turnEpoch: bigint("turn_epoch", { mode: "number" }).notNull().default(0),
  },
  (t) => [
    primaryKey({ columns: [t.namespaceId, t.threadId] }),
    index("agent_thread_resource_idx").on(t.namespaceId, t.resourceId),
    index("agent_thread_active_idx").on(t.namespaceId, t.lastActiveAt),
  ],
);

/** One edge of a resource's entity graph: subject -predicate-> object. */
export const agentRelation = pgTable(
  "agent_relation",
  {
    id: text("id").primaryKey(),
    namespaceId: text("namespace_id").notNull(),
    resourceId: text("resource_id").notNull(),
    subject: text("subject").notNull(),
    predicate: text("predicate").notNull(),
    object: text("object").notNull(),
    /** Normalized triple (`relationKey`); one relation per triple and resource. */
    relationKey: text("relation_key").notNull(),
    /** Provenance: 'operator' | 'user' | 'model'. */
    source: text("source").notNull(),
    confidence: doublePrecision("confidence").notNull().default(1),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
    /** Insertion order; breaks ties between relations with the same `createdAt`. */
    seq: bigserial("seq", { mode: "number" }).notNull(),
  },
  (t) => [uniqueIndex("agent_relation_key_idx").on(t.namespaceId, t.resourceId, t.relationKey)],
);

/** A user instruction the consolidator proposes as a standing rule; inert until approved. */
export const agentRuleProposal = pgTable(
  "agent_rule_proposal",
  {
    id: text("id").primaryKey(),
    namespaceId: text("namespace_id").notNull(),
    resourceId: text("resource_id").notNull(),
    proposalText: text("text").notNull(),
    /** Normalized text (`normalizeRuleText`); one proposal per text and resource. */
    textKey: text("text_key").notNull(),
    /** 'pending' | 'approved' | 'rejected'. */
    status: text("status").notNull().default("pending"),
    /** Distinct thread ids the instruction appeared in. */
    evidenceThreadIds: jsonb("evidence_thread_ids").$type<string[]>().notNull().default([]),
    firstSeenAt: bigint("first_seen_at", { mode: "number" }).notNull(),
    lastSeenAt: bigint("last_seen_at", { mode: "number" }).notNull(),
    /** Insertion order; breaks ties between proposals with the same `firstSeenAt`. */
    seq: bigserial("seq", { mode: "number" }).notNull(),
  },
  (t) => [uniqueIndex("agent_rule_proposal_key_idx").on(t.namespaceId, t.resourceId, t.textKey)],
);

export const agentFact = pgTable(
  "agent_fact",
  {
    id: text("id").primaryKey(),
    scope: text("scope").notNull(), // 'namespace' | 'resource' | 'thread'
    namespaceId: text("namespace_id").notNull(),
    resourceId: text("resource_id"),
    threadId: text("thread_id"),
    factText: text("text").notNull(),
    /** Provenance: 'operator' | 'user' | 'model'. */
    source: text("source").notNull(),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
    updatedAt: bigint("updated_at", { mode: "number" }).notNull(),
    /** When a newer fact replaced this one; null while current. */
    retiredAt: bigint("retired_at", { mode: "number" }),
    /** Id of the fact that replaced this one; null while current. */
    supersededBy: text("superseded_by"),
    /** 0..1: how sure the writer was; recall's importance for the fact. */
    confidence: doublePrecision("confidence").notNull().default(1),
    /** Insertion order; breaks ties between facts with the same `createdAt`. */
    seq: bigserial("seq", { mode: "number" }).notNull(),
  },
  (t) => [
    index("agent_fact_ns_idx").on(t.scope, t.namespaceId, t.createdAt),
    index("agent_fact_res_idx").on(t.scope, t.namespaceId, t.resourceId, t.createdAt),
    index("agent_fact_thr_idx").on(t.scope, t.namespaceId, t.threadId, t.createdAt),
  ],
);

export const agentEpisode = pgTable(
  "agent_episode",
  {
    id: text("id").primaryKey(),
    scope: text("scope").notNull(),
    namespaceId: text("namespace_id").notNull(),
    resourceId: text("resource_id"),
    threadId: text("thread_id"),
    summary: text("summary").notNull(),
    outcome: text("outcome"),
    salience: doublePrecision("salience").notNull().default(0.5),
    sourceThreadId: text("source_thread_id"),
    sourceMsgFromSeq: integer("source_msg_from_seq"),
    sourceMsgToSeq: integer("source_msg_to_seq"),
    occurredAt: bigint("occurred_at", { mode: "number" }).notNull(),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
    metadata: jsonb("metadata"),
    /** Insertion order; breaks ties between episodes with the same sort key. */
    seq: bigserial("seq", { mode: "number" }).notNull(),
  },
  (t) => [
    index("agent_episode_ns_idx").on(t.scope, t.namespaceId, t.salience),
    index("agent_episode_res_idx").on(t.scope, t.namespaceId, t.resourceId, t.salience),
    index("agent_episode_thr_idx").on(t.scope, t.namespaceId, t.threadId, t.createdAt),
  ],
);

// One row per consolidation run counted against a sliding-window rate
// limit (`MemoryStore.reserveConsolidation`). `reserved_at` is stamped by
// the database clock, so every replica counts the same window.
export const agentConsolidationReservation = pgTable(
  "agent_consolidation_reservation",
  {
    id: text("id").primaryKey(),
    namespaceId: text("namespace_id").notNull(),
    resourceId: text("resource_id").notNull(),
    kind: text("kind").notNull(),
    reservedAt: bigint("reserved_at", { mode: "number" }).notNull(),
  },
  (t) => [
    index("agent_consolidation_ns_idx").on(t.namespaceId, t.kind, t.reservedAt),
    index("agent_consolidation_res_idx").on(t.namespaceId, t.resourceId, t.kind, t.reservedAt),
  ],
);

export const agentMessage = pgTable(
  "agent_message",
  {
    namespaceId: text("namespace_id").notNull(),
    threadId: text("thread_id").notNull(),
    seq: integer("seq").notNull(),
    payload: jsonb("payload").notNull(),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
    /** Idempotency key of the append that stored the row (`appendMessages` opts). */
    appendKey: text("append_key"),
    /** Position of the row within its idempotent append. */
    appendIndex: integer("append_index"),
  },
  (t) => [
    primaryKey({ columns: [t.namespaceId, t.threadId, t.seq] }),
    uniqueIndex("agent_message_append_idx")
      .on(t.namespaceId, t.threadId, t.appendKey, t.appendIndex)
      .where(sql`${t.appendKey} IS NOT NULL`),
  ],
);

// ---------------------------------------------------------------------------
// Agent thread lease — coordination primitive that prevents two replicas
// from running a turn on the same (namespace, thread) concurrently. One
// row per leased thread; PK is the lease key. `expires_at` defines the
// failover window — a worker that crashes mid-turn loses its lease at
// that timestamp, after which any other worker can steal it.
// ---------------------------------------------------------------------------

export const agentThreadLease = pgTable(
  "agent_thread_lease",
  {
    namespaceId: text("namespace_id").notNull(),
    threadId: text("thread_id").notNull(),
    leaseId: text("lease_id").notNull(),
    ownerId: text("owner_id").notNull(),
    acquiredAt: bigint("acquired_at", { mode: "number" }).notNull(),
    expiresAt: bigint("expires_at", { mode: "number" }).notNull(),
    /** Fencing token from `agent_thread_lease_epoch_seq`; grows with every lease granted. */
    epoch: bigint("epoch", { mode: "number" }).notNull().default(0),
  },
  (t) => [
    primaryKey({ columns: [t.namespaceId, t.threadId] }),
    // Hot-path index for stealing expired leases on the next acquire.
    index("agent_thread_lease_expires_idx").on(t.expiresAt),
    // Renew and release address a lease by its id.
    index("agent_thread_lease_lease_idx").on(t.leaseId),
  ],
);

// ---------------------------------------------------------------------------
// Agent coding workspaces — what rebuilds a lost sandbox (image, commit,
// checkpoint blob) under the owner's fencing epoch, and the output of every
// finished tool call.
// ---------------------------------------------------------------------------

export const agentWorkspace = pgTable("agent_workspace", {
  id: text("id").primaryKey(),
  image: text("image").notNull(),
  baseCommit: text("base_commit").notNull(),
  epoch: bigint("epoch", { mode: "number" }).notNull().default(0),
  checkpoint: text("checkpoint"),
  files: jsonb("files").notNull().default([]),
  inflight: text("inflight"),
  createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  updatedAt: timestamp("updated_at", { withTimezone: true }).notNull().defaultNow(),
});

export const agentWorkspaceCall = pgTable(
  "agent_workspace_call",
  {
    workspaceId: text("workspace_id")
      .notNull()
      .references(() => agentWorkspace.id, { onDelete: "cascade" }),
    callId: text("call_id").notNull(),
    output: text("output").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [primaryKey({ columns: [t.workspaceId, t.callId] })],
);

// ---------------------------------------------------------------------------
// Files of a conversation (`PostgresAgentFileStore`; the bytes are blobs) and
// its background jobs (`PostgresAgentJobStore`). While a job runs, `cost_usd`
// is the most it may cost.
// ---------------------------------------------------------------------------

export const agentFile = pgTable(
  "agent_file",
  {
    namespaceId: text("namespace_id").notNull(),
    threadId: text("thread_id").notNull(),
    name: text("name").notNull(),
    mediaType: text("media_type").notNull(),
    size: bigint("size", { mode: "number" }).notNull(),
    chunks: jsonb("chunks").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [primaryKey({ columns: [t.namespaceId, t.threadId, t.name] })],
);

export const agentJob = pgTable(
  "agent_job",
  {
    id: text("id").primaryKey(),
    seq: bigint("seq", { mode: "number" }).generatedAlwaysAsIdentity(),
    namespaceId: text("namespace_id").notNull(),
    threadId: text("thread_id").notNull(),
    kind: text("kind").notNull(),
    title: text("title").notNull(),
    input: jsonb("input").notNull(),
    status: text("status").notNull().default("queued"),
    epoch: bigint("epoch", { mode: "number" }).notNull().default(0),
    attempts: integer("attempts").notNull().default(0),
    state: jsonb("state"),
    result: text("result"),
    costUsd: doublePrecision("cost_usd").notNull().default(0),
    cancelRequested: boolean("cancel_requested").notNull().default(false),
    startedBy: text("started_by"),
    reported: boolean("reported").notNull().default(false),
    claimableAt: timestamp("claimable_at", { withTimezone: true }).notNull().defaultNow(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
    finishedAt: timestamp("finished_at", { withTimezone: true }),
  },
  (t) => [
    index("agent_job_thread_idx").on(t.namespaceId, t.threadId, t.seq),
    index("agent_job_open_idx")
      .on(t.seq)
      .where(sql`${t.status} IN ('queued', 'running')`),
    index("agent_job_unreported_idx")
      .on(t.seq)
      .where(sql`NOT ${t.reported} AND ${t.status} NOT IN ('queued', 'running')`),
  ],
);

// ---------------------------------------------------------------------------
// Inbox of an agent (`PostgresAgentInbox`) and what people taught it
// (`PostgresLessonStore`). A row of kind `stop` is no work of its own.
// ---------------------------------------------------------------------------

export const agentInbox = pgTable(
  "agent_inbox",
  {
    namespaceId: text("namespace_id").notNull(),
    id: text("id").notNull(),
    seq: bigint("seq", { mode: "number" }).generatedAlwaysAsIdentity(),
    threadId: text("thread_id").notNull(),
    kind: text("kind").notNull(),
    payload: jsonb("payload").notNull(),
    state: jsonb("state"),
    attempts: integer("attempts").notNull().default(0),
    held: boolean("held").notNull().default(false),
    availableAt: timestamp("available_at", { withTimezone: true }).notNull().defaultNow(),
    outcome: jsonb("outcome"),
    receivedAt: timestamp("received_at", { withTimezone: true }).notNull().defaultNow(),
    doneAt: timestamp("done_at", { withTimezone: true }),
  },
  (t) => [
    primaryKey({ columns: [t.namespaceId, t.id] }),
    index("agent_inbox_open_idx")
      .on(t.namespaceId, t.threadId, t.seq)
      .where(sql`${t.doneAt} IS NULL`),
    index("agent_inbox_thread_idx").on(t.namespaceId, t.threadId, t.seq),
  ],
);

export const agentLesson = pgTable(
  "agent_lesson",
  {
    namespaceId: text("namespace_id").notNull(),
    id: text("id").notNull(),
    text: text("text").notNull(),
    threadId: text("thread_id").notNull(),
    createdAt: timestamp("created_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    primaryKey({ columns: [t.namespaceId, t.id] }),
    index("agent_lesson_search_idx").using("gin", sql`to_tsvector('english', ${t.text})`),
  ],
);

// ---------------------------------------------------------------------------
// LLM capacity cooldowns — `rotatingLLM` slots (API keys) in cooldown after
// a 429, shared by every replica. One row per (pool, slot); the end of the
// cooldown is a millisecond epoch on the database clock, written and
// compared only there.
// ---------------------------------------------------------------------------

export const agentLlmCapacity = pgTable(
  "agent_llm_capacity",
  {
    pool: text("pool").notNull(),
    slotId: text("slot_id").notNull(),
    cooldownUntil: bigint("cooldown_until", { mode: "number" }).notNull(),
  },
  (t) => [primaryKey({ columns: [t.pool, t.slotId] })],
);

// ---------------------------------------------------------------------------
// Agent pending approval — the durable index of tool-call approvals that
// thread turns are suspended on, keyed by tenant/agent/resource/thread/tool.
// The decision (status, decided_by, decided_at, reason) is recorded on the
// row. Times are millisecond epochs stamped by the database server's clock.
// ---------------------------------------------------------------------------

export const agentPendingApproval = pgTable(
  "agent_pending_approval",
  {
    namespaceId: text("namespace_id").notNull(),
    threadId: text("thread_id").notNull(),
    toolCallId: text("tool_call_id").notNull(),
    resourceId: text("resource_id"),
    agentId: text("agent_id"),
    workflowId: text("workflow_id").notNull(),
    toolName: text("tool_name").notNull(),
    input: jsonb("input"),
    // Nullable only for rows created before the approval-security migration.
    elevated: boolean("elevated"),
    requestContext: jsonb("request_context").$type<RunSecurityContext>(),
    requestedAt: bigint("requested_at", { mode: "number" }).notNull(),
    expiresAt: bigint("expires_at", { mode: "number" }),
    status: text("status").notNull(),
    decidedBy: text("decided_by"),
    decidedByPrincipal: jsonb("decided_by_principal").$type<RunPrincipalRef>(),
    decidedAt: bigint("decided_at", { mode: "number" }),
    reason: text("reason"),
    deliveredAt: bigint("delivered_at", { mode: "number" }),
  },
  (t) => [
    unique("agent_pending_approval_scope_key")
      .on(t.namespaceId, t.agentId, t.resourceId, t.threadId, t.toolCallId)
      .nullsNotDistinct(),
    index("agent_pending_approval_ns_status_idx").on(
      t.namespaceId,
      t.agentId,
      t.resourceId,
      t.status,
      t.requestedAt,
    ),
    index("agent_pending_approval_thread_status_idx").on(
      t.namespaceId,
      t.agentId,
      t.resourceId,
      t.threadId,
      t.status,
    ),
    index("agent_pending_approval_thread_open_idx").on(
      t.namespaceId,
      t.agentId,
      t.resourceId,
      t.threadId,
      t.deliveredAt,
    ),
  ],
);

// ---------------------------------------------------------------------------
// Usage ledger — what each committed agent turn spent, one row per turn
// (keyed by its workflow id), for thread and namespace budgets. Rows are
// stamped by the database clock; namespace windows compare against NOW().
// ---------------------------------------------------------------------------

export const agentUsageLedger = pgTable(
  "agent_usage_ledger",
  {
    namespaceId: text("namespace_id").notNull(),
    turnId: text("turn_id").notNull(),
    threadId: text("thread_id"),
    agentId: text("agent_id"),
    inputTokens: bigint("input_tokens", { mode: "number" }).notNull(),
    outputTokens: bigint("output_tokens", { mode: "number" }).notNull(),
    cacheReadTokens: bigint("cache_read_tokens", { mode: "number" }).notNull(),
    cacheWriteTokens: bigint("cache_write_tokens", { mode: "number" }).notNull(),
    costUsd: doublePrecision("cost_usd").notNull(),
    llmCalls: integer("llm_calls").notNull(),
    toolCalls: integer("tool_calls").notNull(),
    recordedAt: timestamp("recorded_at", { withTimezone: true }).notNull().defaultNow(),
  },
  (t) => [
    primaryKey({ columns: [t.namespaceId, t.turnId] }),
    index("agent_usage_ledger_window_idx").on(t.namespaceId, t.recordedAt),
    index("agent_usage_ledger_thread_idx").on(t.namespaceId, t.threadId),
  ],
);

// ---------------------------------------------------------------------------
// Secrets — scoped credential vault. Three scopes share one table; the
// kind column discriminates 'global' / 'namespace' / 'resource'. Values
// are stored encrypted (AES-256-GCM, scrypt-stretched passphrase). The
// PK lets the same key name coexist at different scopes.
//
// Scope null-coalescing convention:
//   global       — namespace_id = '', resource_id = ''
//   namespace    — namespace_id = <ns>, resource_id = ''
//   resource     — namespace_id = <ns>, resource_id = <res>
//
// Empty strings (not NULLs) so the PK + UNIQUE indexes treat them as
// regular values (PG NULLs aren't equal to themselves under UNIQUE,
// which would let duplicate global-scope rows slip in).
// ---------------------------------------------------------------------------

export const agentSecret = pgTable(
  "agent_secret",
  {
    scopeKind: text("scope_kind").notNull(), // 'global' | 'namespace' | 'resource'
    namespaceId: text("namespace_id").notNull().default(""),
    resourceId: text("resource_id").notNull().default(""),
    secretKey: text("secret_key").notNull(),
    /** Initialization vector (12 bytes hex). */
    iv: text("iv").notNull(),
    /** AES-GCM auth tag (16 bytes hex). */
    authTag: text("auth_tag").notNull(),
    /** Ciphertext (hex). */
    ciphertext: text("ciphertext").notNull(),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
    updatedAt: bigint("updated_at", { mode: "number" }).notNull(),
  },
  (t) => [
    primaryKey({ columns: [t.scopeKind, t.namespaceId, t.resourceId, t.secretKey] }),
    // Per-scope listing index — `list({ scope })` queries by the
    // (kind, ns, res) prefix, ordered however the caller wants.
    index("agent_secret_scope_idx").on(t.scopeKind, t.namespaceId, t.resourceId),
  ],
);

// ---------------------------------------------------------------------------
// Agent audit log — append-only record of elevated (cross-scope) tool
// calls. Every elevated tool must call `ctx.audit()` per invocation;
// each call lands here as an `intent` row before the action and an
// outcome row (`completed` / `failed`) after it.
//
// `recorded_at` is owned by the database clock (server-side NOW()), not
// the caller — an audit trail must not be back-datable by a skewed or
// hostile client. Stored as epoch-ms BIGINT for parity with the rest of
// the agent tables. `agent_id` / `target` / `meta` are nullable: a tool
// can run outside a recipe, and action detail is tool-defined.
// ---------------------------------------------------------------------------

export const agentAuditLog = pgTable(
  "agent_audit_log",
  {
    id: bigserial("id", { mode: "number" }).primaryKey(),
    namespaceId: text("namespace_id").notNull(),
    resourceId: text("resource_id").notNull(),
    /** Recipe id of the agent the tool ran under, when known. */
    agentId: text("agent_id"),
    toolName: text("tool_name").notNull(),
    action: text("action").notNull(),
    /** Optional target of the action — an id, a path, a scope key. */
    target: text("target"),
    /** Optional structured detail, tool-defined. */
    meta: jsonb("meta"),
    /** Model tool-call id; links an `intent` row to its outcome row. */
    toolCallId: text("tool_call_id"),
    /** `intent` (before the action), `completed` or `failed`. */
    phase: text("phase").notNull(),
    /** Error message of a `failed` outcome. */
    error: text("error"),
    /** Epoch ms, assigned by the database clock at insert time. */
    recordedAt: bigint("recorded_at", { mode: "number" }).notNull(),
  },
  (t) => [
    // Read path: list by namespace within a time range, newest first.
    index("agent_audit_log_ns_time_idx").on(t.namespaceId, t.recordedAt),
  ],
);

// ---------------------------------------------------------------------------
// Agent tool history — durable audit trail of which tools the host has
// exposed over time. The live AgentToolCatalog is ephemeral; this is the
// opt-in persistence layer over it (AgentToolCatalogHistory snapshots the
// catalog and upserts here).
//
// One row per (name, source_kind, source_detail, schema_hash) tuple — a
// tool re-observed with the same schema bumps last_seen_at; a parameter
// change flips schema_hash and lands as a new row. Rows are never
// deleted: a vanished tool simply stops having last_seen_at advanced.
// ---------------------------------------------------------------------------

export const agentToolHistory = pgTable(
  "agent_tool_history",
  {
    name: text("name").notNull(),
    sourceKind: text("source_kind").notNull(), // 'in-process' | 'file' | 'mcp'
    sourceDetail: text("source_detail").notNull().default(""),
    /** SHA-256 of the canonical JSON Schema of the tool's parameters. */
    schemaHash: text("schema_hash").notNull(),
    description: text("description").notNull(),
    /** Epoch ms the tuple was first recorded. */
    firstSeenAt: bigint("first_seen_at", { mode: "number" }).notNull(),
    /** Epoch ms the tuple was most recently observed. */
    lastSeenAt: bigint("last_seen_at", { mode: "number" }).notNull(),
  },
  (t) => [
    primaryKey({
      columns: [t.name, t.sourceKind, t.sourceDetail, t.schemaHash],
    }),
    // Read path: history for a tool name, most recently seen first.
    index("agent_tool_history_name_idx").on(t.name, t.lastSeenAt),
  ],
);

// ---------------------------------------------------------------------------
// Agent instance — a long-lived per-(agent, namespace, owner) instance of a
// recipe. The id (`namespace::recipe::owner`) doubles as the resourceId for
// the memory cascade, so each instance gets its own working memory + facts.
// This table is the thin index; the memory store does the heavy lifting.
// ---------------------------------------------------------------------------

export const agentInstance = pgTable(
  "agent_instance",
  {
    /** Deterministic `${namespaceId}::${registeredAgentId}::${ownerId}`. */
    id: text("id").primaryKey(),
    registeredAgentId: text("registered_agent_id").notNull(),
    namespaceId: text("namespace_id").notNull(),
    ownerId: text("owner_id").notNull(),
    displayName: text("display_name"),
    metadata: jsonb("metadata").notNull().default({}),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
  },
  (t) => [
    // list({ namespaceId, ownerId }) — "what agents has this owner instantiated".
    index("agent_instance_ns_owner_idx").on(t.namespaceId, t.ownerId),
    // list({ registeredAgentId }) — all instances of one recipe.
    index("agent_instance_agent_idx").on(t.registeredAgentId),
  ],
);

// ---------------------------------------------------------------------------
// Eval run store — evaluation runs, written while they run. One row per run
// (identity columns for indexed filtering, totals once finished) and one
// row per recorded case in `eval_run_case`, keyed by dataset position.
// ---------------------------------------------------------------------------

export const evalRun = pgTable(
  "eval_run",
  {
    runId: text("run_id").primaryKey(),
    status: text("status").notNull(),
    targetId: text("target_id").notNull(),
    targetVersion: text("target_version"),
    datasetId: text("dataset_id").notNull(),
    suiteId: text("suite_id"),
    suiteVersion: text("suite_version"),
    namespaceId: text("namespace_id"),
    samplesPerCase: integer("samples_per_case").notNull(),
    totalCases: integer("total_cases").notNull(),
    startedAt: bigint("started_at", { mode: "number" }).notNull(),
    finishedAt: bigint("finished_at", { mode: "number" }),
    /** EvalRunTotals, set when the run finishes. */
    totals: jsonb("totals"),
    error: text("error"),
    metadata: jsonb("metadata"),
  },
  (t) => [
    index("eval_run_target_started_idx").on(t.targetId, t.startedAt),
    index("eval_run_suite_started_idx").on(t.suiteId, t.startedAt),
  ],
);

export const evalRunCase = pgTable(
  "eval_run_case",
  {
    runId: text("run_id")
      .notNull()
      .references(() => evalRun.runId, { onDelete: "cascade" }),
    caseIndex: integer("case_index").notNull(),
    /** The EvalCaseResult. */
    result: jsonb("result").notNull(),
  },
  (t) => [primaryKey({ columns: [t.runId, t.caseIndex] })],
);

// ---------------------------------------------------------------------------
// Eval dataset store — named, replaceable eval case lists. The case array
// rides in the `cases` jsonb blob.
// ---------------------------------------------------------------------------

export const evalDataset = pgTable("eval_dataset", {
  datasetId: text("dataset_id").primaryKey(),
  cases: jsonb("cases").notNull(),
});

// ---------------------------------------------------------------------------
// Live score store — scores of sampled production runs, one row per
// (run, scorer). `sampled_at` is the writer's clock, as are the windows and
// retention cutoffs compared against it.
// ---------------------------------------------------------------------------

export const evalLiveScore = pgTable(
  "eval_live_score",
  {
    scoreId: text("score_id").primaryKey(),
    namespaceId: text("namespace_id").notNull(),
    agentId: text("agent_id").notNull(),
    agentVersion: text("agent_version"),
    runId: text("run_id").notNull(),
    threadId: text("thread_id"),
    resourceId: text("resource_id"),
    scorerId: text("scorer_id").notNull(),
    value: doublePrecision("value").notNull(),
    threshold: doublePrecision("threshold"),
    passed: boolean("passed"),
    reason: text("reason"),
    label: text("label"),
    metadata: jsonb("metadata"),
    sampledAt: bigint("sampled_at", { mode: "number" }).notNull(),
  },
  (t) => [
    index("eval_live_score_ns_agent_sampled_idx").on(t.namespaceId, t.agentId, t.sampledAt),
    index("eval_live_score_sampled_idx").on(t.sampledAt),
  ],
);

// ---------------------------------------------------------------------------
// Blobs — content-addressed bytes (`PostgresBlobStore`): chat attachments
// and other media too large for a message row or a journal. One row per
// (scope, ref); `ref` is the SHA-256 of `data`, so rows never change.
// `created_at` is a millisecond epoch stamped by the writing app's clock
// and compared only against that clock (retention sweeps).
// ---------------------------------------------------------------------------

const bytea = customType<{ data: Uint8Array; driverData: Buffer }>({
  dataType: () => "bytea",
  toDriver: (value) => Buffer.from(value.buffer, value.byteOffset, value.byteLength),
  fromDriver: (value) => new Uint8Array(value.buffer, value.byteOffset, value.byteLength),
});

export const wfBlob = pgTable(
  "wf_blob",
  {
    scope: text("scope").notNull(),
    ref: text("ref").notNull(),
    mediaType: text("media_type").notNull(),
    size: bigint("size", { mode: "number" }).notNull(),
    data: bytea("data").notNull(),
    createdAt: bigint("created_at", { mode: "number" }).notNull(),
  },
  (t) => [primaryKey({ columns: [t.scope, t.ref] })],
);
