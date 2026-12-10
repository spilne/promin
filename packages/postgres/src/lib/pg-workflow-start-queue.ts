// ---------------------------------------------------------------------------
// `PgWorkflowStartQueue` — `WorkflowStartQueue` over Postgres for
// multi-replica deployments.
//
// Trigger requests, wake-ups and recovery sweeps land here and workers
// that host the workflow pick them up. Pg-backed so several Zorya
// replicas can enqueue and workers attached to any of them see the union.
//
// Semantics:
//   - one record per run: `workflow_id` is unique, so enqueueing a run that
//     is already queued adds nothing; on a claimed record it sets
//     `requeued`, and the claim's `complete` puts the start back to pending
//   - `SELECT … FOR UPDATE SKIP LOCKED` over the pending partition so
//     concurrent claimers don't deadlock or double-claim; the worker's
//     (name, versions) specs are a SQL predicate, so starts it can't serve
//     never fill its candidate window
//   - every claim stamps a fresh `claim_token` and `heartbeat_at`;
//     `heartbeat`, `complete` and `release` only act on the current token,
//     so a worker whose claim went stale can't touch the re-claimed start
//   - every claim counts in `claim_count`; a release without an error
//     refunds it, one with an error (and a dead or stale claimant) keeps
//     it. Released with an error a start backs off by its count, and at
//     `maxClaims` it is parked ('parked'): never handed out again until
//     enqueued anew or discarded
//   - every time — claim, heartbeat, the reclaim cutoff, a release's
//     `available_at` — is the database's `NOW()`, so replicas and workers
//     on different hosts agree on which claims expired
// ---------------------------------------------------------------------------

import { and, asc, eq, or, sql, type SQL } from "drizzle-orm";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import {
  DEAD_WORKER_START_ERROR,
  DEFAULT_START_MAX_CLAIMS,
  DEFAULT_START_RECLAIM_AFTER_MS,
  STALE_START_ERROR,
  START_BACKOFF_BASE_MS,
  START_BACKOFF_MAX_MS,
  boundedStartError,
  claimTokenFor,
  startListLimit,
  type WorkerWorkflowSpec,
  type WorkflowStartClaimParams,
  type WorkflowStartClaimRef,
  type WorkflowStartEnqueueParams,
  type WorkflowStartEnqueueResult,
  type WorkflowStartListParams,
  type WorkflowStartQueue,
  type WorkflowStartRecord,
  type WorkflowStartReleaseParams,
  type WorkflowStartQueueMetrics,
  compareStartMetrics,
} from "@promin/workflow/distributed";
import { type DrizzleDb, ensureTable as ensureTableFromSchema } from "@spilne/perfect-postgres";
import { workflowStarts } from "./schema.ts";

export interface PgWorkflowStartQueueConfig {
  db: DrizzleDb;
  /**
   * A claim with no heartbeat for this many ms (by the database clock) is
   * re-claimable. Default: `DEFAULT_START_RECLAIM_AFTER_MS` (the default
   * run-lock lease).
   */
  reclaimAfterMs?: number;
  /** Claims a start may get without completing before it is parked. Default `DEFAULT_START_MAX_CLAIMS`. */
  maxClaims?: number;
  /**
   * Least time between two stale-claim sweeps from this instance: a claim
   * call, `list` and `metrics` sweep only when the last sweep is older,
   * so an idle fleet's polls don't each run one. Whether a claim is stale
   * is still decided on the database clock. Default: a quarter of
   * `reclaimAfterMs`, at most 5 s.
   */
  staleSweepIntervalMs?: number;
  /** Time source for the sweep cadence. Default: `SystemWallClock`. */
  clock?: WallClock;
}

type StartRow = typeof workflowStarts.$inferSelect;

/** Ceiling of the default `staleSweepIntervalMs`. */
const MAX_STALE_SWEEP_INTERVAL_MS = 5_000;

export class PgWorkflowStartQueue implements WorkflowStartQueue {
  /** Drizzle schema export — include in your migration pipeline. */
  static readonly schema = workflowStarts;

  private readonly db: DrizzleDb;
  readonly reclaimAfterMs: number;
  readonly maxClaims: number;
  private readonly staleSweepIntervalMs: number;
  private readonly clock: WallClock;
  /** When this instance last swept stale claims (its clock). */
  private lastStaleSweep = Number.NEGATIVE_INFINITY;

  constructor(config: PgWorkflowStartQueueConfig) {
    this.db = config.db;
    this.reclaimAfterMs = config.reclaimAfterMs ?? DEFAULT_START_RECLAIM_AFTER_MS;
    this.maxClaims = config.maxClaims ?? DEFAULT_START_MAX_CLAIMS;
    this.staleSweepIntervalMs =
      config.staleSweepIntervalMs ?? Math.min(this.reclaimAfterMs / 4, MAX_STALE_SWEEP_INTERVAL_MS);
    this.clock = config.clock ?? SystemWallClock;
  }

  /**
   * Idempotent CREATE TABLE for quick bootstrap (demos, tests). Production
   * deployments should run schema via Drizzle migrations instead.
   */
  async ensureTable(): Promise<void> {
    await ensureTableFromSchema(this.db, workflowStarts);
  }

  async enqueue(params: WorkflowStartEnqueueParams): Promise<WorkflowStartEnqueueResult> {
    const id = `start-${crypto.randomUUID()}`;
    // One statement: the insert, or — on an existing record, under its row
    // lock — the requeue mark (claimed) or the immediate availability
    // (pending). A concurrent `complete` serializes on the same row lock,
    // and a row it deletes meanwhile makes this insert a fresh record, so
    // the enqueue is never lost.
    const availableAt = params.keepAvailableAt
      ? sql`wf_workflow_starts.available_at`
      : sql`CASE WHEN wf_workflow_starts.status = 'pending' THEN NULL
                 ELSE wf_workflow_starts.available_at END`;
    // `keepAvailableAt` (a wake-up, the recovery sweep) leaves a parked start parked.
    const unpark = params.keepAvailableAt ? sql`false` : sql`wf_workflow_starts.status = 'parked'`;
    const liftsDelay = params.keepAvailableAt
      ? sql`false`
      : sql`(wf_workflow_starts.status = 'pending' AND wf_workflow_starts.available_at IS NOT NULL)`;
    // `prev` reads the record as it was before this statement, so the
    // answer can say whether this enqueue made the start claimable.
    const [row] = (await this.db.execute(sql`
      WITH prev AS (
        SELECT status = 'pending' AND (available_at IS NULL OR available_at <= NOW()) AS claimable
        FROM wf_workflow_starts WHERE workflow_id = ${params.workflowId}
      )
      INSERT INTO wf_workflow_starts
        (id, workflow_id, workflow_name, version, metadata, enqueued_at, status)
      VALUES (${id}, ${params.workflowId}, ${params.workflowName}, ${params.version ?? null},
        ${params.metadata !== undefined ? JSON.stringify(params.metadata) : null}::jsonb,
        NOW(), 'pending')
      ON CONFLICT (workflow_id) DO UPDATE SET
        requeued = wf_workflow_starts.status = 'claimed',
        -- A parked start queued again (an operator resumed its run): a fresh start.
        available_at = CASE WHEN ${unpark} THEN NULL ELSE ${availableAt} END,
        claim_count = CASE WHEN ${unpark} THEN 0 ELSE wf_workflow_starts.claim_count END,
        last_error = CASE WHEN ${unpark} THEN NULL ELSE wf_workflow_starts.last_error END,
        status = CASE WHEN ${unpark} THEN 'pending' ELSE wf_workflow_starts.status END
      -- Only a row this changes is written: a start already queued as asked
      -- (the common case for wake-ups and retries) leaves no dead tuple.
      WHERE (wf_workflow_starts.status = 'claimed' AND NOT wf_workflow_starts.requeued)
         OR ${unpark} OR ${liftsDelay}
      RETURNING id,
        (wf_workflow_starts.status = 'pending' AND (wf_workflow_starts.available_at IS NULL
          OR wf_workflow_starts.available_at <= NOW())) AS claimable_now,
        (SELECT claimable FROM prev) AS was_claimable
    `)) as unknown as Array<{
      id: string;
      claimable_now: boolean;
      was_claimable: boolean | null;
    }>;
    if (row === undefined) {
      // The record exists and this enqueue changed nothing (not written).
      const [existing] = await this.db
        .select({ id: workflowStarts.id })
        .from(workflowStarts)
        .where(eq(workflowStarts.workflowId, params.workflowId));
      if (existing) return { id: existing.id, created: false, claimable: false };
      // Deleted meanwhile (its claim completed): queue it afresh.
      return this.enqueue(params);
    }
    const created = row.id === id;
    const claimable = row.claimable_now === true && (created || row.was_claimable === false);
    return { id: row.id, created, claimable };
  }

  async claim(params: WorkflowStartClaimParams): Promise<WorkflowStartRecord[]> {
    if (params.workflowSpecs.length === 0 || params.limit <= 0) return [];
    const claimId = params.claimId;
    if (claimId !== undefined) claimTokenFor({ claimId, index: 0 }); // validates the id

    return this.db.transaction(async (tx) => {
      // 1. Sweep stale claims back to pending (at most once per interval
      //    from this instance).
      await this.sweepStale(tx as unknown as DrizzleDb);

      // 2. A retried call: the starts an earlier call with this id claimed.
      if (claimId !== undefined) {
        const already = (await tx
          .select()
          .from(workflowStarts)
          .where(and(eq(workflowStarts.status, "claimed"), eq(workflowStarts.claimId, claimId)))
          .orderBy(asc(workflowStarts.enqueuedAt), asc(workflowStarts.id))) as StartRow[];
        if (already.length > 0) return already.map(rowToRecord);
      }

      // 3. Pending, available rows the worker can run, oldest first. The
      //    (name, versions) match is part of the WHERE, so every row locked
      //    here is one this worker takes.
      const candidates = (await tx
        .select({ id: workflowStarts.id })
        .from(workflowStarts)
        .where(
          and(
            eq(workflowStarts.status, "pending"),
            sql`(${workflowStarts.availableAt} IS NULL OR ${workflowStarts.availableAt} <= NOW())`,
            specsPredicate(params.workflowSpecs),
          ),
        )
        .orderBy(asc(workflowStarts.enqueuedAt), asc(workflowStarts.id))
        .limit(params.limit)
        .for("update", { skipLocked: true })) as Array<{ id: string }>;
      if (candidates.length === 0) return [];

      // 4. One UPDATE stamps every row with its own token and the database
      //    time: zip the id and token arrays with unnest and join on id.
      const ids = candidates.map((c) => c.id);
      const tokens = ids.map((_, index) =>
        claimTokenFor({ ...(claimId !== undefined && { claimId }), index }),
      );
      const rows = (await tx.execute(sql`
        UPDATE wf_workflow_starts AS s
           SET status = 'claimed',
               available_at = NULL,
               requeued = false,
               claimed_at = NOW(),
               claimed_by = ${params.workerId ?? null},
               claim_token = v.token,
               claim_id = ${claimId ?? null},
               heartbeat_at = NOW(),
               claim_count = s.claim_count + 1
          FROM unnest(${sql.raw(textArrayLiteral(ids))}, ${sql.raw(textArrayLiteral(tokens))})
               AS v(id, token)
         WHERE s.id = v.id
        RETURNING s.*
      `)) as unknown as RawStartRow[];
      return [...rows].map(rawToRecord).sort((a, b) => a.enqueuedAt - b.enqueuedAt);
    });
  }

  async heartbeat(params: WorkflowStartClaimRef): Promise<boolean> {
    // A claim already past the reclaim window is lost even if no sweep
    // has moved it back to pending yet.
    const rows = await this.db
      .update(workflowStarts)
      .set({ heartbeatAt: sql`NOW()` })
      .where(
        and(
          eq(workflowStarts.id, params.id),
          eq(workflowStarts.status, "claimed"),
          eq(workflowStarts.claimToken, params.claimToken),
          sql`${workflowStarts.heartbeatAt} >= ${this.cutoff()}`,
        ),
      )
      .returning({ id: workflowStarts.id });
    return rows.length > 0;
  }

  async complete(params: WorkflowStartClaimRef): Promise<boolean> {
    // Fenced by the claim token: a stale claimant can't touch the row a
    // newer claimant is running. One statement under the row lock: a
    // requeued start goes back to pending, any other is deleted — an
    // enqueue racing it either lands its mark first (and this flips the
    // row) or finds the row gone (and inserts a fresh one).
    const [row] = (await this.db.execute(sql`
      WITH cur AS (
        SELECT id, requeued FROM wf_workflow_starts
        WHERE id = ${params.id} AND status = 'claimed' AND claim_token = ${params.claimToken}
        FOR UPDATE
      ),
      flipped AS (
        UPDATE wf_workflow_starts AS s
           SET status = 'pending', requeued = false, available_at = NULL, claimed_at = NULL,
               claimed_by = NULL, claim_token = NULL, claim_id = NULL, heartbeat_at = NULL,
               claim_count = 0, last_error = NULL
          FROM cur WHERE s.id = cur.id AND cur.requeued
        RETURNING s.id
      ),
      deleted AS (
        DELETE FROM wf_workflow_starts AS s
         USING cur WHERE s.id = cur.id AND NOT cur.requeued
        RETURNING s.id
      )
      SELECT (SELECT count(*) FROM flipped) + (SELECT count(*) FROM deleted) AS n
    `)) as unknown as Array<{ n: number | string }>;
    return Number(row?.n ?? 0) > 0;
  }

  async release(params: WorkflowStartReleaseParams): Promise<boolean> {
    const delayMs = Math.max(0, Math.round(params.delayMs ?? 0));
    const theClaim = and(
      eq(workflowStarts.id, params.id),
      eq(workflowStarts.claimToken, params.claimToken),
    )!;
    if (params.error !== undefined) {
      const rows = await this.fail({
        db: this.db,
        where: theClaim,
        error: params.error,
        backoffFloorMs: delayMs,
      });
      return rows.length > 0;
    }
    const rows = await this.db
      .update(workflowStarts)
      // A release without an error is no attempt: the claim is refunded. A
      // run enqueued again during the claim (`requeued`) is claimable at
      // once: the delay was chosen from the state before that enqueue.
      .set({
        ...pendingAgain(
          delayMs > 0
            ? sql`CASE WHEN ${workflowStarts.requeued} THEN NULL ELSE NOW() + ${intervalMs(delayMs)} END`
            : null,
        ),
        claimCount: sql`GREATEST(0, ${workflowStarts.claimCount} - 1)`,
      })
      .where(and(eq(workflowStarts.status, "claimed"), theClaim))
      .returning({ id: workflowStarts.id });
    return rows.length > 0;
  }

  async releaseClaimsOf(params: {
    readonly workerId: string;
    readonly reason?: string;
  }): Promise<WorkflowStartRecord[]> {
    const rows = await this.fail({
      db: this.db,
      where: eq(workflowStarts.claimedBy, params.workerId),
      error: params.reason ?? DEAD_WORKER_START_ERROR,
    });
    return rows.map(rowToRecord);
  }

  async find(params: { readonly workflowId: string }): Promise<WorkflowStartRecord | undefined> {
    const [row] = await this.db
      .select()
      .from(workflowStarts)
      .where(eq(workflowStarts.workflowId, params.workflowId))
      .limit(1);
    return row ? rowToRecord(row) : undefined;
  }

  async metrics(): Promise<WorkflowStartQueueMetrics[]> {
    await this.sweepStale(this.db);
    // Ages on the database clock, the one that stamps enqueued_at.
    const rows = (await this.db.execute(sql`
      SELECT workflow_name, version,
             count(*) FILTER (WHERE status = 'pending') AS pending,
             count(*) FILTER (WHERE status = 'claimed') AS claimed,
             count(*) FILTER (WHERE status = 'parked') AS parked,
             COALESCE(EXTRACT(EPOCH FROM NOW() - MIN(enqueued_at) FILTER (WHERE status = 'pending'))
               * 1000, 0) AS oldest_ms
        FROM wf_workflow_starts
       GROUP BY workflow_name, version
    `)) as unknown as Array<{
      workflow_name: string;
      version: string | null;
      pending: string | number;
      claimed: string | number;
      parked: string | number;
      oldest_ms: string | number;
    }>;
    return [...rows]
      .map((r) => ({
        workflowName: r.workflow_name,
        ...(r.version !== null && { version: r.version }),
        pending: Number(r.pending),
        claimed: Number(r.claimed),
        parked: Number(r.parked),
        oldestPendingAgeMs: Math.max(0, Math.round(Number(r.oldest_ms))),
      }))
      .sort(compareStartMetrics);
  }

  async missingStarts(params: { readonly workflowIds: readonly string[] }): Promise<string[]> {
    if (params.workflowIds.length === 0) return [];
    const rows = (await this.db.execute(sql`
      SELECT id FROM unnest(${sql.raw(textArrayLiteral(params.workflowIds))}) AS ids(id)
       WHERE NOT EXISTS (SELECT 1 FROM wf_workflow_starts s WHERE s.workflow_id = ids.id)
    `)) as unknown as Array<{ id: string }>;
    const missing = new Set(rows.map((r) => r.id));
    return params.workflowIds.filter((id) => missing.has(id));
  }

  async listParked(params?: WorkflowStartListParams): Promise<WorkflowStartRecord[]> {
    const rows = await this.db
      .select()
      .from(workflowStarts)
      .where(eq(workflowStarts.status, "parked"))
      .orderBy(asc(workflowStarts.enqueuedAt), asc(workflowStarts.id))
      .limit(startListLimit(params));
    return rows.map(rowToRecord);
  }

  async discardParked(params: { readonly id: string }): Promise<boolean> {
    const rows = await this.db
      .delete(workflowStarts)
      .where(and(eq(workflowStarts.id, params.id), eq(workflowStarts.status, "parked")))
      .returning({ id: workflowStarts.id });
    return rows.length > 0;
  }

  /**
   * End the claims matching `where` as failed, with `error` as their last
   * error: parked once claimed `maxClaims` times, else pending — after the
   * backoff curve (at least `backoffFloorMs`) when one is given (a worker
   * reported the error), at once otherwise (its claimant died). A requeued
   * start skips the backoff. Returns the rows as they now are.
   */
  private async fail(params: {
    db: Pick<DrizzleDb, "update">;
    where: SQL;
    error: string;
    backoffFloorMs?: number;
  }): Promise<StartRow[]> {
    const parks = sql`${workflowStarts.claimCount} >= ${this.maxClaims}`;
    const backoffMs = sql`GREATEST(${params.backoffFloorMs ?? 0}::double precision,
      LEAST(${START_BACKOFF_MAX_MS}::double precision, ${START_BACKOFF_BASE_MS}::double precision
        * power(2, LEAST(30, GREATEST(0, ${workflowStarts.claimCount} - 1)))))`;
    const availableAt =
      params.backoffFloorMs === undefined
        ? sql`NULL::timestamptz`
        : sql`CASE WHEN ${workflowStarts.requeued} THEN NULL::timestamptz
                   ELSE NOW() + ${backoffMs} * INTERVAL '1 millisecond' END`;
    return params.db
      .update(workflowStarts)
      .set({
        ...pendingAgain(sql`CASE WHEN ${parks} THEN NULL::timestamptz ELSE ${availableAt} END`),
        status: sql`CASE WHEN ${parks} THEN 'parked' ELSE 'pending' END`,
        lastError: boundedStartError(params.error),
      })
      .where(and(eq(workflowStarts.status, "claimed"), params.where))
      .returning();
  }

  async list(params?: WorkflowStartListParams): Promise<WorkflowStartRecord[]> {
    // Sweep stale claims first so the snapshot reflects the current
    // claimable set, matching the in-memory + Sqlite impls.
    await this.sweepStale(this.db);

    const rows = await this.db
      .select()
      .from(workflowStarts)
      .orderBy(asc(workflowStarts.enqueuedAt), asc(workflowStarts.id))
      .limit(startListLimit(params));
    return rows.map(rowToRecord);
  }

  /** `NOW()` minus the reclaim window: claims last heartbeated before it are stale. */
  private cutoff(): SQL {
    return sql`NOW() - ${intervalMs(this.reclaimAfterMs)}`;
  }

  /**
   * Move claims whose last heartbeat is past the reclaim window back to
   * pending, unless this instance swept less than `staleSweepIntervalMs`
   * ago. A stale claim is lost either way: `heartbeat` refuses it.
   */
  private async sweepStale(db: Pick<DrizzleDb, "update">): Promise<void> {
    const now = this.clock.currentTimeMs();
    if (now - this.lastStaleSweep < this.staleSweepIntervalMs) return;
    this.lastStaleSweep = now;
    // A claim gone stale (no heartbeat) counts as a failed one: its worker
    // most likely died.
    await this.fail({
      db,
      where: sql`${workflowStarts.heartbeatAt} < ${this.cutoff()}`,
      error: STALE_START_ERROR,
    });
  }
}

/** The columns that put a row back to pending, claimable from `availableAt`. */
function pendingAgain(availableAt: SQL | null) {
  return {
    status: "pending",
    requeued: false,
    availableAt,
    claimedAt: null,
    claimedBy: null,
    claimToken: null,
    claimId: null,
    heartbeatAt: null,
  } as const;
}

/** `ms` milliseconds as a Postgres interval expression. */
function intervalMs(ms: number): SQL {
  return sql`(${Math.max(0, Math.round(ms))}::double precision * INTERVAL '1 millisecond')`;
}

/**
 * `(name = n1 AND (version IS NULL OR version = ANY(v1))) OR …` — a start
 * matches a spec when the names match and the start is versionless, the
 * spec lists no versions, or the start's version is listed.
 */
function specsPredicate(specs: readonly WorkerWorkflowSpec[]): SQL {
  const clauses = specs.map((spec) => {
    const byName = eq(workflowStarts.workflowName, spec.name);
    if (spec.versions.length === 0) return byName;
    const versions = sql.raw(textArrayLiteral(spec.versions));
    return and(
      byName,
      sql`(${workflowStarts.version} IS NULL OR ${workflowStarts.version} = ANY(${versions}))`,
    )!;
  });
  return clauses.length === 1 ? clauses[0]! : or(...clauses)!;
}

function rowToRecord(r: StartRow): WorkflowStartRecord {
  return {
    id: r.id,
    workflowId: r.workflowId,
    workflowName: r.workflowName,
    enqueuedAt: r.enqueuedAt.getTime(),
    ...(r.version !== null && { version: r.version }),
    ...(r.metadata !== null &&
      r.metadata !== undefined && { metadata: r.metadata as Record<string, unknown> }),
    ...(r.availableAt !== null && { availableAt: r.availableAt.getTime() }),
    ...(r.claimedAt !== null && { claimedAt: r.claimedAt.getTime() }),
    ...(r.claimedBy !== null && { claimedBy: r.claimedBy }),
    ...(r.claimToken !== null && { claimToken: r.claimToken }),
    ...(r.heartbeatAt !== null && { heartbeatAt: r.heartbeatAt.getTime() }),
    ...(r.requeued && { requeued: true }),
    ...(r.claimCount > 0 && { claimCount: r.claimCount }),
    ...(r.lastError !== null && { lastError: r.lastError }),
    ...(r.status === "parked" && { parked: true }),
  };
}

/** A row as `RETURNING s.*` gives it (snake_case columns). */
interface RawStartRow {
  id: string;
  workflow_id: string;
  workflow_name: string;
  version: string | null;
  metadata: unknown;
  enqueued_at: Date | string;
  available_at: Date | string | null;
  claimed_at: Date | string | null;
  claimed_by: string | null;
  claim_token: string | null;
  claim_id: string | null;
  heartbeat_at: Date | string | null;
  requeued: boolean;
  claim_count: number;
  last_error: string | null;
  status: string;
}

function rawToRecord(r: RawStartRow): WorkflowStartRecord {
  const time = (v: Date | string | null) => (v === null ? null : new Date(v));
  return rowToRecord({
    id: r.id,
    workflowId: r.workflow_id,
    workflowName: r.workflow_name,
    version: r.version,
    metadata: typeof r.metadata === "string" ? JSON.parse(r.metadata) : r.metadata,
    enqueuedAt: new Date(r.enqueued_at),
    availableAt: time(r.available_at),
    claimedAt: time(r.claimed_at),
    claimedBy: r.claimed_by,
    claimToken: r.claim_token,
    claimId: r.claim_id,
    heartbeatAt: time(r.heartbeat_at),
    requeued: r.requeued,
    claimCount: Number(r.claim_count),
    lastError: r.last_error,
    status: r.status,
  });
}

/**
 * Render a JS string[] as a Postgres `text[]` literal:
 *   ["foo", "bar"] → `'{"foo","bar"}'::text[]`
 *
 * postgres-js's parameter binding doesn't round-trip string[] cleanly
 * when the cast target is `text[]` — it sends the array as a single
 * delimited string and the receiver parses it as one element. Embedding
 * the literal as raw SQL avoids the binder entirely. Same workaround
 * used by `PgStepQueue` for its `needs` column.
 *
 * Values are escaped for the array literal (`"` and `\`) and for the
 * enclosing SQL string literal (`'`), so worker-supplied names and
 * versions can't break out of it.
 */
function textArrayLiteral(arr: readonly string[]): string {
  if (arr.length === 0) return `'{}'::text[]`;
  const escaped = arr.map((s) => `"${s.replace(/\\/g, "\\\\").replace(/"/g, '\\"')}"`);
  return `'{${escaped.join(",").replace(/'/g, "''")}}'::text[]`;
}
