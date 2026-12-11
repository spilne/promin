// ---------------------------------------------------------------------------
// `PgWorkflowAdvertisementRegistry` — `WorkflowAdvertisementRegistry`
// over Postgres for multi-replica deployments.
//
// Workers advertise their workflow definitions on connect (`upsert`) and
// the dashboard reads `distinct()` to populate the Workflows page. The
// in-memory impl loses everything on restart; the Postgres impl persists
// across boots AND across replicas — two Zorya servers pointed at the
// same DB see one consolidated catalog.
//
// Lifecycle:
//   - upsert({ workerId, workflows }) replaces the worker's row set atomically
//     (a worker that re-advertises with a smaller set drops the workflows
//     it no longer hosts), stamped with the server clock (`NOW()`)
//   - remove(workerId) deletes everything for that worker (graceful shutdown)
//   - readers (`list`, `distinct`) return the union across all workers of
//     advertisements refreshed within `ttlMs`, compared on the server clock
//     so every replica agrees on which workers are live; `prune` deletes
//     the expired ones
//
// Schema lives in `schema.ts` (`workflowAdvertisements`); call
// `ensureTable()` for quick bootstrap or include it in your migration
// pipeline.
// ---------------------------------------------------------------------------

import { and, eq, isNull, sql, type SQL } from "drizzle-orm";
import {
  DEFAULT_ADVERTISEMENT_TTL_MS,
  DEFAULT_KNOWN_WORKFLOW_RETENTION_MS,
  type AdvertisedWorkflow,
  type AdvertisedWorkflowName,
  type AdvertisementEntry,
  type WorkerRegistry,
  type WorkflowAdvertisementRegistry,
} from "@promin/workflow/distributed";
import { type DrizzleDb, ensureTable as ensureTableFromSchema } from "@spilne/perfect-postgres";
import { PostgresWorkerRegistry } from "./postgres-worker-registry.ts";
import { workerRegistry, workflowAdvertisements } from "./schema.ts";

export interface PgWorkflowAdvertisementRegistryConfig {
  db: DrizzleDb;
  /**
   * An advertisement not refreshed for this long (by the database clock)
   * expires. Default: `DEFAULT_ADVERTISEMENT_TTL_MS`; `Infinity` keeps them
   * until `remove`.
   */
  ttlMs?: number;
  /** How long `known` remembers an advertisement. Default `DEFAULT_KNOWN_WORKFLOW_RETENTION_MS`. */
  knownRetentionMs?: number;
}

export class PgWorkflowAdvertisementRegistry implements WorkflowAdvertisementRegistry {
  /** Drizzle schema export — include in your migration pipeline. */
  static readonly schema = workflowAdvertisements;

  private readonly db: DrizzleDb;
  private readonly ttlMs: number;
  private readonly knownRetentionMs: number;

  constructor(config: PgWorkflowAdvertisementRegistryConfig) {
    this.db = config.db;
    this.ttlMs = config.ttlMs ?? DEFAULT_ADVERTISEMENT_TTL_MS;
    this.knownRetentionMs = config.knownRetentionMs ?? DEFAULT_KNOWN_WORKFLOW_RETENTION_MS;
  }

  /**
   * Idempotent CREATE TABLE for quick bootstrap (demos, tests). Production
   * deployments should run schema via Drizzle migrations instead.
   */
  async ensureTable(): Promise<void> {
    await ensureTableFromSchema(this.db, workflowAdvertisements);
  }

  async upsert(params: { workerId: string; workflows: AdvertisedWorkflow[] }): Promise<void> {
    const { workerId, workflows } = params;
    // Replace all rows for this worker atomically — a worker that
    // re-advertises with a smaller set should drop the workflows it no
    // longer hosts. Single transaction so a mid-replace failure leaves
    // the previous advertisement intact rather than partially gone.
    await this.db.transaction(async (tx) => {
      await tx.delete(workflowAdvertisements).where(eq(workflowAdvertisements.workerId, workerId));
      if (workflows.length === 0) return;
      // Server clock: advertisements from different hosts order consistently.
      const now = sql`NOW()`;
      const rows = workflows.map((wf) => ({
        workerId,
        workflowName: wf.name,
        version: wf.version ?? null,
        steps: wf.steps as unknown,
        sampleInput: wf.sampleInput as unknown,
        advertisedAt: now,
      }));
      await tx.insert(workflowAdvertisements).values(rows);
    });
  }

  async touch(workerId: string): Promise<boolean> {
    // In-place update of the worker's rows by the database clock: no
    // delete + insert (no dead tuples per worker per tick beyond the
    // updated versions), and only rows still live count.
    const rows = await this.db
      .update(workflowAdvertisements)
      .set({ advertisedAt: sql`NOW()` })
      .where(and(eq(workflowAdvertisements.workerId, workerId), this.live()))
      .returning({ workerId: workflowAdvertisements.workerId });
    return rows.length > 0;
  }

  async touchWithHeartbeat(params: {
    workerId: string;
    registry: WorkerRegistry;
  }): Promise<{ registered: boolean; advertised: boolean } | undefined> {
    const { workerId, registry } = params;
    if (!(registry instanceof PostgresWorkerRegistry) || !registry.usesDatabase(this.db)) {
      return undefined;
    }
    // Both updates of `heartbeat` and `touch` in one statement: one round
    // trip and one commit per worker per tick instead of two.
    const [row] = (await this.db.execute(sql`
      WITH registered AS (
        UPDATE ${workerRegistry} SET last_heartbeat_at = NOW()
        WHERE ${workerRegistry.workerId} = ${workerId}
          AND ${workerRegistry.status} IN ('active', 'draining')
        RETURNING 1
      ), advertised AS (
        UPDATE ${workflowAdvertisements} SET advertised_at = NOW()
        WHERE ${workflowAdvertisements.workerId} = ${workerId} AND ${this.live()}
        RETURNING 1
      )
      SELECT EXISTS (SELECT 1 FROM registered) AS registered,
        EXISTS (SELECT 1 FROM advertised) AS advertised
    `)) as unknown as Array<{ registered: boolean; advertised: boolean }>;
    return { registered: row?.registered === true, advertised: row?.advertised === true };
  }

  async remove(workerId: string): Promise<void> {
    await this.db
      .update(workflowAdvertisements)
      .set({ withdrawnAt: sql`NOW()` })
      .where(
        and(
          eq(workflowAdvertisements.workerId, workerId),
          isNull(workflowAdvertisements.withdrawnAt),
        ),
      );
  }

  async list(): Promise<AdvertisementEntry[]> {
    const rows = await this.db
      .select()
      .from(workflowAdvertisements)
      .where(this.live())
      .orderBy(workflowAdvertisements.workerId, workflowAdvertisements.workflowName);
    const byWorker = new Map<string, AdvertisementEntry>();
    for (const r of rows) {
      let entry = byWorker.get(r.workerId);
      if (!entry) {
        entry = { workerId: r.workerId, workflows: [], advertisedAt: r.advertisedAt };
        byWorker.set(r.workerId, entry);
      }
      entry.workflows.push(rowToAdvertisedWorkflow(r));
      // Latest advertised_at across this worker's rows.
      if (r.advertisedAt.getTime() > entry.advertisedAt.getTime()) {
        entry.advertisedAt = r.advertisedAt;
      }
    }
    return [...byWorker.values()];
  }

  async distinct(): Promise<AdvertisedWorkflow[]> {
    return this.freshestPerWorkflow(this.live());
  }

  async known(): Promise<AdvertisedWorkflow[]> {
    return this.freshestPerWorkflow(this.retained());
  }

  async names(params?: { known?: boolean }): Promise<AdvertisedWorkflowName[]> {
    const where = params?.known ? this.retained() : this.live();
    const rows = await this.db
      .selectDistinct({
        workflowName: workflowAdvertisements.workflowName,
        version: workflowAdvertisements.version,
      })
      .from(workflowAdvertisements)
      .where(where)
      // DISTINCT orders only by selected columns: versionless first.
      .orderBy(
        workflowAdvertisements.workflowName,
        sql`${workflowAdvertisements.version} ASC NULLS FIRST`,
      );
    return rows.map((r) =>
      r.version === null ? { name: r.workflowName } : { name: r.workflowName, version: r.version },
    );
  }

  /**
   * One row per (workflow_name, version), the most recently advertised of
   * the rows `where` admits. Mirrors InMemoryWorkflowAdvertisementRegistry
   * and the Sqlite impl: every row ordered so the first seen per key is the
   * freshest, then deduped here.
   */
  private async freshestPerWorkflow(where: SQL): Promise<AdvertisedWorkflow[]> {
    const rows = await this.db
      .select()
      .from(workflowAdvertisements)
      .where(where)
      .orderBy(
        workflowAdvertisements.workflowName,
        // COALESCE so NULL versions sort with empty-string versions
        // deterministically. Postgres' default NULL-last would interleave
        // weirdly with mixed-version advertisements.
        sql`COALESCE(${workflowAdvertisements.version}, '')`,
        sql`${workflowAdvertisements.advertisedAt} DESC`,
      );
    const byKey = new Map<string, AdvertisedWorkflow>();
    for (const r of rows) {
      const key = `${r.workflowName}@${r.version ?? ""}`;
      if (!byKey.has(key)) byKey.set(key, rowToAdvertisedWorkflow(r));
    }
    return [...byKey.values()];
  }

  async prune(): Promise<number> {
    if (Number.isFinite(this.knownRetentionMs)) {
      await this.db
        .delete(workflowAdvertisements)
        .where(
          sql`${workflowAdvertisements.advertisedAt} <= ${this.before(this.knownRetentionMs)}`,
        );
    }
    if (!Number.isFinite(this.ttlMs)) return 0;
    const rows = await this.db
      .update(workflowAdvertisements)
      .set({ withdrawnAt: sql`NOW()` })
      .where(
        and(
          isNull(workflowAdvertisements.withdrawnAt),
          sql`${workflowAdvertisements.advertisedAt} <= ${this.before(this.ttlMs)}`,
        ),
      )
      .returning({ workerId: workflowAdvertisements.workerId });
    return new Set(rows.map((r) => r.workerId)).size;
  }

  /** Advertisements not withdrawn and refreshed within the TTL, by the database clock. */
  private live(): SQL {
    const current = isNull(workflowAdvertisements.withdrawnAt);
    if (!Number.isFinite(this.ttlMs)) return current;
    return and(current, sql`${workflowAdvertisements.advertisedAt} > ${this.before(this.ttlMs)}`)!;
  }

  /** Advertisements within the known-workflow retention, withdrawn or not. */
  private retained(): SQL {
    return Number.isFinite(this.knownRetentionMs)
      ? sql`${workflowAdvertisements.advertisedAt} > ${this.before(this.knownRetentionMs)}`
      : sql`TRUE`;
  }

  /** `NOW()` minus `ms`, on the database clock. */
  private before(ms: number): SQL {
    return sql`NOW() - (${Math.max(0, Math.round(ms))}::double precision * INTERVAL '1 millisecond')`;
  }
}

function rowToAdvertisedWorkflow(r: {
  workflowName: string;
  version: string | null;
  steps: unknown;
  sampleInput: unknown;
}): AdvertisedWorkflow {
  const out: AdvertisedWorkflow = {
    name: r.workflowName,
    steps: r.steps as AdvertisedWorkflow["steps"],
  };
  if (r.version !== null) out.version = r.version;
  if (r.sampleInput !== null && r.sampleInput !== undefined) out.sampleInput = r.sampleInput;
  return out;
}
