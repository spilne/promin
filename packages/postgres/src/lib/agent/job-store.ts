// ---------------------------------------------------------------------------
// PostgresAgentJobStore — `AgentJobStore` shared by every worker.
//
// Claims skip rows another worker is taking, leases run on the database
// clock, and each write of an owner checks its epoch in its own statement.
// Jobs of one thread are created one after the other, under an advisory lock,
// so that two at once cannot both take the last of its budget.
// ---------------------------------------------------------------------------

import { sql, type SQL } from "drizzle-orm";
import type {
  AgentJob,
  AgentJobStatus,
  AgentJobStore,
  FileThread,
  NewAgentJob,
} from "@promin/agent";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { execRaw } from "../exec-raw.ts";

export interface PostgresAgentJobStoreConfig {
  readonly db: DrizzleDb;
}

interface Row {
  id: string;
  namespace_id: string;
  thread_id: string;
  kind: string;
  title: string;
  input: unknown;
  status: AgentJobStatus;
  epoch: string | number;
  attempts: number;
  state: unknown;
  result: string | null;
  cost_usd: number;
  cancel_requested: boolean;
  started_by: string | null;
}

const after = (ms: number) => sql`clock_timestamp() + ${ms} * interval '1 millisecond'`;
const json = (value: unknown) => sql`${JSON.stringify(value ?? null)}::text::jsonb`;
const inThread = (thread: FileThread) =>
  sql`namespace_id = ${thread.namespaceId} AND thread_id = ${thread.threadId}`;
const owned = (params: { id: string; epoch: number }) =>
  sql`id = ${params.id} AND epoch = ${params.epoch} AND status = 'running'`;

export class PostgresAgentJobStore implements AgentJobStore {
  private readonly db: DrizzleDb;

  constructor(config: PostgresAgentJobStoreConfig) {
    this.db = config.db;
  }

  async create(params: {
    job: NewAgentJob;
    threadBudgetUsd?: number;
  }): Promise<"created" | "exists" | "over_budget"> {
    const { job, threadBudgetUsd } = params;
    const { id, thread, kind, title, input, maxCostUsd = 0, startedBy = null } = job;
    return this.db.transaction(async (tx) => {
      const db = tx as unknown as DrizzleDb;
      const lock = JSON.stringify(["agent_job", thread.namespaceId, thread.threadId]);
      await execRaw(db, sql`SELECT pg_advisory_xact_lock(hashtextextended(${lock}, 0))`);
      const known = await execRaw(db, sql`SELECT 1 FROM agent_job WHERE id = ${id}`);
      if (known.length > 0) return "exists";
      if (
        threadBudgetUsd !== undefined &&
        (await costOf({ db, thread })) + maxCostUsd > threadBudgetUsd
      ) {
        return "over_budget";
      }
      const added = await execRaw(
        db,
        sql`INSERT INTO agent_job (id, namespace_id, thread_id, kind, title, input, cost_usd,
                                   started_by)
            VALUES (${id}, ${thread.namespaceId}, ${thread.threadId}, ${kind}, ${title},
                    ${json(input)}, ${maxCostUsd}, ${startedBy})
            ON CONFLICT (id) DO NOTHING RETURNING id`,
      );
      return added.length > 0 ? "created" : "exists";
    });
  }

  async get(params: { id: string }): Promise<AgentJob | null> {
    return (await this.jobs(sql`SELECT * FROM agent_job WHERE id = ${params.id}`))[0] ?? null;
  }

  async list(params: { thread: FileThread; limit?: number }): Promise<AgentJob[]> {
    return this.jobs(
      sql`SELECT * FROM agent_job WHERE ${inThread(params.thread)}
          ORDER BY seq DESC LIMIT ${params.limit ?? null}::bigint`,
    );
  }

  async cost(params: { thread: FileThread }): Promise<number> {
    return costOf({ db: this.db, thread: params.thread });
  }

  async claim(params: {
    namespaceId: string;
    kinds: ReadonlyArray<string>;
    leaseMs: number;
  }): Promise<AgentJob | null> {
    if (params.kinds.length === 0) return null;
    const kinds = sql.join(
      params.kinds.map((kind) => sql`${kind}`),
      sql`, `,
    );
    const claimed = await this.jobs(
      sql`UPDATE agent_job
          SET status = 'running', epoch = epoch + 1, attempts = attempts + 1,
              claimable_at = ${after(params.leaseMs)}
          WHERE id = (
            SELECT id FROM agent_job
            WHERE status IN ('queued', 'running') AND claimable_at <= clock_timestamp()
              AND namespace_id = ${params.namespaceId} AND kind IN (${kinds})
            ORDER BY seq LIMIT 1 FOR UPDATE SKIP LOCKED)
          RETURNING *`,
    );
    return claimed[0] ?? null;
  }

  async renew(params: {
    id: string;
    epoch: number;
    leaseMs: number;
  }): Promise<{ cancelRequested: boolean } | null> {
    const [job] = await this.jobs(
      sql`UPDATE agent_job SET claimable_at = ${after(params.leaseMs)}
          WHERE ${owned(params)} RETURNING *`,
    );
    return job ? { cancelRequested: job.cancelRequested } : null;
  }

  async saveState(params: { id: string; epoch: number; state: unknown }): Promise<boolean> {
    return this.write({ ...params, change: sql`state = ${json(params.state)}` });
  }

  async finish(params: {
    id: string;
    epoch: number;
    status: "done" | "failed" | "cancelled";
    result: string;
    costUsd: number;
  }): Promise<boolean> {
    // Postgres text cannot hold NUL, which a command may well print.
    const result = params.result.replaceAll("\0", "\uFFFD");
    const change = sql`status = ${params.status}, result = ${result}, cost_usd = ${params.costUsd},
                       finished_at = clock_timestamp()`;
    return this.write({ ...params, change });
  }

  async release(params: {
    id: string;
    epoch: number;
    delayMs: number;
    uncounted?: boolean;
  }): Promise<boolean> {
    const change = sql`claimable_at = ${after(params.delayMs)},
                       attempts = attempts - ${params.uncounted ? 1 : 0}::int`;
    return this.write({ ...params, change });
  }

  async cancel(params: { id: string }): Promise<boolean> {
    const rows = await execRaw(
      this.db,
      sql`UPDATE agent_job
          SET cancel_requested = true, reported = true,
              cost_usd = CASE WHEN status = 'queued' THEN 0 ELSE cost_usd END,
              finished_at = CASE WHEN status = 'queued' THEN clock_timestamp() END,
              status = CASE WHEN status = 'queued' THEN 'cancelled' ELSE status END
          WHERE id = ${params.id} AND status IN ('queued', 'running') RETURNING id`,
    );
    return rows.length > 0;
  }

  async unreported(params: {
    namespaceId: string;
    limit: number;
    endedForMs?: number;
  }): Promise<AgentJob[]> {
    return this.jobs(
      sql`SELECT * FROM agent_job WHERE NOT reported AND status NOT IN ('queued', 'running')
            AND namespace_id = ${params.namespaceId}
            AND finished_at <= ${after(-(params.endedForMs ?? 0))}
          ORDER BY seq LIMIT ${params.limit}`,
    );
  }

  async markReported(params: { id: string }): Promise<void> {
    await execRaw(this.db, sql`UPDATE agent_job SET reported = true WHERE id = ${params.id}`);
  }

  private async write(params: { id: string; epoch: number; change: SQL }): Promise<boolean> {
    const rows = await execRaw(
      this.db,
      sql`UPDATE agent_job SET ${params.change} WHERE ${owned(params)} RETURNING id`,
    );
    return rows.length > 0;
  }

  private async jobs(query: SQL): Promise<AgentJob[]> {
    return ((await execRaw(this.db, query)) as Row[]).map(decode);
  }
}

async function costOf(params: { db: DrizzleDb; thread: FileThread }): Promise<number> {
  const rows = (await execRaw(
    params.db,
    sql`SELECT coalesce(sum(cost_usd), 0)::float8 AS cost FROM agent_job
        WHERE ${inThread(params.thread)}`,
  )) as Array<{ cost: number }>;
  return Number(rows[0]!.cost);
}

function decode(row: Row): AgentJob {
  return {
    id: row.id,
    thread: { namespaceId: row.namespace_id, threadId: row.thread_id },
    kind: row.kind,
    title: row.title,
    input: row.input,
    status: row.status,
    epoch: Number(row.epoch),
    attempts: row.attempts,
    state: row.state,
    result: row.result,
    costUsd: Number(row.cost_usd),
    cancelRequested: row.cancel_requested,
    startedBy: row.started_by,
  };
}
