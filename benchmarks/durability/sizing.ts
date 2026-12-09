// ---------------------------------------------------------------------------
// Storage growth per workflow run, per journaled activity and per agent
// turn, on Postgres and SQLite. Each workload runs N times into a fresh
// database; the harness records row counts and bytes per table before and
// after, compacts (VACUUM FULL / VACUUM) and measures again, then deletes
// every run through a `RetentionSweeper` and counts what is left.
//
// Payloads are tiny (numbers and short strings), so the bytes are the
// engine's fixed cost per row; real runs add their inputs, step results
// and activity results on top (JSON text).
// ---------------------------------------------------------------------------

import type { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { z } from "zod";
import { agentAction, tool, type LLMProvider, type LLMResponse } from "@promin/agent";
import {
  createWorkflowRunner,
  RetentionSweeper,
  type Workflow,
  type WorkflowStorage,
} from "@promin/workflow";
import { PostgresWorkflowStorage } from "@promin/postgres";
import { SqliteWorkflowStorage } from "@promin/sqlite";
import { createPostgresDatabase, openSqlite, type PostgresHandle } from "./backends.ts";
import { journaledWorkflow, linear3Workflow } from "./scenarios.ts";

export type SizingWorkload = "linear3" | "journaled0" | "journaled10" | "agentTurn";

export const SIZING_WORKLOADS: Record<SizingWorkload, string> = {
  linear3: "run of a 3-step linear workflow",
  journaled0: "run of one journaled step, 0 activities",
  journaled10: "run of one journaled step, 10 activities",
  agentTurn: "agent turn: model -> 1 tool call -> model answer (agentAction)",
};

export interface TableSize {
  readonly table: string;
  readonly rows: number;
  /** Table + indexes + TOAST (Postgres) / every page of the table and its indexes (SQLite). */
  readonly bytes: number;
}

export interface WorkloadSizing {
  readonly workload: SizingWorkload;
  readonly runs: number;
  /** Per table, growth over the empty database (tables that did not grow are left out). */
  readonly tables: readonly TableSize[];
  readonly rowsPerRun: number;
  /** As written, dead tuples / free pages included. */
  readonly bytesPerRun: number;
  /** After VACUUM FULL (Postgres) / VACUUM (SQLite): live data only. */
  readonly compactBytesPerRun: number;
  /** Rows left in run tables after a retention sweep deleted every run. */
  readonly rowsAfterRetention: number;
}

export interface BackendSizing {
  readonly backend: "postgres" | "sqlite";
  readonly workloads: readonly WorkloadSizing[];
  /** (journaled10 - journaled0) / 10. */
  readonly bytesPerJournaledActivity: number;
  readonly compactBytesPerJournaledActivity: number;
}

// -- Workloads -----------------------------------------------------------------

/**
 * A scripted model: asks for one `lookup` call, then answers once the tool
 * result is in the transcript. Stateless, so one instance serves every turn.
 */
const scriptedModel: LLMProvider = {
  chat: async (params): Promise<LLMResponse> => {
    const answered = params.messages.some((m) => m.role === "tool");
    if (answered) {
      return {
        content: "The order shipped yesterday.",
        finishReason: "stop",
        usage: { inputTokens: 120, outputTokens: 12 },
      };
    }
    return {
      content: null,
      toolCalls: [{ id: `call-${crypto.randomUUID()}`, name: "lookup", input: { id: "o-1" } }],
      finishReason: "tool_calls",
      usage: { inputTokens: 100, outputTokens: 20 },
    };
  },
};

const lookup = tool({
  name: "lookup",
  description: "Look up an order.",
  parameters: z.object({ id: z.string() }),
  execute: async ({ id }) => ({ id, status: "shipped" }),
});

const agentTurn = agentAction({
  name: "bench-agent",
  llm: scriptedModel,
  systemPrompt: "You answer questions about orders.",
  tools: { lookup },
});

function workloadRun(workload: SizingWorkload): {
  workflow: Workflow<unknown, unknown>;
  input: unknown;
} {
  switch (workload) {
    case "linear3":
      return { workflow: linear3Workflow as Workflow<unknown, unknown>, input: 1 };
    case "journaled0":
      return { workflow: journaledWorkflow(0) as Workflow<unknown, unknown>, input: 1 };
    case "journaled10":
      return { workflow: journaledWorkflow(10) as Workflow<unknown, unknown>, input: 1 };
    case "agentTurn":
      return {
        workflow: agentTurn as Workflow<unknown, unknown>,
        input: { task: "Where is order o-1?" },
      };
  }
}

async function runWorkload(params: {
  storage: WorkflowStorage;
  workload: SizingWorkload;
  runs: number;
}): Promise<void> {
  const runner = createWorkflowRunner({ storage: params.storage });
  const { workflow, input } = workloadRun(params.workload);
  let next = 0;
  await Promise.all(
    Array.from({ length: 10 }, async () => {
      while (next < params.runs) {
        const i = next++;
        await runner.run({ workflow, workflowId: `${params.workload}-${i}`, input });
      }
    }),
  );
}

async function purgeAll(storage: WorkflowStorage): Promise<void> {
  // Let every run age past the 1 ms policy on any clock involved.
  await new Promise((r) => setTimeout(r, 1_000));
  const sweeper = new RetentionSweeper({
    storage,
    retention: { completed: 1, failed: 1, cancelled: 1 },
    perSweepBudgetMs: 600_000,
  });
  const report = await sweeper.sweep();
  if (!report.complete) throw new Error("retention sweep did not finish");
}

// -- Measuring -----------------------------------------------------------------

type Snapshot = Map<string, { rows: number; bytes: number }>;

function diff(params: { before: Snapshot; after: Snapshot }): TableSize[] {
  const out: TableSize[] = [];
  for (const [table, a] of params.after) {
    const b = params.before.get(table) ?? { rows: 0, bytes: 0 };
    const rows = a.rows - b.rows;
    const bytes = a.bytes - b.bytes;
    if (rows !== 0 || bytes !== 0) out.push({ table, rows, bytes });
  }
  return out.sort((x, y) => y.bytes - x.bytes);
}

const sum = (sizes: readonly TableSize[], key: "rows" | "bytes"): number =>
  sizes.reduce((acc, t) => acc + t[key], 0);

interface SizingTarget {
  storage: WorkflowStorage;
  snapshot(): Promise<Snapshot>;
  compact(): Promise<void>;
  close(): Promise<void>;
}

async function measureWorkload(params: {
  target: SizingTarget;
  workload: SizingWorkload;
  runs: number;
}): Promise<WorkloadSizing> {
  const { target, workload, runs } = params;
  const empty = await target.snapshot();
  await runWorkload({ storage: target.storage, workload, runs });
  const written = diff({ before: empty, after: await target.snapshot() });
  await target.compact();
  const compact = diff({ before: empty, after: await target.snapshot() });
  await purgeAll(target.storage);
  const left = diff({ before: empty, after: await target.snapshot() });
  await target.close();
  const perRun = (n: number) => Math.round(n / runs);
  return {
    workload,
    runs,
    tables: written,
    rowsPerRun: Math.round((sum(written, "rows") / runs) * 10) / 10,
    bytesPerRun: perRun(sum(written, "bytes")),
    compactBytesPerRun: perRun(sum(compact, "bytes")),
    rowsAfterRetention: sum(left, "rows"),
  };
}

async function postgresTarget(params: {
  handle: PostgresHandle;
  name: string;
}): Promise<SizingTarget> {
  const { sql, db } = await createPostgresDatabase({
    handle: params.handle,
    name: params.name,
    poolSize: 10,
  });
  const storage = await PostgresWorkflowStorage.create({ db });
  return {
    storage,
    snapshot: async () => {
      const tables = await sql<{ schema: string; table: string; bytes: string }[]>`
        SELECT n.nspname AS schema, c.relname AS table,
               pg_total_relation_size(c.oid)::text AS bytes
        FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE c.relkind IN ('r', 'p')
          AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'drizzle')
          AND n.nspname NOT LIKE 'pg_toast%'`;
      const out: Snapshot = new Map();
      for (const t of tables) {
        const qualified = `"${t.schema}"."${t.table}"`;
        const [row] = await sql.unsafe<{ n: string }[]>(
          `SELECT count(*)::text AS n FROM ${qualified}`,
        );
        out.set(t.table, { rows: Number(row!.n), bytes: Number(t.bytes) });
      }
      return out;
    },
    compact: async () => {
      await sql.unsafe("VACUUM FULL");
    },
    close: async () => {
      await sql.end({ timeout: 2 });
    },
  };
}

function sqliteTarget(params: { dir: string; name: string }): SizingTarget {
  const db: Database = openSqlite(path.join(params.dir, `${params.name}.db`));
  const storage = SqliteWorkflowStorage.make({ db });
  return {
    storage,
    snapshot: async () => {
      db.run("PRAGMA wal_checkpoint(TRUNCATE)");
      const objects = db
        .query(
          "SELECT name, tbl_name AS tbl, type FROM sqlite_master WHERE type IN ('table','index')",
        )
        .all() as { name: string; tbl: string; type: string }[];
      const pages = db
        .query("SELECT name, sum(pgsize) AS bytes FROM dbstat GROUP BY name")
        .all() as {
        name: string;
        bytes: number;
      }[];
      const owner = new Map(objects.map((o) => [o.name, o.tbl]));
      const out: Snapshot = new Map();
      for (const o of objects) {
        if (o.type !== "table" || o.name.startsWith("sqlite_")) continue;
        const { n } = db.query(`SELECT count(*) AS n FROM "${o.name}"`).get() as { n: number };
        out.set(o.name, { rows: n, bytes: 0 });
      }
      for (const p of pages) {
        const table = owner.get(p.name) ?? p.name;
        const entry = out.get(table);
        if (entry) entry.bytes += p.bytes;
      }
      return out;
    },
    compact: async () => {
      db.run("VACUUM");
    },
    close: async () => {
      db.close();
    },
  };
}

function perActivity(params: {
  workloads: readonly WorkloadSizing[];
  key: "bytesPerRun" | "compactBytesPerRun";
}): number {
  const j0 = params.workloads.find((w) => w.workload === "journaled0");
  const j10 = params.workloads.find((w) => w.workload === "journaled10");
  if (!j0 || !j10) return Number.NaN;
  return Math.round((j10[params.key] - j0[params.key]) / 10);
}

export async function measureSizing(params: {
  readonly postgres?: PostgresHandle;
  readonly sqlite: boolean;
  readonly runs: number;
  readonly agentTurns: number;
  readonly log: (line: string) => void;
}): Promise<BackendSizing[]> {
  const out: BackendSizing[] = [];
  const workloads = Object.keys(SIZING_WORKLOADS) as SizingWorkload[];
  const runsFor = (w: SizingWorkload) => (w === "agentTurn" ? params.agentTurns : params.runs);
  const report = (backend: string, w: WorkloadSizing) =>
    params.log(
      `  ${backend.padEnd(8)} ${w.workload.padEnd(12)} ${String(w.rowsPerRun).padStart(5)} rows/run  ` +
        `${String(w.bytesPerRun).padStart(7)} B/run written  ${String(w.compactBytesPerRun).padStart(7)} B/run compacted  ` +
        `${w.rowsAfterRetention} rows left after retention`,
    );
  if (params.postgres) {
    const results: WorkloadSizing[] = [];
    for (const workload of workloads) {
      const target = await postgresTarget({
        handle: params.postgres,
        name: `sizing_${workload.toLowerCase()}`,
      });
      const w = await measureWorkload({ target, workload, runs: runsFor(workload) });
      report("postgres", w);
      results.push(w);
    }
    out.push({
      backend: "postgres",
      workloads: results,
      bytesPerJournaledActivity: perActivity({ workloads: results, key: "bytesPerRun" }),
      compactBytesPerJournaledActivity: perActivity({
        workloads: results,
        key: "compactBytesPerRun",
      }),
    });
  }
  if (params.sqlite) {
    const dir = mkdtempSync(path.join(tmpdir(), "promin-sizing-"));
    try {
      const results: WorkloadSizing[] = [];
      for (const workload of workloads) {
        const target = sqliteTarget({ dir, name: workload });
        const w = await measureWorkload({ target, workload, runs: runsFor(workload) });
        report("sqlite", w);
        results.push(w);
      }
      out.push({
        backend: "sqlite",
        workloads: results,
        bytesPerJournaledActivity: perActivity({ workloads: results, key: "bytesPerRun" }),
        compactBytesPerJournaledActivity: perActivity({
          workloads: results,
          key: "compactBytesPerRun",
        }),
      });
    } finally {
      rmSync(dir, { recursive: true, force: true });
    }
  }
  return out;
}
