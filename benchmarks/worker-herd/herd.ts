// ---------------------------------------------------------------------------
// Idle cost of a worker fleet: K ZoryaWorkers attached to two clustered
// Zorya instances on one Postgres, with no work in the system. Counts the
// database's commits and row writes per second (pg_stat_database deltas)
// over a measuring window, after a warm-up that lets start-up registration
// settle, for each fleet size.
//
//   bun --conditions=@promin/source run benchmarks/worker-herd/herd.ts
//   HERD_K=0,30,200 HERD_WARMUP_S=20 HERD_WINDOW_S=120 HERD_WAKEUPS=1 bun ...
//
// Each worker hosts HERD_WORKFLOWS trivial workflows and runs with the
// client's defaults (presence every 10 s; claim polls, while its control
// socket is open, at the cadence the server names: 30 s ±20% when its
// wake-ups reach every worker, else 5 s). HERD_WAKEUPS=1 adds the cluster
// wake channel (PgWakeups). Docker is required (Postgres runs in a testcontainer).
// Results are printed and written to benchmarks/worker-herd/results/idle.md.
// ---------------------------------------------------------------------------

import { mkdirSync, writeFileSync } from "node:fs";
import path from "node:path";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import { succeed } from "@spilne/perfect-core";
import { workflow, type Workflow } from "@promin/workflow";
import {
  PgLeaderLeaseStore,
  PgWakeups,
  PgWorkflowAdvertisementRegistry,
  PgWorkflowStartQueue,
  PostgresWorkerRegistry,
  PostgresWorkflowStorage,
  PostgresWorkflowVersionRegistry,
  migrate,
  postgresJsListen,
} from "@promin/postgres";
import { QueuedWorkflows, ZoryaServer } from "@promin/zorya";
import { ZoryaClient, ZoryaWorker } from "@promin/zorya-client";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { GenericContainer, Wait, type StartedTestContainer } from "testcontainers";
import { POSTGRES_IMAGE } from "../durability/backends.ts";

const env = (name: string, fallback: string) => process.env[name] ?? fallback;
const FLEETS = env("HERD_K", "0,30,200").split(",").map(Number);
const WARMUP_S = Number(env("HERD_WARMUP_S", "20"));
const WINDOW_S = Number(env("HERD_WINDOW_S", "120"));
const WORKFLOWS = Number(env("HERD_WORKFLOWS", "10"));
const WAKEUPS = env("HERD_WAKEUPS", "1") === "1";
const INSTANCES = 2;

/** The 2026-12-07 measurement, before the idle-cost work (30 workers, 2 instances). */
const BASELINE = { k: 30, commitsPerS: 41, insertsPerS: 23 };
/** 2026-12-10, before the 30 s server-named poll and the one-statement presence (200 workers). */
const PREVIOUS = { k: 200, commitsPerS: 91.9, marginal: 0.404, insertsPerS: 0.27, updatesPerS: 227.1 };

interface Counters {
  readonly commits: number;
  readonly inserts: number;
  readonly updates: number;
  readonly deletes: number;
}

interface Result extends Counters {
  readonly k: number;
  readonly seconds: number;
  /** The window's most frequent statements, with calls. */
  readonly statements: ReadonlyArray<{ query: string; calls: number }>;
  /** Row writes per table in the window, busiest first. */
  readonly tables: ReadonlyArray<{ table: string; inserts: number; updates: number; deletes: number }>;
}

type TableCounters = Map<string, { inserts: number; updates: number; deletes: number }>;

async function tableCounters(sql: postgres.Sql): Promise<TableCounters> {
  const rows = await sql<{ relname: string; ins: string; upd: string; del: string }[]>`
    SELECT relname, n_tup_ins AS ins, n_tup_upd AS upd, n_tup_del AS del FROM pg_stat_user_tables`;
  return new Map(
    rows.map((r) => [r.relname, { inserts: Number(r.ins), updates: Number(r.upd), deletes: Number(r.del) }]),
  );
}

interface PostgresHandle {
  readonly container: StartedTestContainer;
  readonly url: string;
  readonly version: string;
}

/** Postgres with pg_stat_statements loaded, so the window's statements can be attributed. */
async function startPostgres(): Promise<PostgresHandle> {
  const container = await new GenericContainer(POSTGRES_IMAGE)
    .withExposedPorts(5432)
    .withEnvironment({ POSTGRES_USER: "b", POSTGRES_PASSWORD: "b", POSTGRES_DB: "b" })
    .withCommand(["postgres", "-c", "shared_preload_libraries=pg_stat_statements"])
    .withWaitStrategy(Wait.forLogMessage("database system is ready to accept connections", 2))
    .withStartupTimeout(180_000)
    .start();
  const url = `postgres://b:b@${container.getHost()}:${container.getMappedPort(5432)}/b`;
  const sql = postgres(url, { max: 1, onnotice: () => {} });
  const [row] = await sql<{ server_version: string }[]>`show server_version`;
  await sql.end();
  return { container, url, version: `PostgreSQL ${row!.server_version}` };
}

const quiet = { log: () => {}, warn: () => {}, error: (m: string) => console.error(m) };

const definitions: Workflow<unknown, unknown>[] = Array.from({ length: WORKFLOWS }, (_, i) =>
  workflow<number>({ name: `herd-${i}` })
    .step("only", ({ input }) => succeed(input))
    .build(),
);

async function counters(sql: postgres.Sql, database: string): Promise<Counters> {
  const [row] = await sql<
    { commits: string; inserts: string; updates: string; deletes: string }[]
  >`SELECT xact_commit AS commits, tup_inserted AS inserts, tup_updated AS updates,
           tup_deleted AS deletes
      FROM pg_stat_database WHERE datname = ${database}`;
  return {
    commits: Number(row!.commits),
    inserts: Number(row!.inserts),
    updates: Number(row!.updates),
    deletes: Number(row!.deletes),
  };
}

async function measure(params: { handle: PostgresHandle; k: number }): Promise<Result> {
  const { handle, k } = params;
  const database = `herd_${k}_${Date.now()}`;
  const admin = postgres(handle.url, { max: 1, onnotice: () => {} });
  await admin.unsafe(`CREATE DATABASE "${database}"`);
  const url = handle.url.replace(/\/b$/, `/${database}`);

  const pools: postgres.Sql[] = [];
  const pool = () => {
    const sql = postgres(url, { max: 10, onnotice: () => {} });
    pools.push(sql);
    return { sql, db: drizzle(sql) as unknown as DrizzleDb };
  };
  // Migrate on a connection of its own and close it: a backend's stats
  // reach pg_stat_database when it exits (or up to 10 s after it goes
  // idle), and the migration's catalog writes must not land in the window.
  const migrator = postgres(url, { max: 1, onnotice: () => {} });
  await migrate(drizzle(migrator) as unknown as DrizzleDb);
  await migrator.unsafe("CREATE EXTENSION IF NOT EXISTS pg_stat_statements");
  await migrator.end({ timeout: 2 });

  const servers: ZoryaServer[] = [];
  const urls: string[] = [];
  const channels: PgWakeups[] = [];
  for (let i = 0; i < INSTANCES; i++) {
    const instanceId = `instance-${i}`;
    const { db } = pool();
    const wakeups = WAKEUPS
      ? new PgWakeups({ db, connect: postgresJsListen({ url }), onError: () => {} })
      : undefined;
    if (wakeups) channels.push(wakeups);
    const storage = await PostgresWorkflowStorage.create({ db, instanceId });
    const workflows = new QueuedWorkflows({
      storage,
      workflowStarts: new PgWorkflowStartQueue({ db }),
      advertisements: new PgWorkflowAdvertisementRegistry({ db }),
      workerRegistry: await PostgresWorkerRegistry.create({ db, instanceId }),
      versionRegistry: new PostgresWorkflowVersionRegistry(db),
      cluster: {
        instanceId,
        leases: new PgLeaderLeaseStore({ db }),
        ...(wakeups && { wakeups }),
      },
    });
    const server = new ZoryaServer({ insecure: true, workflows, remoteWorkers: {}, logger: quiet });
    const listening = server.listen({ port: 0, hostname: "127.0.0.1" });
    await server.ready();
    servers.push(server);
    urls.push(`http://127.0.0.1:${listening.port}`);
  }

  const workers = Array.from(
    { length: k },
    (_, i) =>
      new ZoryaWorker({
        client: new ZoryaClient({ url: urls[i % INSTANCES]! }),
        workflows: definitions,
        workerId: `herd-worker-${i}`,
        onError: () => {},
      }),
  );
  for (const worker of workers) worker.start();
  await Promise.all(workers.map((w) => w.ready()));
  await Bun.sleep(WARMUP_S * 1_000);

  const probe = postgres(url, { max: 1, onnotice: () => {} });
  await probe.unsafe("SELECT pg_stat_statements_reset()");
  const tablesBefore = await tableCounters(probe);
  const before = await counters(admin, database);
  const startedAt = performance.now();
  await Bun.sleep(WINDOW_S * 1_000);
  const after = await counters(admin, database);
  const seconds = (performance.now() - startedAt) / 1_000;
  // Table stats are flushed by each backend within a second or so.
  await Bun.sleep(1_500);
  const tablesAfter = await tableCounters(probe);
  const statements = (
    await probe<{ query: string; calls: string }[]>`
      SELECT s.query, s.calls FROM pg_stat_statements s
        JOIN pg_database d ON d.oid = s.dbid
       WHERE d.datname = ${database} AND s.query NOT ILIKE '%pg_stat%'
       ORDER BY s.calls DESC LIMIT 12`
  ).map((r) => ({ query: r.query.replace(/\s+/g, " ").slice(0, 110), calls: Number(r.calls) }));
  await probe.end();
  const tables = [...tablesAfter]
    .map(([table, a]) => {
      const b = tablesBefore.get(table) ?? { inserts: 0, updates: 0, deletes: 0 };
      return {
        table,
        inserts: a.inserts - b.inserts,
        updates: a.updates - b.updates,
        deletes: a.deletes - b.deletes,
      };
    })
    .filter((t) => t.inserts + t.updates + t.deletes > 0)
    .sort((x, y) => y.inserts + y.updates + y.deletes - (x.inserts + x.updates + x.deletes));

  await Promise.all(workers.map((w) => w.stop({ timeoutMs: 1_000 }).catch(() => {})));
  for (const server of servers) await server.stop();
  for (const channel of channels) await channel.close();
  for (const sql of pools) await sql.end({ timeout: 2 });
  await admin.unsafe(`DROP DATABASE "${database}" WITH (FORCE)`);
  await admin.end();

  return {
    k,
    seconds,
    // The second counters read is one commit of the window.
    commits: after.commits - before.commits - 1,
    inserts: after.inserts - before.inserts,
    updates: after.updates - before.updates,
    deletes: after.deletes - before.deletes,
    tables,
    statements,
  };
}

const fmt = (n: number, digits = 2) =>
  n.toLocaleString("en-US", { minimumFractionDigits: digits, maximumFractionDigits: digits });

function render(params: { results: readonly Result[]; version: string; commit: string }): string {
  const { results, version, commit } = params;
  const idle = results.find((r) => r.k === 0);
  const date = new Date().toISOString().slice(0, 10);
  const lines = [
    `Measured ${date} on commit \`${commit}\` with \`bun run bench:herd\`; ${version}.`,
    `${INSTANCES} clustered Zorya instances${WAKEUPS ? " with the PgWakeups wake channel" : ""}, ` +
      `each worker hosting ${WORKFLOWS} workflows with the client's defaults (presence every 10 s; ` +
      `claim polls at the cadence the server names, ${WAKEUPS ? "30" : "5"} s ±20%); no work in ` +
      `the system; ${WARMUP_S} s warm-up, ` +
      `${WINDOW_S} s window. Counts are pg_stat_database deltas for the whole database, so ` +
      `they include the instances' own background loops (scanners, maintenance, leases).`,
    "",
    "| Workers | Commits / s | Commits / worker / s | Marginal commits / worker / s | Inserts / s | Updates / s | Deletes / s |",
    "| ---: | ---: | ---: | ---: | ---: | ---: | ---: |",
    `| ${BASELINE.k} (2026-12-07, before) | ${fmt(BASELINE.commitsPerS, 0)} | ` +
      `${fmt(BASELINE.commitsPerS / BASELINE.k)} | – | ${fmt(BASELINE.insertsPerS, 0)} | – | – |`,
    `| ${PREVIOUS.k} (2026-12-10, 5 s polls) | ${fmt(PREVIOUS.commitsPerS, 1)} | ` +
      `${fmt(PREVIOUS.commitsPerS / PREVIOUS.k, 3)} | ${fmt(PREVIOUS.marginal, 3)} | ` +
      `${fmt(PREVIOUS.insertsPerS, 2)} | ${fmt(PREVIOUS.updatesPerS, 1)} | – |`,
    ...results.map((r) => {
      const perS = r.commits / r.seconds;
      // Above the fleet-less instances' own cost, when K=0 was measured.
      const marginal =
        idle !== undefined && r.k > 0 ? fmt((perS - idle.commits / idle.seconds) / r.k, 3) : "–";
      return (
        `| ${r.k} | ${fmt(perS, 1)} | ${r.k > 0 ? fmt(perS / r.k, 3) : "–"} | ${marginal} | ` +
        `${fmt(r.inserts / r.seconds, 2)} | ${fmt(r.updates / r.seconds, 1)} | ` +
        `${fmt(r.deletes / r.seconds, 2)} |`
      );
    }),
    "",
    "Most frequent statements in the window (calls / s):",
    "",
    ...results.flatMap((r) => [
      `- ${r.k} workers: ` +
        r.statements
          .slice(0, 6)
          .map((st) => `${fmt(st.calls / r.seconds, 1)} \`${st.query.slice(0, 60)}…\``)
          .join("; "),
    ]),
    "",
  ];
  return lines.join("\n");
}

const handle = await startPostgres();
try {
  const results: Result[] = [];
  for (const k of FLEETS) {
    console.log(`measuring K=${k} (${WARMUP_S} s warm-up, ${WINDOW_S} s window)...`);
    const result = await measure({ handle, k });
    console.log(
      `K=${k}: ${fmt(result.commits / result.seconds, 1)} commits/s ` +
        `(${fmt(result.commits / result.seconds / k, 3)} per worker), ` +
        `${fmt(result.inserts / result.seconds)} inserts/s, ` +
        `${fmt(result.updates / result.seconds, 1)} updates/s`,
    );
    for (const st of result.statements) {
      console.log(`  ${fmt(st.calls / result.seconds)}/s  ${st.query}`);
    }
    for (const t of result.tables) {
      console.log(
        `  ${t.table}: ${fmt(t.inserts / result.seconds)} ins/s, ` +
          `${fmt(t.updates / result.seconds)} upd/s, ${fmt(t.deletes / result.seconds)} del/s`,
      );
    }
    results.push(result);
  }
  const commit = Bun.spawnSync(["git", "rev-parse", "--short", "HEAD"]).stdout.toString().trim();
  const out = render({ results, version: handle.version, commit });
  const dir = path.join(import.meta.dir, "results");
  mkdirSync(dir, { recursive: true });
  writeFileSync(path.join(dir, "idle.md"), out);
  console.log(`\n${out}`);
} finally {
  await handle.container.stop();
}
