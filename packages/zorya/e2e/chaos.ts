// ---------------------------------------------------------------------------
// Chaos run for worker-driven runs: one Zorya host on Postgres and two worker
// processes; N runs mixing plain steps, sleeps, signals and child workflows.
// Half-way through the triggers one worker is killed with SIGKILL; at three
// quarters Zorya itself is killed with SIGKILL and restarted. Every run must
// then complete with its expected result.
//
//   bun run chaos:zorya                                  # Postgres in a testcontainer
//   DATABASE_URL=postgres://… N=200 bun run chaos:zorya  # your own Postgres
//   CHAOS_OUT=benchmarks/durability/results bun run chaos:zorya
//
// Prints a JSON summary: runs started, processes killed, step bodies that
// ran more than once (at-least-once re-executions), runs that ran fresh
// again, lost runs (stuck or failed), runs with a wrong result, and the
// final consistency check. With CHAOS_OUT=<dir> it also writes
// `<dir>/chaos.json` and `<dir>/chaos.md`. Exits 1 when the check fails.
// E2E_VERBOSE=1 forwards the processes' stderr.
// ---------------------------------------------------------------------------

import { mkdirSync, readFileSync, rmSync } from "node:fs";
import os from "node:os";
import path from "node:path";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import { migrate, PostgresWorkflowStorage } from "@promin/postgres";
import { PostgresTestContainer } from "@promin/postgres/testing";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { Proc, freePort, sleep } from "./process-harness.ts";

const N = Number(process.env.N ?? 200);
const tag = `c${Date.now().toString(36)}`;

const HOST_ENV = {
  RECLAIM_MS: "10000",
  SCAN_MS: "500",
  MAINT_MS: "2000",
  GRACE_MS: "5000",
  ADV_TTL_MS: "30000",
  WORKER_TIMEOUT_MS: "15000",
};
/** Every step body appends a line here when it starts (see workflows.ts). */
const EFFECTS_FILE = path.join(os.tmpdir(), `promin-chaos-${tag}.log`);
const WORKER_ENV = {
  EFFECTS_FILE,
  LOCK_MS: "10000",
  CLAIM_HEARTBEAT_MS: "2500",
  POLL_MS: "250",
  HEARTBEAT_MS: "3000",
  LOCKED_RETRY_MS: "2000",
  CONCURRENCY: "20",
  QUIET: "1",
};

let container: PostgresTestContainer | undefined;
let url = process.env.DATABASE_URL;
if (!url) {
  container = new PostgresTestContainer({ startupTimeout: 180_000 });
  await container.start();
  url = container.url;
}
const PORT = Number(process.env.PORT ?? (await freePort()));
const base = `http://127.0.0.1:${PORT}`;

const sql = postgres(url, { max: 4, onnotice: () => {} });
const db = drizzle(sql) as unknown as DrizzleDb;
await migrate(db);
const storage = await PostgresWorkflowStorage.create({ db });
const [{ server_version: postgresVersion }] = await sql<
  { server_version: string }[]
>`show server_version`;

const startHost = async (): Promise<Proc> => {
  const h = new Proc({
    script: "host.ts",
    env: { ...HOST_ENV, DATABASE_URL: url, PORT: String(PORT), INSTANCE_ID: "chaos-host" },
  });
  await h.waitForLine(/READY/, 60_000);
  return h;
};
const startWorker = async (id: string): Promise<Proc> => {
  const w = new Proc({
    script: "worker.ts",
    env: { ...WORKER_ENV, ZORYA_URL: base, WORKER_ID: id },
  });
  await w.waitForLine(/READY/, 60_000);
  return w;
};
const post = async (p: string, body: unknown): Promise<void> => {
  for (let i = 0; ; i++) {
    try {
      const res = await fetch(`${base}${p}`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(body),
      });
      if (res.status < 300) return;
      if (i > 50) throw new Error(`${p}: ${res.status} ${await res.text()}`);
    } catch (err) {
      if (i > 50) throw err;
    }
    await sleep(200); // the host is down (restart) or not up yet
  }
};

const started = Date.now();
let host = await startHost();
const w1 = await startWorker("chaos-w1");
const w2 = await startWorker("chaos-w2");
const pidToWorker = new Map<number, string>([
  [w1.pid, "chaos-w1"],
  [w2.pid, "chaos-w2"],
]);
const killed: Array<{ process: string; signal: "SIGKILL"; afterTriggers: number }> = [];

/** id → expected result check. */
const expected = new Map<string, (result: unknown) => boolean>();
const kinds = { slow: 0, sleeper: 0, waiter: 0, parent: 0 };
const waiters: string[] = [];
for (let i = 0; i < N; i++) {
  const kind = i % 4;
  const id = `${tag}-${i}`;
  if (kind === 0) {
    await post("/api/workflows/e2e-slow/runs", {
      workflowId: id,
      input: { ms: 300 + (i % 7) * 200 },
    });
    expected.set(id, (r) => typeof (r as { pid?: number })?.pid === "number");
    kinds.slow++;
  } else if (kind === 1) {
    await post("/api/workflows/e2e-sleeper/runs", { workflowId: id, input: {} });
    expected.set(id, (r) => (r as { woke?: boolean })?.woke === true);
    kinds.sleeper++;
  } else if (kind === 2) {
    await post("/api/workflows/e2e-waiter/runs", { workflowId: id, input: { n: i } });
    expected.set(id, (r) => r === i + 1);
    waiters.push(id);
    kinds.waiter++;
  } else {
    await post("/api/workflows/e2e-parent/runs", { workflowId: id, input: { n: i, id } });
    expected.set(id, (r) => r === i * 2 + 1);
    kinds.parent++;
  }
  if (i === Math.floor(N / 2)) {
    await w1.kill9();
    killed.push({ process: "worker chaos-w1", signal: "SIGKILL", afterTriggers: i + 1 });
    console.error(`[chaos] SIGKILL worker chaos-w1 after ${i + 1} triggers`);
  }
  if (i === Math.floor((3 * N) / 4)) {
    await host.kill9();
    killed.push({ process: "zorya host", signal: "SIGKILL", afterTriggers: i + 1 });
    console.error(`[chaos] SIGKILL zorya after ${i + 1} triggers; restarting in 2s`);
    await sleep(2_000);
    host = await startHost();
  }
}
// Deliver every waiter's signal once it has parked (or right away: a
// delivery before the wait is picked up when the wait starts).
for (const id of waiters) {
  await post(`/api/runs/${id}/signal`, { signalName: "go", payload: { add: 1 } });
}
const triggeredAt = Date.now();

const deadline = Date.now() + Number(process.env.TIMEOUT_MS ?? 300_000);
let pending = [...expected.keys()];
while (pending.length > 0 && Date.now() < deadline) {
  const next: string[] = [];
  for (const id of pending) {
    const s = await storage.loadWorkflowStatus(id);
    if (s?.status !== "completed" && s?.status !== "failed") next.push(id);
  }
  pending = next;
  if (pending.length > 0) await sleep(1_000);
}

const wrongResult: string[] = [];
const failed: Array<{ id: string; error?: string }> = [];
const incompleteSteps: string[] = [];
const runsRestartedFresh: string[] = [];
const reExecuted: Array<{ id: string; step: string; executions: number; pids: number[] }> = [];
const runsTakenOver: string[] = [];
const byWorker: Record<string, number> = {};
let completed = 0;

// Step bodies that started more than once, from the effects log.
const starts = new Map<string, number[]>();
for (const line of readFileSync(EFFECTS_FILE, "utf8").split("\n")) {
  const [id, step, p] = line.split(" ");
  if (!id || !step || !p || !id.startsWith(`${tag}-`)) continue;
  const key = `${id} ${step}`;
  starts.set(key, [...(starts.get(key) ?? []), Number(p)]);
}
rmSync(EFFECTS_FILE, { force: true });
for (const [key, pids] of starts) {
  if (pids.length < 2) continue;
  const [id, step] = key.split(" ") as [string, string];
  reExecuted.push({ id, step, executions: pids.length, pids });
}

for (const [id, ok] of expected) {
  const run = await storage.loadWorkflow(id);
  if (run?.status === "completed") {
    completed++;
    if (!ok(run.result)) wrongResult.push(id);
    const notDone = Object.entries(run.steps).filter(([, s]) => s.status !== "completed");
    if (notDone.length > 0) incompleteSteps.push(id);
  } else if (run?.status === "failed") {
    failed.push({ id, ...(run.error !== undefined && { error: run.error }) });
  }
  if (run && run.run > 1) runsRestartedFresh.push(id);
  const workers = new Set<string>();
  for (const step of Object.values(run?.steps ?? {})) {
    const pid = (step.result as { pid?: number } | undefined)?.pid;
    if (typeof pid === "number") {
      const w = pidToWorker.get(pid) ?? `pid-${pid}`;
      workers.add(w);
      byWorker[w] = (byWorker[w] ?? 0) + 1;
    }
  }
  if (workers.size > 1) runsTakenOver.push(id);
}

const lost = [...pending, ...failed.map((f) => f.id)];
const consistent =
  completed === N &&
  wrongResult.length === 0 &&
  incompleteSteps.length === 0 &&
  runsRestartedFresh.length === 0 &&
  lost.length === 0;
const report = {
  date: new Date().toISOString(),
  environment: {
    cpu: os.cpus()[0]?.model ?? "unknown",
    cores: os.cpus().length,
    bun: Bun.version,
    postgres: `PostgreSQL ${postgresVersion}`,
    postgresSource: container ? "testcontainer postgres:17-alpine (fsync off)" : "DATABASE_URL",
  },
  topology: "1 Zorya host (Postgres stores) + 2 worker processes, 20 runs in flight per worker",
  runsStarted: N,
  runsByKind: kinds,
  processesKilled: killed,
  completed,
  /** Runs that never reached a terminal state (stuck) or failed. */
  lostRuns: lost,
  failed,
  wrongResult,
  /** Step bodies that started more than once: allowed (at-least-once), counted. */
  duplicateStepExecutions: reExecuted.reduce((sum, r) => sum + (r.executions - 1), 0),
  stepsReExecuted: reExecuted,
  /** Runs whose run number moved past 1 (a fresh re-run): must be none. */
  runsRestartedFresh,
  /** Runs started on the killed worker and finished on the other one. */
  runsTakenOver: runsTakenOver.length,
  stepsByWorker: byWorker,
  consistency: {
    ok: consistent,
    checks: [
      "every run completed",
      "every result matches its input",
      "every step of every completed run is completed",
      "no run was restarted as a fresh run",
    ],
    incompleteSteps,
  },
  triggerSeconds: Math.round((triggeredAt - started) / 100) / 10,
  totalSeconds: Math.round((Date.now() - started) / 100) / 10,
};
console.log(JSON.stringify(report, null, 2));

if (process.env.CHAOS_OUT) {
  const dir = path.resolve(process.env.CHAOS_OUT);
  mkdirSync(dir, { recursive: true });
  await Bun.write(path.join(dir, "chaos.json"), JSON.stringify(report, null, 2) + "\n");
  await Bun.write(path.join(dir, "chaos.md"), renderMarkdown());
}

function renderMarkdown(): string {
  const row = (k: string, v: string | number) => `| ${k} | ${v} |`;
  return (
    [
      `Run ${report.date.slice(0, 10)} with \`bun run chaos:zorya\` on ${report.environment.cpu} ` +
        `(${report.environment.cores} cores), Bun ${report.environment.bun}, ${report.environment.postgres}.`,
      "",
      "| | |",
      "| --- | --- |",
      row("Topology", report.topology),
      row(
        "Runs started",
        `${N} (${kinds.slow} two-step, ${kinds.sleeper} durable sleep, ${kinds.waiter} signal wait, ${kinds.parent} parent + child)`,
      ),
      row(
        "Processes killed",
        killed
          .map((k) => `${k.process} (${k.signal} after ${k.afterTriggers} triggers)`)
          .join("; "),
      ),
      row("Runs completed with the expected result", `${completed - wrongResult.length} / ${N}`),
      row("Lost runs (stuck or failed)", lost.length),
      row("Runs restarted from scratch", runsRestartedFresh.length),
      row(
        "Step bodies that ran more than once",
        `${report.duplicateStepExecutions} (in ${new Set(reExecuted.map((r) => r.id)).size} runs)`,
      ),
      row("Runs finished by the surviving worker after the kill", report.runsTakenOver),
      row("Consistency check", consistent ? "passed" : "FAILED"),
      row("Duration", `${report.totalSeconds} s`),
    ].join("\n") + "\n"
  );
}

await w2.stop();
await host.stop();
await sql.end({ timeout: 2 });
await container?.stop();
process.exit(consistent ? 0 : 1);
