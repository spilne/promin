// ---------------------------------------------------------------------------
// Durability benchmark: storage-backed latency and throughput per backend,
// distributed worker throughput, and storage growth per run.
//
//   bun run bench:durability                      # everything (Docker for Postgres/Redis)
//   bun run bench:durability -- --quick           # smaller samples
//   bun run bench:durability -- --backends=memory,sqlite --no-workers --no-sizing
//   bun run bench:durability -- --out=/tmp/bench  # write elsewhere
//   bun run bench:durability -- --render-only     # re-render the markdown from the JSON
//
// Writes `<out>/durability.json` (machine-readable), `<out>/durability.md`
// (latency and throughput tables) and `<out>/sizing.md` (storage growth).
// The default `<out>` is `benchmarks/durability/results`, the copy the
// documentation embeds.
// ---------------------------------------------------------------------------

import { mkdirSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import {
  BACKENDS,
  startBackend,
  startPostgresContainer,
  type BackendName,
  type PostgresHandle,
} from "./backends.ts";
import { collectEnvironment } from "./environment.ts";
import {
  renderMarkdown,
  renderSizingMarkdown,
  type DurabilityReport,
  type WorkerThroughputResult,
} from "./render.ts";
import { FULL_SIZES, QUICK_SIZES, runScenarios } from "./scenarios.ts";
import { measureSizing } from "./sizing.ts";

const ROOT = path.resolve(import.meta.dir, "../..");

function flag(name: string): string | undefined {
  const prefix = `--${name}=`;
  return process.argv.find((a) => a.startsWith(prefix))?.slice(prefix.length);
}
const has = (name: string): boolean => process.argv.includes(`--${name}`);

const quick = has("quick");
const sizes = quick ? QUICK_SIZES : FULL_SIZES;
const backends = (flag("backends")?.split(",") ?? [...BACKENDS]) as BackendName[];
for (const b of backends) {
  if (!BACKENDS.includes(b)) throw new Error(`unknown backend ${b}; one of ${BACKENDS.join(", ")}`);
}
const outDir = path.resolve(flag("out") ?? path.join(ROOT, "benchmarks/durability/results"));
const log = (line: string): void => console.log(line);

async function writeMarkdown(report: DurabilityReport): Promise<void> {
  await Bun.write(path.join(outDir, "durability.md"), renderMarkdown(report));
  if (report.sizing) await Bun.write(path.join(outDir, "sizing.md"), renderSizingMarkdown(report));
}

if (has("render-only")) {
  await writeMarkdown(
    (await Bun.file(path.join(outDir, "durability.json")).json()) as DurabilityReport,
  );
  log(`rendered ${outDir}/durability.md`);
  process.exit(0);
}

const environment = collectEnvironment();
log(
  `durability bench: ${environment.cpu} (${environment.cores} cores), Bun ${environment.bun}` +
    (quick ? ", quick mode" : ""),
);

const report: {
  -readonly [K in keyof DurabilityReport]: DurabilityReport[K];
} = { environment, mode: quick ? "quick" : "full", sizes, backends: [] };

for (const name of backends) {
  log(`\n[${name}] starting`);
  const backend = await startBackend(name);
  try {
    log(`[${name}] ${backend.version}`);
    const results = await runScenarios({ storage: () => backend.storage(), sizes, log });
    report.backends = [
      ...report.backends,
      { name, version: backend.version, settings: backend.settings, results },
    ];
  } finally {
    await backend.stop();
  }
}

if (!has("no-workers")) {
  log("\n[workers] bun run bench:zorya (small fleet)");
  const file = path.join(tmpdir(), `promin-worker-bench-${process.pid}.json`);
  const child = Bun.spawn(
    [
      "bun",
      "--conditions=@promin/source",
      "run",
      path.join(ROOT, "packages/zorya/src/lib/worker-throughput.bench.ts"),
    ],
    {
      cwd: ROOT,
      env: {
        ...process.env,
        BENCH_JSON: file,
        FLEET_RUNS: "0",
        ...(quick && { LATENCY_RUNS: "50", RUNS: "200" }),
      },
      stdout: "inherit",
      stderr: "inherit",
    },
  );
  if ((await child.exited) !== 0) throw new Error("worker throughput bench failed");
  report.workers = (await Bun.file(file).json()) as WorkerThroughputResult[];
  rmSync(file, { force: true });
}

if (!has("no-sizing")) {
  const wantPostgres = backends.includes("postgres");
  const wantSqlite = backends.includes("sqlite");
  if (wantPostgres || wantSqlite) {
    log("\n[sizing] storage growth per run");
    let pg: PostgresHandle | undefined;
    try {
      if (wantPostgres) pg = await startPostgresContainer();
      report.sizing = await measureSizing({
        ...(pg && { postgres: pg }),
        sqlite: wantSqlite,
        runs: quick ? 200 : 1_000,
        agentTurns: quick ? 50 : 200,
        log,
      });
    } finally {
      await pg?.container.stop();
    }
  }
}

mkdirSync(outDir, { recursive: true });
await Bun.write(path.join(outDir, "durability.json"), JSON.stringify(report, null, 2) + "\n");
await writeMarkdown(report);
log(`\nwrote ${outDir}/durability.{json,md}`);
process.exit(0);
