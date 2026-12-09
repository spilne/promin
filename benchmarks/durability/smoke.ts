// ---------------------------------------------------------------------------
// Regression smoke check for the durability benchmark: the quick scenarios
// against generous limits (roughly 10x the reference numbers in
// `results/durability.md`), so only an order-of-magnitude regression fails
// it. Timing-sensitive, so it is not part of `bun run ci`.
//
//   bun run bench:durability:smoke                               # memory + SQLite, no Docker
//   bun run bench:durability:smoke -- --backends=memory,sqlite,postgres,redis
//
// Exits 1 and lists every limit exceeded.
// ---------------------------------------------------------------------------

import { BACKENDS, startBackend, type BackendName } from "./backends.ts";
import { QUICK_SIZES, runScenarios, type BackendScenarioResults } from "./scenarios.ts";

interface Limits {
  /** Max p50 of the 3-step linear run, ms. */
  readonly linearP50Ms: number;
  /** Max p50 of signal delivery + resume, ms. */
  readonly signalResumeP50Ms: number;
  /** Max cost per journaled activity, ms. */
  readonly journaledActivityMs: number;
  /** Min 3-step runs per second. */
  readonly minRunsPerSec: number;
}

const LIMITS: Record<BackendName, Limits> = {
  memory: { linearP50Ms: 2, signalResumeP50Ms: 2, journaledActivityMs: 0.5, minRunsPerSec: 2_000 },
  sqlite: { linearP50Ms: 10, signalResumeP50Ms: 10, journaledActivityMs: 2, minRunsPerSec: 200 },
  postgres: {
    linearP50Ms: 150,
    signalResumeP50Ms: 100,
    journaledActivityMs: 20,
    minRunsPerSec: 60,
  },
  redis: { linearP50Ms: 50, signalResumeP50Ms: 40, journaledActivityMs: 7, minRunsPerSec: 150 },
};

function violations(params: { limits: Limits; results: BackendScenarioResults }): string[] {
  const { limits, results } = params;
  const out: string[] = [];
  const check = (what: string, value: number, ok: boolean, limit: string) => {
    if (!ok) out.push(`${what} ${value} (limit ${limit})`);
  };
  check(
    "linear3 p50 ms",
    results.latency.linear3.p50,
    results.latency.linear3.p50 <= limits.linearP50Ms,
    `<= ${limits.linearP50Ms}`,
  );
  check(
    "signalResume p50 ms",
    results.latency.signalResume.p50,
    results.latency.signalResume.p50 <= limits.signalResumeP50Ms,
    `<= ${limits.signalResumeP50Ms}`,
  );
  check(
    "journaled ms/activity",
    results.journaledActivityOverheadMs,
    results.journaledActivityOverheadMs <= limits.journaledActivityMs,
    `<= ${limits.journaledActivityMs}`,
  );
  check(
    "runs/s",
    results.throughput.runsPerSec,
    results.throughput.runsPerSec >= limits.minRunsPerSec,
    `>= ${limits.minRunsPerSec}`,
  );
  return out;
}

const arg = process.argv.find((a) => a.startsWith("--backends="))?.slice("--backends=".length);
const backends = (arg?.split(",") ?? ["memory", "sqlite"]) as BackendName[];
for (const b of backends) {
  if (!BACKENDS.includes(b)) throw new Error(`unknown backend ${b}; one of ${BACKENDS.join(", ")}`);
}

const failures: string[] = [];
for (const name of backends) {
  console.log(`[${name}]`);
  const backend = await startBackend(name);
  try {
    const results = await runScenarios({
      storage: () => backend.storage(),
      sizes: QUICK_SIZES,
      log: (line) => console.log(line),
    });
    for (const v of violations({ limits: LIMITS[name], results })) failures.push(`${name}: ${v}`);
  } finally {
    await backend.stop();
  }
}
if (failures.length > 0) {
  console.error(`\ndurability smoke check failed:\n  ${failures.join("\n  ")}`);
  process.exit(1);
}
console.log("\ndurability smoke check passed");
process.exit(0);
