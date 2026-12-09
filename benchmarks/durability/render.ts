// ---------------------------------------------------------------------------
// Markdown rendering of a durability benchmark report.
// ---------------------------------------------------------------------------

import type { BackendName } from "./backends.ts";
import type { Environment } from "./environment.ts";
import {
  LATENCY_SCENARIOS,
  type BackendScenarioResults,
  type LatencyScenario,
  type ScenarioSizes,
} from "./scenarios.ts";
import { SIZING_WORKLOADS, type BackendSizing } from "./sizing.ts";

export interface WorkerThroughputResult {
  readonly scenario: {
    readonly name: string;
    readonly workers: number;
    readonly concurrency: number;
    readonly latencyRuns: number;
    readonly gapMs: number;
    readonly burstRuns: number;
  };
  readonly results: ReadonlyArray<{
    readonly mode: string;
    readonly p50: number;
    readonly p99: number;
    readonly runsPerSec?: number;
    readonly claimsPerTrigger: number;
    readonly wakeupsPerTrigger: number;
  }>;
}

export interface DurabilityReport {
  readonly environment: Environment;
  readonly mode: "full" | "quick";
  readonly sizes: ScenarioSizes;
  readonly backends: ReadonlyArray<{
    readonly name: BackendName;
    readonly version: string;
    readonly settings: string;
    readonly results: BackendScenarioResults;
  }>;
  readonly workers?: readonly WorkerThroughputResult[];
  readonly sizing?: readonly BackendSizing[];
}

const ms = (n: number): string =>
  n >= 100 ? n.toFixed(0) : n >= 10 ? n.toFixed(1) : n >= 0.01 ? n.toFixed(2) : n.toFixed(3);
const int = (n: number): string => Math.round(n).toLocaleString("en-US");

function table(params: {
  head: readonly string[];
  rows: readonly (readonly string[])[];
  /** Left-align every column (text tables); numeric columns align right otherwise. */
  text?: boolean;
}): string {
  const lines = [
    `| ${params.head.join(" | ")} |`,
    `| ${params.head.map((_, i) => (i === 0 || params.text ? "---" : "---:")).join(" | ")} |`,
    ...params.rows.map((r) => `| ${r.join(" | ")} |`),
  ];
  return lines.join("\n");
}

export function renderMarkdown(report: DurabilityReport): string {
  const env = report.environment;
  const out: string[] = [];
  out.push(
    `Measured ${env.date.slice(0, 10)} on commit \`${env.gitCommit}\` with \`bun run bench:durability\`` +
      (report.mode === "quick" ? " (quick mode)" : "") +
      ". These numbers describe one machine; compare runs on the same hardware, not across machines.",
  );
  out.push("");
  out.push(
    table({
      head: ["Environment", ""],
      text: true,
      rows: [
        ["CPU", `${env.cpu}, ${env.cores} cores, ${env.memoryGb} GB RAM`],
        ["OS", `${env.os} (${env.arch})`],
        ["Runtime", `Bun ${env.bun}`],
        ["Docker", env.docker],
        ...report.backends.map((b) => [b.name, `${b.version}: ${b.settings}`]),
      ],
    }),
  );
  out.push("");
  out.push(
    `Each latency scenario runs ${report.sizes.samples} workflows one after another (after ` +
      `${report.sizes.warmup} warm-up runs) through \`createWorkflowRunner\` in one process; ` +
      "step bodies do no work. Cells are p50 / p95 / p99 in milliseconds.",
  );
  out.push("");
  const names = report.backends.map((b) => b.name);
  const scenarios = Object.keys(LATENCY_SCENARIOS) as LatencyScenario[];
  out.push(
    table({
      head: ["Scenario", ...names],
      rows: [
        ...scenarios.map((s) => [
          LATENCY_SCENARIOS[s],
          ...report.backends.map((b) => {
            const l = b.results.latency[s];
            return `${ms(l.p50)} / ${ms(l.p95)} / ${ms(l.p99)}`;
          }),
        ]),
        [
          "journaled activity overhead, per activity (p50)",
          ...report.backends.map((b) => ms(b.results.journaledActivityOverheadMs)),
        ],
        [
          `throughput, 3-step runs/s (${report.sizes.throughputRuns} runs, ${report.sizes.throughputConcurrency} in flight)`,
          ...report.backends.map((b) => int(b.results.throughput.runsPerSec)),
        ],
      ],
    }),
  );
  if (report.workers && report.workers.length > 0) {
    out.push("");
    out.push(
      "Distributed workers (`bun run bench:zorya`): one in-process Zorya server on in-memory " +
        "stores, `ZoryaWorker`s over real HTTP and WebSocket connections, trivial 2-step runs. " +
        "Start latency is trigger request sent to first step running.",
    );
    out.push("");
    out.push(
      table({
        head: ["Fleet", "Mode", "Start p50 ms", "Start p99 ms", "Runs/s", "Claims/trigger"],
        rows: report.workers.flatMap((w) =>
          w.results.map((r) => [
            `${w.scenario.workers} workers x ${w.scenario.concurrency}`,
            r.mode,
            ms(r.p50),
            ms(r.p99),
            r.runsPerSec === undefined ? "-" : int(r.runsPerSec),
            r.claimsPerTrigger.toFixed(1),
          ]),
        ),
      }),
    );
  }
  return out.join("\n") + "\n";
}

export function renderSizingMarkdown(report: DurabilityReport): string {
  const sizing = report.sizing ?? [];
  const out: string[] = [];
  const env = report.environment;
  out.push(
    `Measured ${env.date.slice(0, 10)} on commit \`${env.gitCommit}\` with \`bun run bench:durability\`; ` +
      `${report.backends.find((b) => b.name === "postgres")?.version ?? "PostgreSQL"} and ` +
      `${report.backends.find((b) => b.name === "sqlite")?.version ?? "SQLite"}. ` +
      "Payloads are a few bytes; add your own inputs and results (stored as JSON text) on top.",
  );
  out.push("");
  out.push(
    table({
      head: [
        "Backend",
        "Workload",
        "Runs",
        "Rows / run",
        "Bytes / run, as written",
        "Bytes / run, compacted",
        "Rows left after retention",
      ],
      rows: sizing.flatMap((b) =>
        b.workloads.map((w) => [
          b.backend,
          SIZING_WORKLOADS[w.workload],
          int(w.runs),
          String(w.rowsPerRun),
          int(w.bytesPerRun),
          int(w.compactBytesPerRun),
          int(w.rowsAfterRetention),
        ]),
      ),
    }),
  );
  out.push("");
  out.push(
    table({
      head: ["Backend", "Bytes per journaled activity, as written", "Compacted"],
      rows: sizing.map((b) => [
        b.backend,
        int(b.bytesPerJournaledActivity),
        int(b.compactBytesPerJournaledActivity),
      ]),
    }),
  );
  for (const b of sizing) {
    out.push("");
    out.push(`Where the ${b.backend} bytes go (per run, as written):`);
    out.push("");
    const tables = [...new Set(b.workloads.flatMap((w) => w.tables.map((t) => t.table)))];
    out.push(
      table({
        head: ["Table", ...b.workloads.map((w) => w.workload)],
        rows: tables.map((t) => [
          `\`${t}\``,
          ...b.workloads.map((w) => {
            const row = w.tables.find((x) => x.table === t);
            if (!row) return "-";
            return `${(row.rows / w.runs).toFixed(1)} rows, ${int(row.bytes / w.runs)} B`;
          }),
        ]),
      }),
    );
  }
  return out.join("\n") + "\n";
}
