// ---------------------------------------------------------------------------
// Storage-backed workflow scenarios for the durability benchmark. Each one
// runs real workflows through `createWorkflowRunner` on a given storage and
// reports latency percentiles or throughput. Step bodies do no work, so the
// numbers are the engine's and the storage's cost per run.
// ---------------------------------------------------------------------------

import { succeed } from "@spilne/perfect-core";
import {
  createWorkflowRunner,
  workflow,
  WorkflowSuspendedError,
  type WorkflowRunner,
  type WorkflowStorage,
} from "@promin/workflow";
import { sampleLatency, type LatencySummary } from "./stats.ts";

export interface ScenarioSizes {
  /** Timed samples per latency scenario. */
  readonly samples: number;
  /** Untimed warm-up calls before each latency scenario. */
  readonly warmup: number;
  /** Runs in the throughput scenario. */
  readonly throughputRuns: number;
  /** Runs in flight at once in the throughput scenario. */
  readonly throughputConcurrency: number;
}

export const FULL_SIZES: ScenarioSizes = {
  samples: 300,
  warmup: 20,
  throughputRuns: 2_000,
  throughputConcurrency: 50,
};
export const QUICK_SIZES: ScenarioSizes = {
  samples: 60,
  warmup: 5,
  throughputRuns: 300,
  throughputConcurrency: 20,
};

/** Activities in the journaled-activity scenario. */
export const JOURNALED_ACTIVITIES = 10;
/** Branches of the wide-DAG scenario. */
export const WIDE_BRANCHES = 10;
/** Elements of the mapOver scenario. */
export const MAP_ELEMENTS = 100;

export interface BackendScenarioResults {
  readonly latency: Record<LatencyScenario, LatencySummary>;
  /** Per-activity cost: (journaled-10 p50 - journaled-0 p50) / 10, in ms. */
  readonly journaledActivityOverheadMs: number;
  readonly throughput: {
    readonly runs: number;
    readonly concurrency: number;
    readonly seconds: number;
    readonly runsPerSec: number;
  };
}

export type LatencyScenario =
  | "linear3"
  | "linear3NoAttempts"
  | "wide10"
  | "mapOver100"
  | "journaled0"
  | "journaled10"
  | "signalResume"
  | "sleepResume";

export const LATENCY_SCENARIOS: Record<LatencyScenario, string> = {
  linear3: "linear workflow, 3 steps: start to complete",
  linear3NoAttempts: "same, step-attempt rows off",
  wide10: `wide DAG: 1 step + ${WIDE_BRANCHES} parallel branches`,
  mapOver100: `mapOver, ${MAP_ELEMENTS} elements`,
  journaled0: "journaled step, 0 activities",
  journaled10: `journaled step, ${JOURNALED_ACTIVITIES} activities`,
  signalResume: "signal resume: deliver signal + resume to complete",
  sleepResume: "sleep resume: resume a due sleep to complete",
};

// -- Workflows ---------------------------------------------------------------

const linear3 = workflow<number>({ name: "bench-linear-3" })
  .step("a", ({ input }) => succeed(input + 1))
  .step("b", ({ prev }) => succeed(prev + 1))
  .step("c", ({ prev }) => succeed(prev + 1))
  .build();

const wideBranches: Record<string, (p: { prev: number }) => ReturnType<typeof succeed<number>>> =
  {};
for (let i = 0; i < WIDE_BRANCHES; i++) wideBranches[`b${i}`] = ({ prev }) => succeed(prev + i);
const wide10 = workflow<number>({ name: "bench-wide-10" })
  .step("root", ({ input }) => succeed(input))
  .parallel("fork", wideBranches)
  .build();

const mapOver100 = workflow<number>({ name: "bench-map-100" })
  .step("source", ({ input }) => succeed(Array.from({ length: MAP_ELEMENTS }, (_, i) => i + input)))
  .mapOver("double", { array: "source" }, (n) => succeed(n * 2))
  .build();

export function journaledWorkflow(activities: number) {
  return workflow<number>({ name: `bench-journaled-${activities}` })
    .journaled("body", function* (ctx) {
      let total = 0;
      for (let i = 0; i < activities; i++) {
        total += yield* ctx.activity(`a${i}`, async () => i);
      }
      return total;
    })
    .build();
}
const journaled0 = journaledWorkflow(0);
const journaled10 = journaledWorkflow(JOURNALED_ACTIVITIES);

const signalled = workflow<number>({ name: "bench-signal" })
  .step("before", ({ input }) => succeed(input))
  .waitForSignal<{ add: number }, "go">("go", { signalName: "go" })
  .step("after", ({ prev }) => succeed(prev.add))
  .build();

/** Sleeps 1 ms: the first run suspends, the resume finds the sleep due. */
const sleeper = workflow<number>({ name: "bench-sleep" })
  .step("before", ({ input }) => succeed(input))
  .sleep("nap", 1)
  .step("after", ({ prev }) => succeed(prev + 1))
  .build();

export { linear3 as linear3Workflow };

// -- Storage wrappers ----------------------------------------------------------

const ATTEMPT_METHODS = new Set<PropertyKey>(["saveStepAttempt", "loadStepAttempts"]);

/**
 * The storage without its `stepAttempts` capability, so the runner writes
 * no attempt rows (capabilities are detected by method presence).
 */
export function withoutStepAttempts(storage: WorkflowStorage): WorkflowStorage {
  return new Proxy(storage, {
    get(target, key) {
      if (ATTEMPT_METHODS.has(key)) return undefined;
      const value: unknown = Reflect.get(target, key, target);
      return typeof value === "function" ? value.bind(target) : value;
    },
    has(target, key) {
      return !ATTEMPT_METHODS.has(key) && Reflect.has(target, key);
    },
  });
}

// -- Runner --------------------------------------------------------------------

let seq = 0;
const nextId = (prefix: string): string => `${prefix}-${process.pid}-${++seq}`;

async function expectSuspended(params: {
  runner: WorkflowRunner;
  run: () => ReturnType<WorkflowRunner["runSafe"]>;
}): Promise<void> {
  const { error } = await params.run();
  if (!(error instanceof WorkflowSuspendedError)) {
    throw new Error(`expected the run to suspend, got ${error ? String(error) : "completion"}`);
  }
}

export async function runScenarios(params: {
  readonly storage: () => Promise<WorkflowStorage>;
  readonly sizes: ScenarioSizes;
  readonly log: (line: string) => void;
}): Promise<BackendScenarioResults> {
  const { sizes, log } = params;
  const storage = await params.storage();
  const runner = createWorkflowRunner({ storage });
  const noAttempts = createWorkflowRunner({ storage: withoutStepAttempts(storage) });
  const latency = {} as Record<LatencyScenario, LatencySummary>;
  const sample = async (
    name: LatencyScenario,
    fn: (i: number) => Promise<number | void>,
  ): Promise<void> => {
    latency[name] = await sampleLatency({ samples: sizes.samples, warmup: sizes.warmup, fn });
    log(
      `  ${name.padEnd(18)} p50 ${latency[name].p50.toFixed(2).padStart(8)} ms  ` +
        `p95 ${latency[name].p95.toFixed(2).padStart(8)} ms  p99 ${latency[name].p99.toFixed(2).padStart(8)} ms`,
    );
  };

  await sample("linear3", async () => {
    await runner.run({ workflow: linear3, workflowId: nextId("linear"), input: 1 });
  });
  await sample("linear3NoAttempts", async () => {
    await noAttempts.run({ workflow: linear3, workflowId: nextId("linear-na"), input: 1 });
  });
  await sample("wide10", async () => {
    await runner.run({ workflow: wide10, workflowId: nextId("wide"), input: 1 });
  });
  await sample("mapOver100", async () => {
    await runner.run({ workflow: mapOver100, workflowId: nextId("map"), input: 1 });
  });
  await sample("journaled0", async () => {
    await runner.run({ workflow: journaled0, workflowId: nextId("j0"), input: 1 });
  });
  await sample("journaled10", async () => {
    await runner.run({ workflow: journaled10, workflowId: nextId("j10"), input: 1 });
  });
  await sample("signalResume", async () => {
    const workflowId = nextId("signal");
    await expectSuspended({
      runner,
      run: () => runner.runSafe({ workflow: signalled, workflowId, input: 1 }),
    });
    const start = performance.now();
    await storage.deliverSignal({ workflowId, signalName: "go", payload: { add: 1 } });
    await runner.run({ workflow: signalled, workflowId, input: 1 });
    return performance.now() - start;
  });
  await sample("sleepResume", async () => {
    const workflowId = nextId("sleep");
    await expectSuspended({
      runner,
      run: () => runner.runSafe({ workflow: sleeper, workflowId, input: 1 }),
    });
    await new Promise((r) => setTimeout(r, 2));
    const start = performance.now();
    await runner.run({ workflow: sleeper, workflowId, input: 1 });
    return performance.now() - start;
  });

  const journaledActivityOverheadMs =
    Math.round(((latency.journaled10.p50 - latency.journaled0.p50) / JOURNALED_ACTIVITIES) * 1000) /
    1000;

  // Throughput: `throughputRuns` linear runs, `throughputConcurrency` in flight.
  const runs = sizes.throughputRuns;
  let next = 0;
  const start = performance.now();
  await Promise.all(
    Array.from({ length: sizes.throughputConcurrency }, async () => {
      while (next < runs) {
        next++;
        await runner.run({ workflow: linear3, workflowId: nextId("tput"), input: 1 });
      }
    }),
  );
  const seconds = (performance.now() - start) / 1000;
  const throughput = {
    runs,
    concurrency: sizes.throughputConcurrency,
    seconds: Math.round(seconds * 100) / 100,
    runsPerSec: Math.round(runs / seconds),
  };
  log(
    `  throughput         ${throughput.runsPerSec} runs/s (${runs} runs, ${throughput.concurrency} in flight)`,
  );
  return { latency, journaledActivityOverheadMs, throughput };
}
