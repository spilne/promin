import { afterEach, describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import { AgentJobWorker, type AgentJobWorkerConfig } from "../agent-job-worker.ts";
import { agentJobStoreTestSuite } from "../agent-job-store-test-suite.ts";
import { InMemoryAgentJobStore } from "../in-memory-agent-job-store.ts";
import { JobFailedError, type AgentJob, type AgentJobContext } from "../types.ts";

agentJobStoreTestSuite(() => {
  const clock = FakeWallClock.create(1_000);
  return {
    store: new InMemoryAgentJobStore({ clock }),
    advance: async (ms) => void clock.advance(ms),
  };
});

const thread = { namespaceId: "n", threadId: "t" };
const workers: AgentJobWorker[] = [];
let clock: FakeWallClock;
let store: InMemoryAgentJobStore;
let reported: AgentJob[];

function setup() {
  clock = FakeWallClock.create(1_000);
  store = new InMemoryAgentJobStore({ clock });
  reported = [];
}

function worker(
  run: (context: AgentJobContext) => Promise<{ result: string; costUsd?: number }>,
  config: Partial<AgentJobWorkerConfig> = {},
): AgentJobWorker {
  const made = new AgentJobWorker({
    store,
    namespaceId: "n",
    handlers: [{ kind: "k", run }],
    report: async (job) => void reported.push(job),
    leaseMs: 8_000,
    clock,
    ...config,
  });
  workers.push(made);
  made.start();
  return made;
}

const add = (id = "a", maxCostUsd = 0) =>
  store.create({ job: { id, thread, kind: "k", title: id, input: null, maxCostUsd } });

/** Yields, and lets half a second pass each time, until `check` holds. */
async function until(check: () => boolean | Promise<boolean>): Promise<void> {
  for (let i = 0; i < 2_000; i++) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 0));
    clock.advance(500);
  }
  throw new Error("never happened");
}
const status = async (id = "a") => (await store.get({ id }))!.status;
const aborted = (signal: AbortSignal) =>
  new Promise<never>((_, reject) => {
    const stop = () => reject(signal.reason);
    if (signal.aborted) stop();
    else signal.addEventListener("abort", stop, { once: true });
  });

afterEach(async () => {
  await Promise.all(workers.splice(0).map((w) => w.stop()));
});

describe("AgentJobWorker", () => {
  it("runs a job far longer than its lease and reports it once", async () => {
    setup();
    await add();
    let release = () => {};
    let starts = 0;
    worker(async () => {
      starts++;
      await new Promise<void>((resolve) => (release = resolve));
      return { result: "rendered", costUsd: 2 };
    });
    const begin = clock.currentTimeMs();
    await until(() => clock.currentTimeMs() - begin > 60_000);
    release();
    await until(() => reported.length > 0);
    expect(starts).toBe(1);
    expect(reported).toHaveLength(1);
    expect(reported[0]).toMatchObject({ status: "done", result: "rendered", costUsd: 2 });
  });

  it("tries an unexpected error again, from the saved state", async () => {
    setup();
    await add();
    const seen: unknown[] = [];
    worker(async ({ job, saveState }) => {
      seen.push(job.state);
      if (job.state === null) {
        await saveState({ providerJob: "p1" });
        throw new Error("connection reset");
      }
      return { result: "ok" };
    });
    await until(async () => (await status()) === "done");
    expect(seen).toEqual([null, { providerJob: "p1" }]);
  });

  it("gives up after the last attempt, and at once when the job itself failed", async () => {
    setup();
    await add("a", 5);
    await add("b", 5);
    let starts = 0;
    worker(
      async ({ job }) => {
        if (job.id === "b") throw new JobFailedError({ message: "bad input", costUsd: 1 });
        starts++;
        throw new Error("still down");
      },
      { maxAttempts: 3 },
    );
    await until(async () => (await status("a")) === "failed" && (await status("b")) === "failed");
    expect(starts).toBe(3);
    // Nobody knows what "a" spent, so it counts in full.
    expect(await store.get({ id: "a" })).toMatchObject({ result: "still down", costUsd: 5 });
    expect(await store.get({ id: "b" })).toMatchObject({ result: "bad input", costUsd: 1 });
  });

  it("stops starting a job that takes its worker down", async () => {
    setup();
    await add();
    for (let i = 0; i < 3; i++) {
      await store.claim({ namespaceId: "n", kinds: ["k"], leaseMs: 0 });
    }
    let starts = 0;
    worker(async () => ({ result: String(++starts) }), { maxAttempts: 3 });
    await until(async () => (await status()) === "failed");
    expect(starts).toBe(0);
  });

  it("ends a cancelled job and does not wake the thread", async () => {
    setup();
    await add();
    worker(({ signal }) => aborted(signal));
    await until(async () => (await status()) === "running");
    await store.cancel({ id: "a" });
    await until(async () => (await status()) === "cancelled");
    expect(reported).toEqual([]);
  });

  it("hands its jobs over when it stops, without counting an attempt", async () => {
    setup();
    await add();
    const first = worker(({ signal }) => aborted(signal));
    await until(async () => (await status()) === "running");
    await first.stop();
    let attempts = 0;
    worker(async ({ job }) => {
      attempts = job.attempts;
      return { result: "ok" };
    });
    await until(async () => (await status()) === "done");
    expect(attempts).toBe(1);
  });

  it("leaves a job alone that another worker took", async () => {
    setup();
    await add();
    let release = () => {};
    let lost: unknown;
    worker(async ({ saveState }) => {
      await new Promise<void>((resolve) => (release = resolve));
      await saveState("late").catch((error: unknown) => (lost = error));
      return { result: "late" };
    });
    await until(async () => (await status()) === "running");
    // As if this worker had been paused for longer than its lease.
    await store.release({ id: "a", epoch: 1, delayMs: 0 });
    await store.claim({ namespaceId: "n", kinds: ["k"], leaseMs: 1e9 });
    release();
    await until(() => lost !== undefined);
    expect(String(lost)).toContain("owned by another worker");
    expect(await store.get({ id: "a" })).toMatchObject({ status: "running", state: null });
  });

  it("reports again when reporting failed", async () => {
    setup();
    await add();
    let calls = 0;
    worker(async () => ({ result: "ok" }), {
      report: async () => {
        if (++calls < 3) throw new Error("inbox is down");
      },
    });
    await until(() => calls >= 3);
    await until(async () => (await store.unreported({ namespaceId: "n", limit: 1 })).length === 0);
    expect(calls).toBe(3);
  });
});
