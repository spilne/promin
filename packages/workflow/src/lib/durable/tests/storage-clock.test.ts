// ---------------------------------------------------------------------------
// Durable timers on the storage's clock. The "database" (the in-memory
// store's clock) is the reference; workers and the scanner run on clocks
// skewed by five minutes either way. A two-minute sleep must wake after two
// minutes of database time, never earlier, without re-suspending in a loop,
// and a signal wait's deadline must not fire early on a fast worker.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { succeed } from "@spilne/perfect-core";
import { FakeWallClock } from "../../shared/wall-clock.ts";
import { DefaultSleepScanner } from "../../distributed/sleep-scanner.ts";
import { workflow } from "../durable-pipeline.ts";
import { InMemoryWorkflowStorage } from "../in-memory-storage.ts";
import { offsetClock, storageAlignedClock } from "../storage-clock.ts";
import { createWorkflowRunner } from "../workflow-runner.ts";

const T0 = Date.parse("2026-06-01T12:00:00Z");
const MIN = 60_000;

async function settle(rounds = 50): Promise<void> {
  for (let i = 0; i < rounds; i++) await new Promise((r) => setImmediate(r));
}

function napWorkflow(counter: { after: number }) {
  return workflow<number>({ name: "nap" })
    .step("before", ({ input }) => succeed(input))
    .sleep("nap", 2 * MIN)
    .step("after", ({ input }) => {
      counter.after++;
      return succeed(input);
    })
    .build();
}

describe("durable timers on the storage's clock", () => {
  it("a worker five minutes slow stamps a two-minute sleep on database time", async () => {
    const db = FakeWallClock.create(T0);
    const storage = new InMemoryWorkflowStorage({ clock: db });
    const slow = FakeWallClock.create(T0 - 5 * MIN);
    const counter = { after: 0 };
    const runner = createWorkflowRunner({ storage, clock: slow });

    await runner.runSafe({ workflow: napWorkflow(counter), workflowId: "n-1", input: 1 });
    const state = (await storage.loadWorkflow("n-1"))!;
    expect(state.steps["nap"]!.status).toBe("sleeping");
    expect(state.steps["nap"]!.wakeAt!.getTime()).toBe(T0 + 2 * MIN);
  });

  it("the scanner finds the sleep due only after two minutes of database time", async () => {
    const db = FakeWallClock.create(T0);
    const storage = new InMemoryWorkflowStorage({ clock: db });
    const counter = { after: 0 };
    await createWorkflowRunner({ storage, clock: db }).runSafe({
      workflow: napWorkflow(counter),
      workflowId: "n-2",
      input: 1,
    });

    const resumed: string[] = [];
    // A leader whose own clock runs five minutes fast.
    const fast = FakeWallClock.create(T0 + 5 * MIN);
    const scanner = new DefaultSleepScanner({
      storage,
      clock: fast,
      scanIntervalMs: 60 * MIN,
      wake: async (run) => {
        resumed.push(run.workflowId);
      },
    });
    void scanner.start();
    await settle();
    db.advance(1 * MIN);
    scanner.wake();
    await settle();
    expect(resumed).toEqual([]);

    db.advance(1 * MIN);
    scanner.wake();
    for (let i = 0; i < 200 && resumed.length === 0; i++) await settle(1);
    expect(resumed).toEqual(["n-2"]);
    await scanner.stop();
  });

  it("a slow worker resumes a due sleep and completes it instead of re-suspending", async () => {
    const db = FakeWallClock.create(T0);
    const storage = new InMemoryWorkflowStorage({ clock: db });
    const counter = { after: 0 };
    await createWorkflowRunner({ storage, clock: db }).runSafe({
      workflow: napWorkflow(counter),
      workflowId: "n-3",
      input: 1,
    });
    db.advance(2 * MIN);

    let suspends = 0;
    const suspend = storage.suspendWorkflow.bind(storage);
    storage.suspendWorkflow = async (params) => {
      suspends++;
      return suspend(params);
    };
    const slow = FakeWallClock.create(T0 - 5 * MIN);
    const r = await createWorkflowRunner({ storage, clock: slow }).runSafe({
      workflow: napWorkflow(counter),
      workflowId: "n-3",
      input: 1,
    });
    expect(r.error).toBeNull();
    expect(counter.after).toBe(1);
    expect(suspends).toBe(0);
    expect((await storage.loadWorkflow("n-3"))!.status).toBe("completed");
  });

  it("a fast worker does not time a signal wait out early", async () => {
    const db = FakeWallClock.create(T0);
    const storage = new InMemoryWorkflowStorage({ clock: db });
    const wf = workflow<number>({ name: "wait" })
      .step("before", ({ input }) => succeed(input))
      .waitForSignal("go", { signalName: "go", timeoutMs: 2 * MIN })
      .build();
    await createWorkflowRunner({ storage, clock: db }).runSafe({
      workflow: wf,
      workflowId: "s-1",
      input: 1,
    });
    db.advance(10_000);

    const fast = FakeWallClock.create(T0 + 5 * MIN);
    const r = await createWorkflowRunner({ storage, clock: fast }).runSafe({
      workflow: wf,
      workflowId: "s-1",
      input: 1,
    });
    expect((r.error as { _tag?: string } | null)?._tag).not.toBe("WorkflowTimeoutError");
    const state = (await storage.loadWorkflow("s-1"))!;
    expect(state.status).toBe("suspended");
    expect(state.steps["go"]!.status).toBe("waiting_for_signal");
  });
});

describe("storageAlignedClock", () => {
  it("shifts readings by the measured offset and keeps the worker's timers", async () => {
    const db = FakeWallClock.create(T0);
    const storage = new InMemoryWorkflowStorage({ clock: db });
    const worker = FakeWallClock.create(T0 - 5 * MIN);
    const aligned = await storageAlignedClock({ storage, clock: worker });
    expect(aligned.currentTimeMs()).toBe(T0);
    let fired = false;
    aligned.setTimeout(() => (fired = true), 1_000);
    worker.advance(1_000);
    expect(fired).toBe(true);
    expect(aligned.currentTimeMs()).toBe(T0 + 1_000);
  });

  it("returns the clock itself when there is no offset or no server time", async () => {
    const clock = FakeWallClock.create(T0);
    const same = new InMemoryWorkflowStorage({ clock });
    expect(await storageAlignedClock({ storage: same, clock })).toBe(clock);
    expect(await storageAlignedClock({ storage: {}, clock })).toBe(clock);
    expect(offsetClock({ clock, offsetMs: 5 }).currentTimeMs()).toBe(T0 + 5);
  });
});
