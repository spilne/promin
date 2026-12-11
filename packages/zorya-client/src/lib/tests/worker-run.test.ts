// ---------------------------------------------------------------------------
// ZoryaWorker.run: a run started in-process holds one of the worker's
// slots like a claimed run, `stop` waits for it (and abandons it at the
// deadline), only hosted workflows run, default ids never collide, and
// Zorya creates the run (the start route) before the worker drives it.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { FakeWallClock, InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import { InMemoryWorkerRegistry } from "@promin/workflow/distributed";
import { DEFAULT_WORKER_STEP_TIMEOUT_MS, ZoryaWorker } from "../worker.ts";
import type { ZoryaClient } from "../zorya-client.ts";

async function flush(): Promise<void> {
  for (let i = 0; i < 20; i++) await Promise.resolve();
}

/** A workflow whose one step waits until the test opens its gate. */
function gated(name: string) {
  let open!: () => void;
  const gate = new Promise<void>((resolve) => (open = resolve));
  let started = 0;
  const def = workflow<null>({ name })
    .step("wait", async () => {
      started++;
      await gate;
      return "done";
    })
    .build();
  return { def, open, started: () => started };
}

type StartWorkerRunParams = Parameters<ZoryaClient["startWorkerRun"]>[0];

function setup(params: {
  concurrency: number;
  workflows: ReturnType<typeof gated>["def"][];
  /** Refuse every start, as the route does when the policy refuses the worker. */
  refuseStarts?: boolean;
}) {
  const clock = FakeWallClock.create(0);
  const storage = new InMemoryWorkflowStorage({ clock });
  const registry = new InMemoryWorkerRegistry({ clock });
  const claimLimits: number[] = [];
  const starts: StartWorkerRunParams[] = [];
  const client = {
    // The start route: creates the run with its input, idempotent by id.
    startWorkerRun: async (p: StartWorkerRunParams) => {
      starts.push(p);
      if (params.refuseStarts) {
        throw new Error("ZoryaClient.startWorkerRun failed: 403 run_start_refused");
      }
      const created = await storage.createWorkflow({
        workflowId: p.workflowId,
        workflowName: p.workflowName,
        input: p.input,
        runSource: p.runSource ?? "api",
        runSourceId: p.workerId,
        ...(p.version !== undefined && { version: p.version }),
      });
      return { workflowId: p.workflowId, ...(!created.created && { existing: true }) };
    },
    url: "http://zorya.test",
    storage,
    workerRegistry: registry,
    advertise: async () => {},
    touchPresence: async () => ({ registered: true, advertised: true }),
    unadvertise: async () => {},
    claimWorkflowStarts: async (p: { limit: number }) => {
      claimLimits.push(p.limit);
      return [];
    },
  } as unknown as ZoryaClient;
  const worker = new ZoryaWorker({
    client,
    workflows: params.workflows,
    workerId: "w-run",
    clock,
    concurrency: params.concurrency,
    controlSocket: false,
    pollWorkflowStarts: { intervalMs: 1_000, jitter: 0 },
  });
  return { clock, worker, storage, registry, claimLimits, starts };
}

describe("ZoryaWorker.run", () => {
  it("holds a slot: claims take only the free ones, and a run waits for a slot", async () => {
    const a = gated("a");
    const { clock, worker, claimLimits } = setup({ concurrency: 2, workflows: [a.def] });
    worker.start();
    await worker.ready();

    const first = worker.run({ workflow: "a", workflowId: "a-1" });
    await flush();
    expect(worker.activeCount).toBe(1);
    claimLimits.length = 0;
    clock.advance(1_000);
    await flush();
    expect(claimLimits).toEqual([1]);

    const second = worker.run({ workflow: "a", workflowId: "a-2" });
    const third = worker.run({ workflow: "a", workflowId: "a-3" });
    await flush();
    // Two slots: the third waits, and no claim goes out while they're busy.
    expect(worker.activeCount).toBe(2);
    expect(a.started()).toBe(2);
    claimLimits.length = 0;
    clock.advance(1_000);
    await flush();
    expect(claimLimits).toEqual([]);

    a.open();
    expect(await first).toBe("done");
    expect(await second).toBe("done");
    expect(await third).toBe("done");
    expect(worker.activeCount).toBe(0);
    await worker.stop({ timeoutMs: 0 });
  });

  it("stop waits for a run in flight", async () => {
    const a = gated("a");
    const { worker } = setup({ concurrency: 2, workflows: [a.def] });
    worker.start();
    await worker.ready();
    const running = worker.run({ workflow: "a", workflowId: "a-1" });
    await flush();

    let stopped = false;
    const stopping = worker.stop().then(() => {
      stopped = true;
    });
    await flush();
    expect(stopped).toBe(false);
    // No new run once stopping.
    await expect(worker.run({ workflow: "a" })).rejects.toThrow(/stopping/);

    a.open();
    expect(await running).toBe("done");
    await stopping;
    expect(stopped).toBe(true);
  });

  it("stop abandons a run still going at the deadline", async () => {
    const a = gated("a");
    const { clock, worker, storage } = setup({ concurrency: 1, workflows: [a.def] });
    worker.start();
    await worker.ready();
    const running = worker.run({ workflow: "a", workflowId: "a-1" });
    const waiting = worker.run({ workflow: "a", workflowId: "a-2" });
    const runOutcome = running.then(
      () => "completed",
      (error: unknown) => (error as { _tag?: string })._tag ?? String(error),
    );
    const waitOutcome = waiting.then(
      () => "completed",
      (error: unknown) => (error as { _tag?: string })._tag ?? String(error),
    );
    await flush();

    const stopping = worker.stop({ timeoutMs: 1_000 });
    // The run waiting for a slot is refused at once.
    expect(await waitOutcome).toBe("ZoryaWorkerStoppingError");
    for (let i = 0; i < 100 && clock.pendingCount() === 0; i++) await flush();
    clock.advance(1_000);
    await stopping;
    expect(await runOutcome).not.toBe("completed");
    // The run's lock was released for another worker.
    const takeover = await storage.tryLock({ workflowId: "a-1", lockDurationMs: 30_000 });
    expect(takeover.acquired).toBe(true);
    a.open();
  });

  it("runs only hosted workflows, but accepts a per-call definition of a hosted one", async () => {
    const a = gated("a");
    const { worker } = setup({ concurrency: 2, workflows: [a.def] });
    await expect(worker.run({ workflow: "nope" })).rejects.toThrow(/does not host/);
    const stranger = workflow<null>({ name: "stranger" })
      .step("s", () => 1)
      .build();
    await expect(worker.run({ workflow: stranger })).rejects.toThrow(/does not host/);
    const versioned = workflow<null>({ name: "a", version: "2" })
      .step("s", () => 1)
      .build();
    await expect(worker.run({ workflow: versioned })).rejects.toThrow(/version "2"/);

    // Same name and version as the hosted one (an agent task's per-call
    // definition with its own event bus): runs that object.
    const perCall = workflow<null>({ name: "a" })
      .step("s", () => "per-call")
      .build();
    expect(await worker.run({ workflow: perCall })).toBe("per-call");
  });

  it("default run ids never collide, even in the same millisecond", async () => {
    const quick = workflow<null>({ name: "quick" })
      .step("s", () => 1)
      .build();
    const { worker, storage } = setup({ concurrency: 4, workflows: [quick as never] });
    await Promise.all([worker.run({ workflow: "quick" }), worker.run({ workflow: "quick" })]);
    const runs = (await storage.listWorkflows({})).filter((r) => r.workflowName === "quick");
    expect(runs.length).toBe(2);
    expect(new Set(runs.map((r) => r.workflowId)).size).toBe(2);
    for (const r of runs) expect(r.workflowId).toMatch(/^quick-[0-9a-f-]{36}$/);
  });

  it("asks Zorya to create the run, then drives it with the stored input", async () => {
    const echo = workflow<{ n: number }>({ name: "echo", version: "3" })
      .step("s", (ctx) => ctx.input.n * 2)
      .build();
    const { worker, storage, starts } = setup({
      concurrency: 1,
      workflows: [echo as never],
    });
    expect(
      await worker.run({
        workflow: "echo",
        workflowId: "e-1",
        input: { n: 21 },
        runSource: "agent",
      }),
    ).toBe(42);
    expect(starts).toEqual([
      {
        workerId: "w-run",
        workflowName: "echo",
        workflowId: "e-1",
        version: "3",
        input: { n: 21 },
        runSource: "agent",
      },
    ]);
    const run = await storage.loadWorkflow("e-1");
    expect(run?.status).toBe("completed");
    expect(run?.runSource).toBe("agent");
    expect(run?.runSourceId).toBe("w-run");
  });

  it("a refused start throws before anything runs and frees the slot", async () => {
    const a = gated("a");
    const { worker, storage } = setup({ concurrency: 1, workflows: [a.def], refuseStarts: true });
    await expect(worker.run({ workflow: "a", workflowId: "a-1" })).rejects.toThrow(
      /run_start_refused/,
    );
    expect(a.started()).toBe(0);
    expect(worker.activeCount).toBe(0);
    expect(await storage.loadWorkflow("a-1")).toBeNull();
    // The slot is free again: the next call reaches the start route too.
    await expect(worker.run({ workflow: "a", workflowId: "a-2" })).rejects.toThrow(
      /run_start_refused/,
    );
  });

  it("a step that never settles times out after the 30 s default instead of pinning the slot", async () => {
    expect(DEFAULT_WORKER_STEP_TIMEOUT_MS).toBe(30_000);
    const hung = workflow<null>({ name: "hung" })
      .step("forever", () => new Promise<number>(() => {}), { retry: { maxRetries: 0 } })
      .build();
    const { clock, worker } = setup({ concurrency: 1, workflows: [hung as never] });
    let outcome: string | undefined;
    void worker.run({ workflow: "hung", workflowId: "h-1" }).then(
      () => (outcome = "completed"),
      (error: unknown) => (outcome = String(error)),
    );
    for (let i = 0; i < 100 && worker.activeCount === 0; i++) await flush();
    // Step time forward a second at a time until the run gives up.
    let elapsedMs = 0;
    for (let i = 0; i < 120 && outcome === undefined; i++) {
      clock.advance(1_000);
      elapsedMs += 1_000;
      for (let j = 0; j < 20 && outcome === undefined; j++) await flush();
    }
    expect(outcome).toMatch(/timed out after 30000ms/);
    expect(elapsedMs).toBeGreaterThanOrEqual(30_000);
    expect(elapsedMs).toBeLessThanOrEqual(32_000);
    expect(worker.activeCount).toBe(0);
  });
});
