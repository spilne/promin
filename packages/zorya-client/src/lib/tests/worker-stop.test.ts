import { describe, expect, it } from "bun:test";
import {
  FakeWallClock,
  InMemoryWorkflowStorage,
  workflow,
  type WorkflowRunner,
} from "@promin/workflow";
import { InMemoryWorkerRegistry } from "@promin/workflow/distributed";
import { ZoryaWorker } from "../worker.ts";
import type { WorkflowStartClaim, ZoryaClient } from "../zorya-client.ts";

const job = workflow<null>({ name: "job" })
  .step("run", () => null)
  .build();

async function flush(): Promise<void> {
  for (let i = 0; i < 12; i++) await Promise.resolve();
}

async function flushUntil(check: () => boolean, attempts = 100): Promise<void> {
  for (let i = 0; i < attempts && !check(); i++) await Promise.resolve();
}

describe("ZoryaWorker.stop", () => {
  it("sends drain, unadvertise and deregister before it returns when no refresh is in flight", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const registry = new InMemoryWorkerRegistry({ clock });
    const sent: string[] = [];
    const recording = Object.create(registry) as InMemoryWorkerRegistry;
    recording.drain = async (id) => {
      sent.push("drain");
      return registry.drain(id);
    };
    recording.deregister = async (id) => {
      sent.push("deregister");
      return registry.deregister(id);
    };
    const client = {
      url: "http://zorya.test",
      storage,
      workerRegistry: recording,
      advertise: async () => {},
      touchPresence: async () => ({ registered: true, advertised: true }),
      unadvertise: async () => {
        sent.push("unadvertise");
      },
      claimWorkflowStarts: async () => [],
    } as unknown as ZoryaClient;
    const worker = new ZoryaWorker({
      client,
      workflows: [job],
      workerId: "worker-1",
      clock,
      controlSocket: false,
      pollWorkflowStarts: { intervalMs: 60_000, jitter: 0 },
    });

    worker.start();
    await worker.ready();
    await flush();
    // An expired deadline: stop returns at once, and nothing it owes may be
    // left to go out after that.
    await worker.stop({ timeoutMs: 0 });

    expect([...sent].sort()).toEqual(["deregister", "drain", "unadvertise"]);
  });

  it("stays deregistered and unadvertised when a presence refresh is in flight as it stops", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const registry = new InMemoryWorkerRegistry({ clock });
    // The first registration answers at once; the next one (a presence
    // refresh the server answered "unknown worker" to) is held until the
    // test lets it land, after stop began.
    let registrations = 0;
    let landRefresh!: () => void;
    const refreshHeld = new Promise<void>((resolve) => {
      landRefresh = resolve;
    });
    const gated = Object.create(registry) as InMemoryWorkerRegistry;
    gated.register = async (params) => {
      registrations++;
      if (registrations > 1) await refreshHeld;
      return registry.register(params);
    };
    let advertised = false;
    const client = {
      url: "http://zorya.test",
      storage,
      workerRegistry: gated,
      advertise: async () => {
        advertised = true;
      },
      touchPresence: async () => ({ registered: false, advertised: true }),
      unadvertise: async () => {
        advertised = false;
      },
      claimWorkflowStarts: async () => [],
    } as unknown as ZoryaClient;
    const worker = new ZoryaWorker({
      client,
      workflows: [job],
      workerId: "worker-1",
      clock,
      controlSocket: false,
      heartbeatIntervalMs: 1_000,
      pollWorkflowStarts: { intervalMs: 60_000, jitter: 0 },
    });

    worker.start();
    await worker.ready();
    for (let i = 0; i < 1_000 && registrations < 2; i++) {
      clock.advance(1_000);
      await flush();
    }
    expect(registrations).toBe(2);

    const stopped = worker.stop({ timeoutMs: 5_000 });
    await flush();
    landRefresh();
    await stopped;

    const [info] = await registry.list();
    expect(info?.status).toBe("retired");
    expect(advertised).toBe(false);
  });

  it("releases a claim whose response arrives after draining starts without running it", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const registry = new InMemoryWorkerRegistry({ clock });
    const claim: WorkflowStartClaim = {
      id: "start-1",
      workflowId: "run-1",
      workflowName: "job",
      claimToken: "claim-1",
      enqueuedAt: 0,
    };
    let answerClaim!: (claims: WorkflowStartClaim[]) => void;
    const pendingClaim = new Promise<WorkflowStartClaim[]>((resolve) => {
      answerClaim = resolve;
    });
    let claimCalls = 0;
    let runCalls = 0;
    const released: Array<{ id: string; claimToken: string; delayMs?: number }> = [];
    const client = {
      url: "http://zorya.test",
      storage,
      workerRegistry: registry,
      advertise: async () => {},
      touchPresence: async () => ({ registered: true, advertised: true }),
      unadvertise: async () => {},
      claimWorkflowStarts: async () => {
        claimCalls++;
        return pendingClaim;
      },
      heartbeatWorkflowStart: async () => true,
      completeWorkflowStart: async () => true,
      releaseWorkflowStart: async (params: {
        id: string;
        claimToken: string;
        delayMs?: number;
      }) => {
        released.push(params);
        return true;
      },
    } as unknown as ZoryaClient;
    const worker = new ZoryaWorker({
      client,
      workflows: [job],
      workerId: "worker-1",
      clock,
      controlSocket: false,
      pollWorkflowStarts: { intervalMs: 1_000, jitter: 0 },
    });
    Object.defineProperty(worker, "runner", {
      value: {
        storage,
        run: async () => {
          runCalls++;
        },
      } as unknown as WorkflowRunner,
    });

    worker.start();
    await worker.ready();
    await flush();
    expect(claimCalls).toBe(1);

    const stopped = worker.stop({ timeoutMs: 100 });
    answerClaim([claim]);
    await stopped;

    expect(runCalls).toBe(0);
    expect(released).toEqual([{ id: "start-1", claimToken: "claim-1", delayMs: 0 }]);
  });

  it("withdraws before waiting and uses one timeout budget for a hung run", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const registry = new InMemoryWorkerRegistry({ clock });
    const events: string[] = [];
    const originalRegister = registry.register.bind(registry);
    const originalDrain = registry.drain.bind(registry);
    const originalDeregister = registry.deregister.bind(registry);
    registry.register = async (params) => {
      events.push("register");
      await originalRegister(params);
    };
    registry.drain = async (workerId) => {
      events.push("drain");
      await originalDrain(workerId);
    };
    registry.deregister = async (workerId) => {
      events.push("deregister");
      await originalDeregister(workerId);
    };
    const claim: WorkflowStartClaim = {
      id: "start-hung",
      workflowId: "run-hung",
      workflowName: "job",
      claimToken: "claim-hung",
      enqueuedAt: 0,
    };
    let claimed = false;
    let finishRun!: () => void;
    const hungRun = new Promise<void>((resolve) => {
      finishRun = resolve;
    });
    const released: string[] = [];
    const client = {
      url: "http://zorya.test",
      storage,
      workerRegistry: registry,
      advertise: async () => events.push("advertise"),
      touchPresence: async () => ({ registered: true, advertised: true }),
      unadvertise: async () => events.push("unadvertise"),
      claimWorkflowStarts: async () => {
        if (claimed) return [];
        claimed = true;
        return [claim];
      },
      heartbeatWorkflowStart: async () => true,
      completeWorkflowStart: async () => true,
      releaseWorkflowStart: async ({ id }: { id: string }) => {
        released.push(id);
        return true;
      },
    } as unknown as ZoryaClient;
    const worker = new ZoryaWorker({
      client,
      workflows: [job],
      workerId: "worker-hung",
      concurrency: 1,
      clock,
      controlSocket: false,
      pollWorkflowStarts: { intervalMs: 1_000, jitter: 0 },
    });
    Object.defineProperty(worker, "runner", {
      value: { storage, run: () => hungRun } as unknown as WorkflowRunner,
    });

    worker.start();
    await worker.ready();
    await flush();
    expect(worker.activeCount).toBe(1);

    let stopped = false;
    const stopping = worker.stop({ timeoutMs: 100 }).then(() => {
      stopped = true;
    });
    await flush();
    const withdrewBeforeWait = events.includes("drain") && events.includes("unadvertise");

    clock.advance(100);
    await flush();
    const stoppedAtDeadline = stopped;

    // Let the old implementation unwind too, so a RED run leaves no worker
    // task behind after recording the observations above.
    finishRun();
    await flush();
    clock.advance(100);
    await stopping;

    expect(withdrewBeforeWait).toBe(true);
    expect(stoppedAtDeadline).toBe(true);
    expect(released).toContain("start-hung");
  });

  it("keeps part of the stop budget to hand an abandoned run back and deregister", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const registry = new InMemoryWorkerRegistry({ clock });
    const claim: WorkflowStartClaim = {
      id: "start-slow",
      workflowId: "run-slow",
      workflowName: "job",
      claimToken: "claim-slow",
      enqueuedAt: 0,
    };
    let claimed = false;
    let finishRun!: () => void;
    const hungRun = new Promise<void>((resolve) => {
      finishRun = resolve;
    });
    // The release takes a round trip: it lands only when the test says so.
    const released: string[] = [];
    let releaseCalls = 0;
    let landRelease!: () => void;
    const releaseLanded = new Promise<void>((resolve) => {
      landRelease = resolve;
    });
    const client = {
      url: "http://zorya.test",
      storage,
      workerRegistry: registry,
      advertise: async () => {},
      touchPresence: async () => ({ registered: true, advertised: true }),
      unadvertise: async () => {},
      claimWorkflowStarts: async () => {
        if (claimed) return [];
        claimed = true;
        return [claim];
      },
      heartbeatWorkflowStart: async () => true,
      completeWorkflowStart: async () => true,
      releaseWorkflowStart: async ({ id }: { id: string }) => {
        releaseCalls++;
        await releaseLanded;
        released.push(id);
        return true;
      },
    } as unknown as ZoryaClient;
    const worker = new ZoryaWorker({
      client,
      workflows: [job],
      workerId: "worker-slow",
      concurrency: 1,
      clock,
      controlSocket: false,
      pollWorkflowStarts: { intervalMs: 60_000, jitter: 0 },
    });
    Object.defineProperty(worker, "runner", {
      value: { storage, run: () => hungRun } as unknown as WorkflowRunner,
    });

    worker.start();
    await worker.ready();
    await flush();
    expect(worker.activeCount).toBe(1);

    let stopped = false;
    const stopping = worker.stop({ timeoutMs: 1_000 }).then(() => {
      stopped = true;
    });
    // Run the clock until the worker gives up on the run and releases it.
    let releaseSentAt: number | undefined;
    for (let t = 0; t < 1_000 && releaseSentAt === undefined; t += 50) {
      clock.advance(50);
      await flush();
      if (releaseCalls > 0) releaseSentAt = clock.currentTimeMs();
    }
    const stoppedBeforeReleaseLanded = stopped;
    landRelease();
    await flushUntil(() => stopped);
    const stoppedAt = clock.currentTimeMs();
    finishRun();
    await stopping;

    // The run was given up before the deadline, with time left to hand it
    // back; stop waited for the release, deregistered, and kept the budget.
    expect(releaseSentAt).toBeDefined();
    expect(releaseSentAt!).toBeLessThan(1_000);
    expect(stoppedBeforeReleaseLanded).toBe(false);
    expect(released).toEqual(["start-slow"]);
    expect((await registry.list())[0]?.status).toBe("retired");
    expect(stoppedAt).toBeLessThanOrEqual(1_000);
  });

  it("frees a slot after maxHoldMs and claims unrelated work", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const registry = new InMemoryWorkerRegistry({ clock });
    let hungStarted = false;
    const hung = workflow<null>({ name: "hung" })
      .step("hang", () => {
        hungStarted = true;
        return new Promise<never>(() => {});
      })
      .build();
    const quick = workflow<null>({ name: "quick" })
      .step("finish", () => "done")
      .build();
    await storage.createWorkflow({ workflowId: "run-hold", workflowName: "hung", input: null });
    await storage.createWorkflow({ workflowId: "run-quick", workflowName: "quick", input: null });
    const claims: WorkflowStartClaim[][] = [
      [
        {
          id: "start-hold",
          workflowId: "run-hold",
          workflowName: "hung",
          claimToken: "claim-hold",
          enqueuedAt: 0,
        },
      ],
      [
        {
          id: "start-quick",
          workflowId: "run-quick",
          workflowName: "quick",
          claimToken: "claim-quick",
          enqueuedAt: 1,
        },
      ],
    ];
    const released: string[] = [];
    const completed: string[] = [];
    const errors: unknown[] = [];
    let claimCalls = 0;
    const client = {
      url: "http://zorya.test",
      storage,
      workerRegistry: registry,
      advertise: async () => {},
      touchPresence: async () => ({ registered: true, advertised: true }),
      unadvertise: async () => {},
      claimWorkflowStarts: async () => {
        claimCalls++;
        return claims.shift() ?? [];
      },
      heartbeatWorkflowStart: async () => true,
      completeWorkflowStart: async ({ id }: { id: string }) => {
        completed.push(id);
        return true;
      },
      releaseWorkflowStart: async ({ id }: { id: string }) => {
        released.push(id);
        return true;
      },
    } as unknown as ZoryaClient;
    const worker = new ZoryaWorker({
      client,
      workflows: [hung, quick],
      workerId: "worker-max-hold",
      concurrency: 1,
      clock,
      lock: { durationMs: 200, heartbeatIntervalMs: 50, maxHoldMs: 100 },
      controlSocket: false,
      pollWorkflowStarts: { intervalMs: 1_000, jitter: 0 },
      onError: (event) => errors.push(event.error),
    });

    worker.start();
    await worker.ready();
    await flush();
    expect(hungStarted).toBe(true);
    expect(worker.activeCount).toBe(1);

    clock.advance(100);
    await flushUntil(() => completed.includes("start-quick"));
    await flushUntil(() => worker.activeCount === 0);

    expect(released).toEqual(["start-hold"]);
    expect(completed).toEqual(["start-quick"]);
    expect(claimCalls).toBeGreaterThanOrEqual(2);
    expect(worker.activeCount).toBe(0);
    expect((await storage.loadWorkflowStatus("run-quick"))?.status).toBe("completed");
    expect(errors).toEqual([]);
    // The hung step's code is still running, detached: counted and visible.
    expect(worker.stats.detachedRuns).toBe(1);
    expect(worker.stats.detachedRunning).toBe(1);
    const metadata = (
      worker as unknown as { buildMetadata(): Record<string, unknown> }
    ).buildMetadata();
    expect(metadata.detachedRuns).toEqual(["run-hold"]);
    expect(metadata.detachedCount).toBe(1);

    await worker.stop({ timeoutMs: 0 });
  });
});
