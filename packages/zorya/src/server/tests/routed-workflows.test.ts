import { expect, it } from "bun:test";
import { createWorkflowRunner, InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import { createWorker, InMemoryStepQueue, MapStepRegistry } from "@promin/workflow/distributed";
import { RemoteStepQueue } from "@promin/workflow-remote";
import { ZoryaServer } from "../server.ts";

function setup() {
  const storage = new InMemoryWorkflowStorage();
  const stepQueue = new InMemoryStepQueue();
  const demo = workflow<number>({ name: "demo" })
    .step("local", ({ input }) => input + 1)
    .step("remote", ({ prev }) => prev - 10, { needs: ["encoder"] })
    .step("report", ({ prev }) => prev * 2)
    .build();
  const visited: string[] = [];
  const builder = ZoryaServer.builder()
    .apiKeys(["operator"])
    .routedWorkflows({
      storage,
      definitions: { demo },
      remoteSteps: ["remote"],
      queueOptions: { pollIntervalMs: 10 },
      runnerOptions: {
        tracer: {
          stepAttemptStart({ stepName }) {
            visited.push(stepName);
          },
        },
      },
    });
  const config = builder
    .fork()
    .remoteWorkers({
      stepQueue,
      credentials: [
        { key: "worker", workerId: "encode", capabilities: ["steps"] },
        { key: "second", workerId: "second", capabilities: ["steps"] },
        { key: "registry", workerId: "encode", capabilities: ["registry"] },
        { key: "limited", workerId: "encode", namespaces: ["dev"], capabilities: ["steps"] },
      ],
    })
    .buildConfig();
  const server = new ZoryaServer(config);
  return { server, storage, builder, workflows: config.workflows, visited, stepQueue };
}

it("routes just the requested step over authenticated worker RPC", async () => {
  const { server, storage, workflows, builder, visited } = setup();
  expect(() => builder.buildConfig()).toThrow(/stepQueue/);
  const stepQueue = new RemoteStepQueue({
    url: "http://local/rpc/worker",
    headers: { authorization: "Bearer worker" },
    fetch: (req) => server.handle(req),
  });
  const registry = new MapStepRegistry();
  registry.register({ stepName: "remote", handler: async ({ prev }) => Number(prev) + 10 });
  const worker = createWorker({
    stepQueue,
    registry,
    workerId: "encode",
    capabilities: ["encoder"],
    pollIntervalMs: 10,
  });
  const running = worker.start();
  try {
    const { workflowId } = await workflows.trigger("demo", 2);
    const handle = createWorkflowRunner({ storage }).handle(workflowId);
    expect(await handle.result()).toBe(26);
    expect(visited).toEqual(["local", "remote", "report"]);
  } finally {
    await worker.stop();
    await running;
    await server.stop();
  }
});

it("restricts step access, worker identity and settlement tokens", async () => {
  const { server, workflows } = setup();
  const rpc = async (key: string, method: string, params: unknown) =>
    (
      await server.handle(
        new Request("http://local/rpc/worker", {
          method: "POST",
          headers: { authorization: "Bearer " + key, "content-type": "application/json" },
          body: JSON.stringify({ method, params }),
        }),
      )
    ).status;
  try {
    const { workflowId } = await workflows.trigger("demo", 3);
    const client = new RemoteStepQueue({
      url: "http://local/rpc/worker",
      headers: { authorization: "Bearer worker" },
      fetch: (req) => server.handle(req),
    });
    for (let i = 0; i < 100; i++) {
      const [task] = await client.claim({
        workerId: "encode",
        limit: 1,
        capabilities: ["encoder"],
      });
      if (task) {
        const settlement = {
          taskId: task.id,
          claimToken: task.claimToken!,
          result: 10,
          durationMs: 1,
        };
        expect(await rpc("second", "complete", settlement)).toBe(403);
        expect(await client.release(settlement)).toBe(true);
        expect(await client.heartbeat(settlement)).toBe(false);
        const [next] = await client.claim({
          workerId: "encode",
          limit: 1,
          capabilities: ["encoder"],
        });
        expect(await client.complete(settlement)).toBe(false);
        expect(await client.complete({ ...settlement, claimToken: next!.claimToken! })).toBe(true);
        break;
      }
      await Bun.sleep(10);
    }
    expect(
      await createWorkflowRunner({ storage: workflows.storage }).handle(workflowId).result(),
    ).toBe(20);
    for (const key of ["limited", "registry"])
      expect(await rpc(key, "claim", { workerId: "encode" })).toBe(403);
    expect(await rpc("worker", "claim", { workerId: "other" })).toBe(403);
    expect(await rpc("worker", "listWorkers", {})).toBe(403);
    for (const method of ["complete", "fail", "release", "heartbeat"])
      expect(await rpc("worker", method, { taskId: "a" })).toBe(403);
  } finally {
    await server.stop();
  }
});

it("restores both workflow modes when an extension fails", async () => {
  const { server, workflows, builder, storage } = setup();
  try {
    expect(() =>
      builder.use((branch) => {
        branch.workflows(workflows);
        throw Error("rollback");
      }),
    ).toThrow("rollback");
    expect(() => builder.buildConfig()).toThrow(/stepQueue/);
    builder.workflows(workflows);
    expect(() =>
      builder.use((branch) => {
        branch.routedWorkflows({ storage, definitions: {}, remoteSteps: [] });
        throw Error("rollback");
      }),
    ).toThrow("rollback");
    expect(builder.buildConfig().workflows).toBe(workflows);
  } finally {
    await server.stop();
  }
});

it("recovers unrelated runs while a worker is offline, then resumes the same queued task after restart", async () => {
  const storage = new InMemoryWorkflowStorage();
  const stepQueue = new InMemoryStepQueue();
  const child = workflow<number>({ name: "child" })
    .step("queued", () => 0)
    .build();
  const slow = workflow<number>({ name: "a" })
    .step("start", ({ input }) => input)
    .subworkflow("nested", child, { input: (prev) => prev, workflowId: () => "nested-run" })
    .build();
  const fast = workflow<number>({ name: "b" })
    .step("instant", () => 9)
    .build();
  for (const id of ["a", "b"])
    await storage.createWorkflow({ workflowId: id, workflowName: id, input: 1 });
  const { workflows } = ZoryaServer.builder()
    .routedWorkflows({
      storage,
      definitions: { a: slow, b: fast },
      remoteSteps: ["queued"],
      queueOptions: { pollIntervalMs: 10 },
      orphanRecovery: { concurrency: 1, graceMs: 0, intervalMs: 20 },
    })
    .remoteWorkers({ stepQueue })
    .buildConfig();
  await workflows.start();
  const runner = createWorkflowRunner({ storage });
  try {
    expect(await runner.handle("b").result()).toBe(9);
    const [task] = await stepQueue.claim({ workerId: "worker", limit: 1 });
    expect(task?.workflowId).toBe("nested-run");
    await workflows.stop();
    expect((await storage.loadWorkflow("a"))?.status).toBe("running");
    expect(
      await stepQueue.complete({
        taskId: task!.id,
        claimToken: task!.claimToken!,
        result: 17,
        durationMs: 5,
      }),
    ).toBe(true);
    await workflows.start();
    expect(await runner.handle("a").result()).toBe(17);
  } finally {
    await workflows.stop();
  }
});

it("stops while a sleep scanner is waiting for an offline worker", async () => {
  const storage = new InMemoryWorkflowStorage();
  const stepQueue = new InMemoryStepQueue();
  const demo = workflow<number>({ name: "demo" })
    .sleep("nap", 30)
    .step("queued", () => 0)
    .build();
  const { workflows } = ZoryaServer.builder()
    .routedWorkflows({
      storage,
      definitions: { demo },
      remoteSteps: ["queued"],
      sleepScanIntervalMs: 10,
      orphanRecovery: false,
    })
    .remoteWorkers({ stepQueue })
    .buildConfig();
  await workflows.start();
  try {
    const { workflowId } = await workflows.trigger("demo", 1);
    for (let i = 0; i < 100; i++) {
      const [task] = await stepQueue.claim({ workerId: "encoder", limit: 1 });
      if (task) {
        expect(task.workflowId).toBe(workflowId);
        return;
      }
      await Bun.sleep(10);
    }
    throw Error("sleep scanner did not dispatch");
  } finally {
    await workflows.stop();
  }
});

it("abandons a local step that wraps the shutdown error, including on rerun", async () => {
  const storage = new InMemoryWorkflowStorage();
  let started = Promise.withResolvers<void>();
  let block = true;
  const demo = workflow<number>({ name: "demo" })
    .step("local", async ({ signal }) => {
      if (!block) return 7;
      started.resolve();
      await new Promise<void>((resolve) =>
        signal.addEventListener("abort", () => resolve(), { once: true }),
      );
      throw Error("connection closed");
    })
    .build();
  const { workflows } = ZoryaServer.builder()
    .routedWorkflows({
      storage,
      definitions: { demo },
      remoteSteps: ["remote"],
      orphanRecovery: { intervalMs: 20, graceMs: 0 },
    })
    .remoteWorkers({ stepQueue: new InMemoryStepQueue() })
    .buildConfig();
  await workflows.start();
  try {
    const { workflowId } = await workflows.trigger("demo", 1);
    await started.promise;
    await workflows.stop();
    expect((await storage.loadWorkflow(workflowId))?.status).not.toBe("failed");
    block = false;
    await workflows.start();
    expect(await createWorkflowRunner({ storage }).handle(workflowId).result()).toBe(7);
    block = true;
    started = Promise.withResolvers<void>();
    await workflows.rerun(workflowId);
    await started.promise;
    await workflows.stop();
    expect((await storage.loadWorkflow(workflowId))?.status).not.toBe("failed");
  } finally {
    await workflows.stop();
  }
});

it("stops a routed host even when a local handler ignores cancellation", async () => {
  const storage = new InMemoryWorkflowStorage();
  const started = Promise.withResolvers<void>(),
    release = Promise.withResolvers<number>();
  const demo = workflow<number>({ name: "demo" })
    .step("wait", () => {
      started.resolve();
      return release.promise;
    })
    .build();
  const { workflows } = ZoryaServer.builder()
    .routedWorkflows({
      storage,
      definitions: { demo },
      remoteSteps: ["remote"],
      orphanRecovery: false,
    })
    .remoteWorkers({ stepQueue: new InMemoryStepQueue() })
    .buildConfig();
  await workflows.start();
  const { workflowId } = await workflows.trigger("demo", 1);
  await started.promise;
  const stopping = workflows.stop();
  try {
    expect(await Promise.race([stopping.then(() => true), Bun.sleep(500).then(() => false)])).toBe(
      true,
    );
    const replacement = workflow<number>({ name: "demo" })
      .step("wait", () => 7)
      .build();
    expect(
      await createWorkflowRunner({ storage }).run({ workflow: replacement, workflowId, input: 1 }),
    ).toBe(7);
  } finally {
    release.resolve(1);
    await stopping;
  }
  expect(await createWorkflowRunner({ storage }).handle(workflowId).result()).toBe(7);
});

it.each(["missing", "failure"])("reports a routed scanner %s once", async (kind) => {
  const storage = new InMemoryWorkflowStorage();
  const errors: unknown[] = [];
  const demo = workflow<number>({ name: "demo", version: "1" })
    .sleep("nap", 40)
    .step("resume", () => {
      throw Error("broken resume");
    })
    .build();
  await createWorkflowRunner({ storage }).runSafe({
    workflow: demo,
    workflowId: "sleeping",
    input: 1,
  });
  const foreign = workflow<number>({ name: "other-layer", version: "1" })
    .sleep("nap", 10)
    .step("resume", () => 1)
    .build();
  await createWorkflowRunner({ storage }).runSafe({
    workflow: foreign,
    workflowId: "foreign",
    input: 1,
  });
  const next = workflow<number>({ name: "demo", version: "2" })
    .step("next", () => 2)
    .build();
  const { workflows } = ZoryaServer.builder()
    .routedWorkflows({
      storage,
      definitions: { demo: kind === "missing" ? next : demo },
      remoteSteps: ["remote"],
      sleepScanIntervalMs: 10,
      orphanRecovery: false,
      onError: (event) => errors.push(event),
    })
    .remoteWorkers({ stepQueue: new InMemoryStepQueue() })
    .buildConfig();
  await workflows.start();
  try {
    for (let i = 0; i < 100 && !errors.length; i++) await Bun.sleep(10);
    await Bun.sleep(60);
    expect(errors).toHaveLength(1);
    expect(errors[0]).toMatchObject({ source: "sleep-scanner", workflowId: "sleeping" });
    expect(String((errors[0] as { error: unknown }).error)).toContain(
      kind === "missing" ? "no definition" : "broken resume",
    );
  } finally {
    await workflows.stop();
  }
});
