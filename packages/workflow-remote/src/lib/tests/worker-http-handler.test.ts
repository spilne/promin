// ---------------------------------------------------------------------------
// createWorkerApiHandler — smoke tests
//
// Calls the handler with in-process Request objects (no TCP). Verifies each
// RPC method round-trips through the wire codec and dispatches correctly.
// ---------------------------------------------------------------------------

import { describe, it, expect, beforeEach } from "bun:test";
import { InMemoryStepQueue, type StepTask } from "@promin/workflow/distributed";
import { createWorkerApiHandler } from "../worker-http-handler.ts";
import { WORKER_WIRE_CODEC, type WorkerRpcResponse } from "../worker-wire.ts";

function post(handler: (r: Request) => Promise<Response>, method: string, params: unknown) {
  const body = JSON.stringify({ method, params: WORKER_WIRE_CODEC.encode(params) });
  return handler(
    new Request("http://test.local/worker", {
      method: "POST",
      headers: { "content-type": "application/json" },
      body,
    }),
  );
}

/** The handler's JSON reply, which is a worker wire response. */
async function reply(res: Response): Promise<WorkerRpcResponse> {
  return (await res.json()) as WorkerRpcResponse;
}

/** The decoded `result` of a successful reply. */
async function resultOf(res: Response): Promise<unknown> {
  const body = await reply(res);
  if (!body.ok) throw new Error(`worker RPC failed: ${body.error}`);
  return WORKER_WIRE_CODEC.decode(body.result);
}

describe("createWorkerApiHandler", () => {
  let queue: InMemoryStepQueue;
  let handler: (r: Request) => Promise<Response>;

  beforeEach(() => {
    queue = new InMemoryStepQueue();
    handler = createWorkerApiHandler({ stepQueue: queue });
  });

  it("rejects non-POST", async () => {
    const res = await handler(new Request("http://test.local/worker", { method: "GET" }));
    expect(res.status).toBe(405);
    expect((await reply(res)).ok).toBe(false);
  });

  it("returns 404 for unknown method", async () => {
    const res = await post(handler, "nonexistent", {});
    expect(res.status).toBe(404);
    expect((await reply(res)).ok).toBe(false);
  });

  it("refuses a disallowed registry maintenance method before dispatch", async () => {
    const denied = createWorkerApiHandler({
      allow: ({ method }) => method !== "gcWorkers",
    });
    const res = await post(denied, "gcWorkers", { retainMs: 0 });
    expect(res.status).toBe(403);
    expect((await reply(res)).ok).toBe(false);
  });

  it("claim returns available tasks", async () => {
    await queue.enqueue({ workflowId: "wf-1", stepName: "step-a", input: {} });

    const res = await post(handler, "claim", { workerId: "w-1", limit: 5 });
    expect(res.status).toBe(200);
    const tasks = (await resultOf(res)) as StepTask[];
    expect(tasks).toHaveLength(1);
    expect(tasks[0]!.stepName).toBe("step-a");
  });

  it("complete marks task completed", async () => {
    await queue.enqueue({ workflowId: "wf-1", stepName: "step-a", input: {} });
    const [task] = await queue.claim({ workerId: "w-1", limit: 1 });

    const res = await post(handler, "complete", {
      taskId: task!.id,
      result: { value: 42 },
      durationMs: 10,
    });
    expect(res.status).toBe(200);
    const tasks = queue.getAllTasks();
    expect(tasks[0]!.status).toBe("completed");
  });

  it("fail marks task failed", async () => {
    await queue.enqueue({ workflowId: "wf-1", stepName: "step-a", input: {} });
    const [task] = await queue.claim({ workerId: "w-1", limit: 1 });

    const res = await post(handler, "fail", {
      taskId: task!.id,
      error: "something went wrong",
      durationMs: 5,
    });
    expect(res.status).toBe(200);
    expect(queue.getAllTasks()[0]!.status).toBe("failed");
  });

  it("heartbeat succeeds for a running task", async () => {
    await queue.enqueue({ workflowId: "wf-1", stepName: "step-a", input: {} });
    const [task] = await queue.claim({ workerId: "w-1", limit: 1 });

    const res = await post(handler, "heartbeat", { taskId: task!.id });
    expect((await reply(res)).ok).toBe(true);
    expect(res.status).toBe(200);
  });

  it("heartbeat details are stored, and a redelivered claim returns them", async () => {
    await queue.enqueue({ workflowId: "wf-1", stepName: "step-a", input: {} });
    const [task] = await queue.claim({ workerId: "w-1", limit: 1 });

    const res = await post(handler, "heartbeat", {
      taskId: task!.id,
      claimToken: task!.claimToken,
      details: { cursor: 7 },
    });
    expect(await resultOf(res)).toBe(true);
    await queue.requeueStuck({ mode: "worker", workerId: "w-1" });

    const claimed = (await resultOf(
      await post(handler, "claim", { workerId: "w-2", limit: 1 }),
    )) as StepTask[];
    expect(claimed[0]!.lastHeartbeatDetails).toEqual({ cursor: 7 });
  });

  it("claim routes by step name and version and records the worker id", async () => {
    await queue.enqueue({
      workflowId: "wf-1",
      stepName: "foreign",
      input: {},
      priority: 9,
    });
    await queue.enqueue({
      workflowId: "wf-2",
      stepName: "step-a",
      input: {},
      version: "1",
    });

    const res = await post(handler, "claim", {
      workerId: "remote-7",
      limit: 1,
      stepNames: ["step-a"],
      versions: ["1"],
    });
    const tasks = (await resultOf(res)) as StepTask[];
    expect(tasks.map((t) => t.stepName)).toEqual(["step-a"]);
    expect((await queue.get(tasks[0]!.id))?.claimedBy).toBe("remote-7");
    expect((await queue.requeueStuck({ mode: "worker", workerId: "remote-7" })).requeued).toBe(1);
  });

  it("claim enforces step-group limits server-side for remote workers and returns the group fields", async () => {
    const group = { groupName: "llm", groupMaxConcurrent: 1, fairnessKey: "t1" };
    await queue.enqueue({ workflowId: "wf-1", stepName: "a", input: {}, ...group });
    await queue.enqueue({ workflowId: "wf-2", stepName: "a", input: {}, ...group });

    const first = (await resultOf(
      await post(handler, "claim", { workerId: "w-1", limit: 5 }),
    )) as StepTask[];
    expect(first).toHaveLength(1);
    expect(first[0]).toMatchObject(group);
    // A second remote worker finds the group full: the task waits, unfailed.
    const second = (await resultOf(
      await post(handler, "claim", { workerId: "w-2", limit: 5 }),
    )) as StepTask[];
    expect(second).toHaveLength(0);
    expect(queue.getAllTasks().filter((t) => t.status === "pending")).toHaveLength(1);

    await post(handler, "complete", {
      taskId: first[0]!.id,
      claimToken: first[0]!.claimToken,
      result: 1,
      durationMs: 1,
    });
    const third = (await resultOf(
      await post(handler, "claim", { workerId: "w-2", limit: 5 }),
    )) as StepTask[];
    expect(third.map((t) => t.workflowId)).toEqual(["wf-2"]);
  });

  it("claim without a workerId is rejected", async () => {
    const res = await post(handler, "claim", { limit: 5 });
    expect(res.status).toBe(500);
    expect((await reply(res)).ok).toBe(false);
  });

  it("release gives a claimed task back", async () => {
    const id = await queue.enqueue({
      workflowId: "wf-1",
      stepName: "step-a",
      input: {},
    });
    const [task] = await queue.claim({ workerId: "w-1", limit: 1 });

    const res = await post(handler, "release", { taskId: id, claimToken: task!.claimToken });
    expect(await resultOf(res)).toBe(true);
    const record = await queue.get(id);
    expect(record?.status).toBe("pending");
    expect(record?.deliveries).toBe(0);
  });

  it("requeueStuck is not on the worker wire", async () => {
    const res = await post(handler, "requeueStuck", { mode: "stale", olderThanMs: 0 });
    expect(res.status).toBe(404);
  });

  it("storage methods are not on the worker wire", async () => {
    for (const method of ["saveStepResult", "saveStepFailure"]) {
      const res = await post(handler, method, { workflowId: "wf-1", stepName: "step-a" });
      expect(res.status).toBe(404);
    }
  });

  it("complete and fail carry the outcome fields the coordinator reads back", async () => {
    await queue.enqueue({ workflowId: "wf-1", stepName: "ok", input: {} });
    await queue.enqueue({ workflowId: "wf-2", stepName: "bad", input: {} });
    const [ok, bad] = await queue.claim({ workerId: "w-1", limit: 2 });

    await post(handler, "complete", {
      taskId: ok!.id,
      claimToken: ok!.claimToken,
      result: 1,
      durationMs: 1,
      stepMetadata: { matchCase: "a" },
    });
    await post(handler, "fail", {
      taskId: bad!.id,
      claimToken: bad!.claimToken,
      error: "declined",
      errorTag: "CardDeclined",
      durationMs: 1,
    });
    expect(await queue.get(ok!.id)).toMatchObject({ stepMetadata: { matchCase: "a" } });
    expect(await queue.get(bad!.id)).toMatchObject({ error: "declined", errorTag: "CardDeclined" });
  });

  it("a stale claim token cannot settle the task", async () => {
    const id = await queue.enqueue({ workflowId: "wf-1", stepName: "step-a", input: {} });
    const [task] = await queue.claim({ workerId: "w-1", limit: 1 });
    await queue.requeueStuck({ mode: "worker", workerId: "w-1" });
    await queue.claim({ workerId: "w-2", limit: 1 });

    const res = await post(handler, "complete", {
      taskId: id,
      claimToken: task!.claimToken,
      result: "stale",
      durationMs: 1,
    });
    expect(await resultOf(res)).toBe(false);
    expect((await queue.get(id))?.status).toBe("running");
  });
});
