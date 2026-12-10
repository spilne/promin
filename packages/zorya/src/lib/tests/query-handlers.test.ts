// ---------------------------------------------------------------------------
// ctx.setQueryHandler — register an in-memory read of running workflow
// state. Server's POST /api/runs/:id/query routes through the worker WS
// to whichever worker hosts the workflow body, invokes the handler, and
// returns the result over HTTP.
//
// Pins:
//   - Handler registered inside a journaled body answers an HTTP query.
//   - Updates to closure state are visible to subsequent queries (the
//     handler closes over the body's mutable state).
//   - Query against a workflow not running on any worker → 404.
//   - Query for a name that doesn't exist on the hosting worker →
//     500 with a handler-throw style message.
//   - A run that moved between workers answers from the worker holding it
//     now; without one, from the latest suspended host, unless it ended.
// ---------------------------------------------------------------------------

import { describe, it, expect } from "bun:test";
import {
  workflow,
  InMemoryWorkflowStorage,
  createWorkflowRunner,
  hasQueryHandlers,
  invokeQueryHandler,
} from "@promin/workflow";
import { WorkerControlSocket } from "@promin/zorya-client";
import { ZoryaServer } from "../../server/server.ts";
import { LocalWorkflows } from "../../index.ts";

function listenServer() {
  const storage = new InMemoryWorkflowStorage();
  const server = new ZoryaServer({
    insecure: true,
    workflows: new LocalWorkflows({
      storage,
      runner: createWorkflowRunner({ storage }),
      definitions: {},
      sleepScanIntervalMs: 0,
    }),
  });
  const handle = server.listen({ port: 0, hostname: "127.0.0.1" });
  return {
    server,
    storage,
    runner: createWorkflowRunner({ storage }),
    url: `http://127.0.0.1:${handle.port}`,
    close: () => handle.stop(),
  };
}

async function waitFor<T>(
  fn: () => T | Promise<T>,
  predicate: (v: T) => boolean,
  timeoutMs = 2_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const v = await fn();
    if (predicate(v)) return v;
    await new Promise((r) => setTimeout(r, 10));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

describe("Workflow query handlers — ctx.setQueryHandler + POST /api/runs/:id/query", () => {
  it("answers a query against a live workflow with the handler's return value", async () => {
    const { server, runner, url, close } = listenServer();
    try {
      // Worker connects so the WS dispatch path is alive. Manually register
      // the query handler — ZoryaWorker auto-wires this in production via
      // its constructor; the test mimics that.
      const ws = new WorkerControlSocket({ url, workerId: "qh-w-1", reconnectDelayMs: 50 });
      ws.onCommand("query", async (args) => {
        const {
          workflowId,
          name,
          args: queryArgs,
        } = args as {
          workflowId: string;
          name: string;
          args?: unknown;
        };
        if (!hasQueryHandlers(workflowId)) return { hosted: false };
        const result = await invokeQueryHandler({ workflowId, name, args: queryArgs });
        return { hosted: true, result };
      });
      ws.start();
      await waitFor(
        () => server.workerWs.connectedWorkers(),
        (xs) => xs.includes("qh-w-1"),
      );

      // A workflow whose journaled body registers two query handlers
      // and parks on a long-running activity so the body stays live
      // for the test to query against.
      let releaseBlocker: () => void = () => {};
      const blocker = new Promise<string>((resolve) => {
        releaseBlocker = () => resolve("ok");
      });
      const wf = workflow<{ orderId: number }>({ name: "qh-wf" })
        .journaled("main", function* (ctx) {
          let status = "pending";
          let lineItems: string[] = ["a", "b"];
          ctx.setQueryHandler("status", () => status);
          ctx.setQueryHandler("lineItems", () => [...lineItems]);
          status = "fetching";
          yield* ctx.activity("step-1", async () => "ok");
          status = "fetched";
          lineItems = ["a", "b", "c"];
          // Block here until the test releases.
          yield* ctx.activity("block", () => blocker);
          status = "complete";
          return { final: ctx.input.orderId };
        })
        .build();

      // Run the workflow in the background. Catch the rejection so an
      // early failure doesn't crash the test runner.
      const wfPromise = runner.run({
        workflow: wf,
        workflowId: "qh-1",
        input: { orderId: 42 },
      });

      // Wait until the body has progressed past step-1 + registered
      // handlers — observable via the registry helper.
      await waitFor(
        () => hasQueryHandlers("qh-1"),
        (b) => b === true,
        3_000,
      );
      // Give the body a beat to mutate state through to "fetched".
      await waitFor(
        () => server.workerWs.connectedWorkers().length,
        (n) => n > 0,
      );
      await new Promise((r) => setTimeout(r, 50));

      // First query — status after the second mutation.
      const r1 = await fetch(`${url}/api/runs/qh-1/query`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "status" }),
      });
      if (!r1.ok) {
        console.error("query failed:", r1.status, await r1.text());
      }
      expect(r1.ok).toBe(true);
      const j1 = (await r1.json()) as { result: string };
      expect(j1.result).toBe("fetched");

      // Second query — different handler, returns the line-items array.
      const r2 = await fetch(`${url}/api/runs/qh-1/query`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "lineItems" }),
      });
      expect(r2.ok).toBe(true);
      const j2 = (await r2.json()) as { result: string[] };
      expect(j2.result).toEqual(["a", "b", "c"]);

      // Release the activity so the body completes.
      releaseBlocker();
      await wfPromise;

      await ws.stop();
    } finally {
      close();
    }
  });

  it("returns 404 when the workflow isn't running on any connected worker", async () => {
    const { url, close } = listenServer();
    try {
      // No workers connected.
      const r = await fetch(`${url}/api/runs/never-existed/query`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ name: "anything" }),
      });
      expect(r.status).toBe(404);
    } finally {
      close();
    }
  });

  it("returns 400 when the body lacks `name`", async () => {
    const { server, url, close } = listenServer();
    try {
      const ws = new WorkerControlSocket({ url, workerId: "qh-w-3", reconnectDelayMs: 50 });
      ws.start();
      await waitFor(
        () => server.workerWs.connectedWorkers(),
        (xs) => xs.includes("qh-w-3"),
      );

      const r = await fetch(`${url}/api/runs/whatever/query`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({}),
      });
      expect(r.status).toBe(400);
      await ws.stop();
    } finally {
      close();
    }
  });
});

describe("Workflow query handlers — a run that moved between workers", () => {
  type Reply = {
    hosted: boolean;
    live?: boolean;
    openedAtMs?: number;
    result?: unknown;
    error?: string;
  };

  /** A worker connected to `url` answering `query` with `reply()`. */
  async function worker(params: {
    server: ZoryaServer;
    url: string;
    workerId: string;
    reply: () => Reply | Promise<Reply>;
  }): Promise<WorkerControlSocket> {
    const ws = new WorkerControlSocket({
      url: params.url,
      workerId: params.workerId,
      reconnectDelayMs: 50,
    });
    ws.onCommand("query", () => params.reply());
    ws.start();
    await waitFor(
      () => params.server.workerWs.connectedWorkers(),
      (xs) => xs.includes(params.workerId),
    );
    return ws;
  }

  async function query(url: string, workflowId: string): Promise<Response> {
    return await fetch(`${url}/api/runs/${workflowId}/query`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ name: "status" }),
    });
  }

  it("answers from the worker holding the run, not one keeping its suspended handlers", async () => {
    const { server, storage, url, close } = listenServer();
    try {
      await storage.createWorkflow({ workflowId: "moved", workflowName: "wf", input: {} });
      // A ran it first and kept its handlers after it suspended; it answers first.
      const a = await worker({
        server,
        url,
        workerId: "w-a",
        reply: () => ({ hosted: true, live: false, openedAtMs: 1_000, result: "stale from A" }),
      });
      // B resumed it and holds it now; it answers later.
      let answerB: () => void = () => {};
      const bAnswered = new Promise<void>((r) => (answerB = r));
      const b = await worker({
        server,
        url,
        workerId: "w-b",
        reply: async () => {
          await bAnswered;
          return { hosted: true, live: true, openedAtMs: 2_000, result: "live from B" };
        },
      });
      const res = query(url, "moved");
      await new Promise((r) => setTimeout(r, 50));
      answerB();
      expect(await (await res).json()).toEqual({ result: "live from B" });

      // The live host's handler error is the answer, not A's stale state.
      const failing = await worker({
        server,
        url,
        workerId: "w-b2",
        reply: () => ({ hosted: true, live: true, openedAtMs: 3_000, error: "handler threw" }),
      });
      await b.stop();
      const errored = await query(url, "moved");
      expect(errored.status).toBe(500);
      expect(((await errored.json()) as { message: string }).message).toBe("handler threw");

      await a.stop();
      await failing.stop();
    } finally {
      close();
    }
  });

  it("without a live host, the latest suspended host answers", async () => {
    const { server, storage, url, close } = listenServer();
    try {
      await storage.createWorkflow({ workflowId: "parked", workflowName: "wf", input: {} });
      const later = await worker({
        server,
        url,
        workerId: "w-later",
        reply: () => ({ hosted: true, live: false, openedAtMs: 2_000, result: "from the resume" }),
      });
      const earlier = await worker({
        server,
        url,
        workerId: "w-earlier",
        reply: () => ({
          hosted: true,
          live: false,
          openedAtMs: 1_000,
          result: "from the first run",
        }),
      });
      const res = await query(url, "parked");
      expect(await res.json()).toEqual({ result: "from the resume" });
      await later.stop();
      await earlier.stop();
    } finally {
      close();
    }
  });

  it("a run that ended answers 404 though a worker keeps its suspended handlers", async () => {
    const { server, storage, url, close } = listenServer();
    try {
      await storage.createWorkflow({ workflowId: "ended", workflowName: "wf", input: {} });
      await storage.completeWorkflow({ workflowId: "ended", result: "done" });
      const a = await worker({
        server,
        url,
        workerId: "w-left",
        reply: () => ({ hosted: true, live: false, openedAtMs: 1_000, result: "stale" }),
      });
      const res = await query(url, "ended");
      expect(res.status).toBe(404);
      await a.stop();
    } finally {
      close();
    }
  });
});
