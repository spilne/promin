// ---------------------------------------------------------------------------
// POST /api/runs/:id/query — the overall query timeout is a timer on the
// injected clock, cleared once the race settles.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { FakeWallClock, type WorkflowStorage } from "@promin/workflow";
import type { WorkerWebSocketServer } from "../../services/worker-ws-server.ts";
import { queryRun } from "../query.ts";

/** Yield to the event loop until `predicate` holds (bounded). */
async function waitFor(predicate: () => boolean): Promise<void> {
  for (let i = 0; i < 1_000 && !predicate(); i++) {
    await new Promise<void>((r) => setImmediate(r));
  }
  expect(predicate()).toBe(true);
}

/** A worker WS double whose every worker answers with `reply()`. */
function fakeWorkerWs(params: {
  workers: string[];
  reply: () => Promise<unknown>;
  onNamespace?: (namespace: string | undefined) => void;
}): WorkerWebSocketServer {
  return {
    workersForNamespace: (namespace?: string) => {
      params.onNamespace?.(namespace);
      return params.workers;
    },
    requestEach: (req: { workerIds: readonly string[] }) =>
      req.workerIds.map((workerId) => ({ workerId, reply: params.reply() })),
  } as unknown as WorkerWebSocketServer;
}

function queryReq(body: unknown): Request {
  return new Request("http://x/api/runs/wf-1/query", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify(body),
  });
}

const storage = {
  loadWorkflow: async () => ({ namespace: "tenant-a" }),
} as unknown as WorkflowStorage;

describe("queryRun — timeout on an injected clock", () => {
  it("answers 504 once the clock reaches timeoutMs when no worker replies", async () => {
    const clock = FakeWallClock.create("2026-01-01T00:00:00Z");
    // A connected worker that never answers.
    const workerWs = fakeWorkerWs({
      workers: ["w-1"],
      reply: () => new Promise<never>(() => {}),
    });

    let settled = false;
    const pending = queryRun({ workerWs, storage, clock })(
      queryReq({ name: "status", timeoutMs: 2_000 }),
      {
        id: "wf-1",
      },
    ).then((res) => {
      settled = true;
      return res;
    });

    await waitFor(() => clock.pendingCount() === 1);
    clock.advance(1_999);
    await new Promise<void>((r) => setImmediate(r));
    expect(settled).toBe(false);

    clock.advance(1);
    const res = await pending;
    expect(res.status).toBe(504);
    expect(clock.pendingCount()).toBe(0);
  });

  it("clears the timeout timer when a worker answers first", async () => {
    const clock = FakeWallClock.create("2026-01-01T00:00:00Z");
    let selectedNamespace: string | undefined;
    const workerWs = fakeWorkerWs({
      workers: ["w-1"],
      reply: async () => ({ hosted: true, result: { phase: "ready" } }),
      onNamespace: (namespace) => {
        selectedNamespace = namespace;
      },
    });

    const res = await queryRun({ workerWs, storage, clock })(queryReq({ name: "status" }), {
      id: "wf-1",
    });
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ result: { phase: "ready" } });
    expect(selectedNamespace).toBe("tenant-a");
    expect(clock.pendingCount()).toBe(0);
  });
});
