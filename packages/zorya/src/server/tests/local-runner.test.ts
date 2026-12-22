import { describe, expect, it } from "bun:test";
import { InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import { ZoryaClient, ZoryaRunner } from "@promin/zorya-client";
import { QueuedWorkflows } from "../services/workflows/queued-workflows.ts";
import { ZoryaServer } from "../server.ts";
import type { ZoryaServerConfig } from "../server-config.ts";

const WORKER_KEY = "worker-key-0123456789";

function setup(remoteWorkers: ZoryaServerConfig["remoteWorkers"] = { apiKeys: [WORKER_KEY] }) {
  const storage = new InMemoryWorkflowStorage();
  const server = new ZoryaServer({
    workflows: new QueuedWorkflows({ storage }),
    apiKeys: ["operator-key-0123456789"],
    remoteWorkers,
    logger: { log() {}, warn() {}, error() {} },
  });
  const client = new ZoryaClient({
    url: "http://zorya",
    apiKey: WORKER_KEY,
    fetch: (req) => server.handle(req),
  });
  return { server, storage, runner: new ZoryaRunner({ client }) };
}

const double = workflow<number>({ name: "local-double", version: "2", metadata: { team: "a" } })
  .step("double", ({ input }) => input * 2)
  .build();

describe("ZoryaRunner against a server", () => {
  it("runs a workflow no worker advertises and records it", async () => {
    const { storage, runner } = setup();

    const output = await runner.run(double, 21, {
      workflowId: "local-1",
      namespace: "tenant-a",
      metadata: { tag: "t" },
    });

    expect(output).toBe(42);
    const row = await storage.loadWorkflow("local-1");
    expect(row).toMatchObject({
      status: "completed",
      namespace: "tenant-a",
      version: "2",
      runSource: "api",
      metadata: { team: "a", tag: "t" },
    });
  });

  it("starts a run and hands back its handle", async () => {
    const { runner } = setup();

    const handle = await runner.start(double, 4, { workflowId: "local-start" });

    expect(await handle.result({ timeoutMs: 5_000 })).toBe(8);
  });

  it("answers a repeated run id with the first run's result", async () => {
    const { runner } = setup();
    await runner.run(double, 1, { workflowId: "local-again" });

    expect(await runner.run(double, 1, { workflowId: "local-again" })).toBe(2);
  });

  it("refuses a run id that belongs to another workflow", async () => {
    const { runner } = setup();
    await runner.run(double, 1, { workflowId: "local-taken" });
    const other = workflow<number>({ name: "local-other" })
      .step("same", ({ input }) => input)
      .build();

    const result = await runner.runSafe(other, 1, { workflowId: "local-taken" });

    expect(String(result.error)).toContain("409");
  });
});

describe("POST /api/worker-protocol/start-local-run", () => {
  const body = { workflowName: "local-raw", workflowId: "raw-1", startToken: "token-1" };

  function post(params: { server: ZoryaServer; body: object }) {
    return params.server.handle(
      new Request("http://zorya/api/worker-protocol/start-local-run", {
        method: "POST",
        headers: { "content-type": "application/json", authorization: `Bearer ${WORKER_KEY}` },
        body: JSON.stringify(params.body),
      }),
    );
  }

  it("reports a resend as its own run and another call's run as existing", async () => {
    const { server } = setup();
    await post({ server, body });

    const resent = await post({ server, body });
    const other = await post({ server, body: { ...body, startToken: "token-2" } });

    expect(await resent.json()).toEqual({ workflowId: "raw-1" });
    expect(await other.json()).toEqual({ workflowId: "raw-1", existing: true });
  });

  it("holds a namespaced credential to its namespaces", async () => {
    const { server } = setup({
      credentials: [{ key: WORKER_KEY, workerId: "app", namespaces: ["team-a"] }],
    });

    expect((await post({ server, body })).status).toBe(403);
    expect((await post({ server, body: { ...body, namespace: "team-b" } })).status).toBe(403);
    expect((await post({ server, body: { ...body, namespace: "team-a" } })).status).toBe(200);
  });
});
