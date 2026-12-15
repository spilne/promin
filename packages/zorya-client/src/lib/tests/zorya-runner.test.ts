import { describe, expect, it } from "bun:test";
import { InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import { createWorkflowStorageHandler } from "@promin/workflow-remote";
import { ZoryaClient } from "../zorya-client.ts";
import { ZoryaRunner } from "../zorya-runner.ts";

describe("ZoryaRunner", () => {
  it("persists namespace and metadata through start", async () => {
    const storage = new InMemoryWorkflowStorage();
    const storageHandler = createWorkflowStorageHandler(storage);
    const created: unknown[] = [];
    const createWorkflow = storage.createWorkflow.bind(storage);
    storage.createWorkflow = async (params) => {
      created.push(params);
      return createWorkflow(params);
    };
    const client = new ZoryaClient({
      url: "http://runner.test",
      fetch: (req) => storageHandler(req),
    });
    const runner = new ZoryaRunner({ client });
    const wf = workflow<number>({ name: "scoped-start" })
      .step("double", ({ input }) => input * 2)
      .build();

    const handle = await runner.start(wf, 21, {
      workflowId: "scoped-start-1",
      namespace: "tenant-a",
      metadata: { tag: "from-start" },
    });
    expect(handle.workflowId).toBe("scoped-start-1");
    await handle.result({ timeoutMs: 5_000 });
    const row = await storage.loadWorkflow("scoped-start-1");
    expect(created).toContainEqual(expect.objectContaining({ namespace: "tenant-a" }));
    expect(row?.namespace).toBe("tenant-a");
    expect(row?.metadata).toMatchObject({ tag: "from-start" });
  });

  it("preserves namespace and metadata through run and runSafe", async () => {
    const storage = new InMemoryWorkflowStorage();
    const storageHandler = createWorkflowStorageHandler(storage);
    const client = new ZoryaClient({
      url: "http://runner.test",
      fetch: (req) => storageHandler(req),
    });
    const runner = new ZoryaRunner({ client });
    const wf = workflow<number>({ name: "scoped-run" })
      .step("identity", ({ input }) => input)
      .build();

    expect(
      await runner.run(wf, 7, {
        workflowId: "scoped-run-1",
        namespace: "tenant-run",
        metadata: { tag: "from-run" },
      }),
    ).toBe(7);
    const safe = await runner.runSafe(wf, 8, {
      workflowId: "scoped-run-safe-1",
      namespace: "tenant-safe",
      metadata: { tag: "from-run-safe" },
    });
    expect(safe).toEqual({ data: 8, error: null });

    const runRow = await storage.loadWorkflow("scoped-run-1");
    const safeRow = await storage.loadWorkflow("scoped-run-safe-1");
    expect(runRow?.namespace).toBe("tenant-run");
    expect(runRow?.metadata).toMatchObject({ tag: "from-run" });
    expect(safeRow?.namespace).toBe("tenant-safe");
    expect(safeRow?.metadata).toMatchObject({ tag: "from-run-safe" });
  });

  it("returns preparation storage failures from runSafe", async () => {
    const storage = new InMemoryWorkflowStorage();
    const storageHandler = createWorkflowStorageHandler(storage);
    const client = new ZoryaClient({
      url: "http://runner.test",
      fetch: async (req) => {
        if (req.url.includes("/rpc/storage") && req.method === "POST")
          return Response.json({ error: "storage unavailable" }, { status: 400 });
        return storageHandler(req);
      },
    });
    const runner = new ZoryaRunner({ client });
    const wf = workflow<number>({ name: "storage-error" })
      .step("identity", ({ input }) => input)
      .build();

    const result = await runner.runSafe(wf, 1, {
      workflowId: "storage-error-1",
      namespace: "tenant-a",
    });
    expect(result.data).toBeNull();
    expect(result.error).toBeDefined();
  });
});
