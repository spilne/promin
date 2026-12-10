import { describe, expect, it } from "bun:test";
import { InMemoryWorkflowStorage, createWorkflowRunner } from "@promin/workflow";
import { createZoryaFetchHandler } from "../http-adapters.ts";
import { ZoryaServer } from "../server.ts";
import { LocalWorkflows } from "../services/workflows/local-workflows.ts";

function server(): ZoryaServer {
  const storage = new InMemoryWorkflowStorage();
  return new ZoryaServer({
    workflows: new LocalWorkflows({
      storage,
      runner: createWorkflowRunner({ storage }),
      definitions: {},
      sleepScanIntervalMs: 0,
      signalScanIntervalMs: 0,
    }),
    insecure: true,
    logger: { log() {}, warn() {}, error() {} },
  });
}

describe("Zorya HTTP adapters", () => {
  it("serves the neutral Request/Response core without Bun.serve", async () => {
    const zorya = server();
    const fetch = createZoryaFetchHandler(zorya);
    const response = await fetch(new Request("http://example.test/api/health"));
    expect(response.status).toBe(200);
    expect(await response.json()).toEqual({ ok: true });
    await zorya.stop();
  });

  it("applies the same route-aware body limits outside the Bun listener", async () => {
    const zorya = server();
    const fetch = createZoryaFetchHandler(zorya, { maxRequestBodySize: 8 });
    const response = await fetch(
      new Request("http://example.test/api/workflows/missing/runs", {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify({ input: "too large" }),
      }),
    );
    expect(response.status).toBe(413);
    await zorya.stop();
  });

  it("runs host admission inside request tracing before routing", async () => {
    const storage = new InMemoryWorkflowStorage();
    const seen: string[] = [];
    const zorya = new ZoryaServer({
      workflows: new LocalWorkflows({
        storage,
        runner: createWorkflowRunner({ storage }),
        definitions: {},
        sleepScanIntervalMs: 0,
        signalScanIntervalMs: 0,
      }),
      requestAdmission: (request) => {
        seen.push(new URL(request.url).pathname);
        return Response.json({ error: "limited" }, { status: 429 });
      },
      insecure: true,
      logger: { log() {}, warn() {}, error() {} },
    });
    const response = await createZoryaFetchHandler(zorya)(
      new Request("http://example.test/api/health"),
    );
    expect(response.status).toBe(429);
    expect(seen).toEqual(["/api/health"]);
    await zorya.stop();
  });
});

describe("Zorya OpenAPI", () => {
  it("reflects the configured route manifest, path params and auth planes", async () => {
    const zorya = server();
    const document = zorya.openApiDocument({ serverUrl: "https://zorya.example.com" }) as {
      openapi: string;
      paths: Record<string, Record<string, { security: object[]; parameters?: object[] }>>;
      servers: Array<{ url: string }>;
    };
    expect(document.openapi).toBe("3.1.0");
    expect(document.servers).toEqual([{ url: "https://zorya.example.com" }]);
    expect(document.paths["/api/health"]?.get?.security).toEqual([]);
    const run = document.paths["/api/runs/{id}"]?.get;
    expect(run?.security).toEqual([{ operatorBearer: [] }]);
    expect(run?.parameters).toContainEqual({
      name: "id",
      in: "path",
      required: true,
      schema: { type: "string" },
    });
    await zorya.stop();
  });
});
