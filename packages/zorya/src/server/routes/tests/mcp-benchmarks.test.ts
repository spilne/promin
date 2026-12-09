// ---------------------------------------------------------------------------
// MCP endpoint benchmarks end to end: a suite with per-case tool-call
// expectations, run against an endpoint version once per model through
// POST /api/mcp-endpoints/:id/benchmarks. Each model is a scripted LLM, one
// that calls the right tool with the right arguments and one that doesn't;
// the cases reach the endpoint in process and call its real tool in the
// benchmark's namespace.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import {
  InMemoryAgentRegistry,
  InMemoryMcpEndpointRegistry,
  InMemoryModelCatalog,
  createScopedTool,
  tool,
  type LLMProvider,
  type Message,
} from "@promin/agent";
import {
  InMemoryEvalRunStore,
  InMemoryEvalSuiteRegistry,
  type EvalRunRecord,
  type EvalSuiteInput,
  type StoredEvalRun,
} from "@promin/evals";
import {
  InMemoryNamespaceRegistry,
  InMemoryWorkflowStorage,
  createWorkflowRunner,
} from "@promin/workflow";
import { z } from "zod";
import { LocalWorkflows, ZoryaAgents, ZoryaEvals, ZoryaMcpEndpoints } from "../../../index.ts";
import { ZoryaServer } from "../../server.ts";
import type { ScopeAuthorizer } from "../agent-gateway-kit.ts";
import type { McpBenchmarkStartedResponse } from "../mcp-benchmarks.ts";

const forecasts: Array<{ city: string; scope: string }> = [];
const forecast = createScopedTool({
  name: "forecast",
  description: "Weather forecast for a city.",
  parameters: z.object({ city: z.string(), days: z.number().optional() }),
  execute: async ({ city }, ctx) => {
    forecasts.push({ city, scope: `${ctx.namespaceId}/${ctx.resourceId}` });
    return `${city}: sunny`;
  },
});
const deleteAll = tool({
  name: "delete_all",
  description: "Delete everything.",
  parameters: z.object({}),
  execute: async () => "deleted",
});

const SUITE: EvalSuiteInput & { readonly id: string } = {
  id: "weather-bench",
  description: "Uses the forecast tool well",
  dataset: {
    kind: "inline",
    id: "weather",
    cases: [
      {
        id: "paris",
        input: "Weather in Paris?",
        metadata: { toolCalls: { calls: [{ tool: "forecast", args: { city: "Paris" } }] } },
      },
      {
        id: "greeting",
        input: "Hello!",
        metadata: { toolCalls: { none: true } },
      },
    ],
  },
  scorers: [{ kind: "toolCalls", defaults: { forbidden: ["delete_all"] } }],
  metadata: { mcpEndpointIds: ["weather"] },
};

function lastUser(messages: ReadonlyArray<Message>): string {
  const last = messages.findLast((m) => m.role === "user");
  return typeof last?.content === "string" ? last.content : "";
}

/** Calls `forecast` for weather questions (`city` as given), answers otherwise. */
function weatherModel(city: (asked: string) => string): LLMProvider {
  return {
    chat: async (params) => {
      if (params.messages.at(-1)?.role === "tool") {
        return { content: "Done.", finishReason: "stop" };
      }
      const task = lastUser(params.messages);
      if (!task.startsWith("Weather")) return { content: "Hi!", finishReason: "stop" };
      return {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [{ id: "t1", name: "forecast", input: { city: city(task) } }],
        usage: { inputTokens: 12, outputTokens: 3 },
      };
    },
  };
}

const authorizeScope: ScopeAuthorizer = ({ req, scope }) =>
  scope.kind === "operator" || req.headers.get("x-tenant") === scope.namespaceId;

async function boot() {
  const storage = new InMemoryWorkflowStorage();
  const runner = createWorkflowRunner({ storage });
  const workflows = new LocalWorkflows({
    storage,
    runner,
    definitions: {},
    sleepScanIntervalMs: 0,
    signalScanIntervalMs: 0,
  });
  const models = new InMemoryModelCatalog([
    { provider: "test", id: "good", llm: weatherModel(() => "Paris") },
    { provider: "test", id: "bad", llm: weatherModel(() => "paris, fr") },
  ]);
  const agents = new ZoryaAgents({
    registry: new InMemoryAgentRegistry(),
    resolve: () => {
      throw new Error("no agents here");
    },
    models,
    authorizeScope,
  });
  const endpoints = new ZoryaMcpEndpoints({
    registry: new InMemoryMcpEndpointRegistry(),
    tools: [{ forecast, delete_all: deleteAll }],
  });
  await endpoints.registry.register({
    id: "weather",
    instructions: "Answer weather questions with forecast.",
    tools: [
      { kind: "tool", tool: "forecast" },
      { kind: "tool", tool: "delete_all" },
    ],
    namespaces: ["acme"],
  });
  const suites = new InMemoryEvalSuiteRegistry();
  await suites.register(SUITE);
  const evals = new ZoryaEvals({ suites, runs: new InMemoryEvalRunStore(), workflows, agents });
  const namespaces = new InMemoryNamespaceRegistry();
  await namespaces.create({ id: "acme" });
  await namespaces.create({ id: "globex" });
  const server = new ZoryaServer({
    insecure: true,
    workflows,
    agents,
    evals,
    namespaces,
    mcpEndpoints: endpoints,
  });
  const send = (params: { method: string; path: string; body?: unknown; tenant?: string }) =>
    server.handle(
      new Request(`http://zorya${params.path}`, {
        method: params.method,
        headers: {
          "content-type": "application/json",
          ...(params.tenant !== undefined && { "x-tenant": params.tenant }),
        },
        ...(params.body !== undefined && { body: JSON.stringify(params.body) }),
      }),
    );
  return { send, endpoints };
}

type Harness = Awaited<ReturnType<typeof boot>>;

async function waitForRun(h: Harness, runId: string): Promise<StoredEvalRun> {
  for (let i = 0; i < 2_000; i++) {
    const res = await h.send({ method: "GET", path: `/api/evals/runs/${runId}`, tenant: "acme" });
    const run = (await res.json()) as StoredEvalRun;
    if (run.status !== "running") return run;
    await new Promise((resolve) => setTimeout(resolve, 0));
  }
  throw new Error("run never ended");
}

const START = {
  suiteId: "weather-bench",
  models: [
    { provider: "test", id: "good" },
    { provider: "test", id: "bad" },
  ],
  namespaceId: "acme",
};

describe("MCP endpoint benchmarks", () => {
  it("runs the suite once per model and tells the models apart", async () => {
    const h = await boot();
    const res = await h.send({
      method: "POST",
      path: "/api/mcp-endpoints/weather/benchmarks",
      body: START,
      tenant: "acme",
    });
    expect(res.status).toBe(202);
    const started = (await res.json()) as McpBenchmarkStartedResponse;
    expect(started.endpointVersion).toBe("v1");
    expect(started.runs.map((r) => r.model.id)).toEqual(["good", "bad"]);

    const [good, bad] = await Promise.all(started.runs.map((r) => waitForRun(h, r.runId)));
    expect(good?.status).toBe("completed");
    expect(good?.targetId).toBe("mcp:weather");
    expect(good?.metadata).toMatchObject({
      mcpEndpointId: "weather",
      model: { provider: "test", id: "good" },
      batchId: started.batchId,
    });
    expect(good?.totals?.passRate).toBe(1);
    expect(bad?.totals?.passRate).toBe(0.5);
    const paris = bad?.caseResults.find((c) => c.caseId === "paris");
    expect(paris?.samples[0]?.scores[0]?.reason).toContain(
      'arg mismatch: forecast (city: expected "Paris", got "paris, fr")',
    );
    // The real tool ran, in the benchmark's namespace under the run's resource.
    expect(forecasts.map((f) => f.scope)).toContain(`acme/eval-${good?.runId}`);

    const listed = await h.send({
      method: "GET",
      path: "/api/mcp-endpoints/weather/benchmarks?namespaceId=acme",
      tenant: "acme",
    });
    const runs = ((await listed.json()) as { runs: EvalRunRecord[] }).runs;
    expect(runs.map((r) => r.runId).sort()).toEqual(started.runs.map((r) => r.runId).sort());
  });

  it("refuses namespaces, models and endpoints it cannot benchmark", async () => {
    const h = await boot();
    const start = (body: object, tenant = "acme") =>
      h.send({ method: "POST", path: "/api/mcp-endpoints/weather/benchmarks", body, tenant });
    expect((await start(START, "globex")).status).toBe(403);
    const notAllowed = await start({ ...START, namespaceId: "globex" }, "globex");
    expect(notAllowed.status).toBe(404);
    expect(((await notAllowed.json()) as { error: string }).error).toBe("namespace_not_allowed");
    const unknownModel = await start({ ...START, models: [{ provider: "test", id: "nope" }] });
    expect(unknownModel.status).toBe(400);
    const missing = await h.send({
      method: "POST",
      path: "/api/mcp-endpoints/nope/benchmarks",
      body: START,
      tenant: "acme",
    });
    expect(missing.status).toBe(404);
    await h.endpoints.registry.setEnabled({ id: "weather", enabled: false });
    expect((await start(START)).status).toBe(410);
    expect((await start({ ...START, models: [] })).status).toBe(400);
  });
});
