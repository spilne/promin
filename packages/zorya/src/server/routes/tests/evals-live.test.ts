// ---------------------------------------------------------------------------
// Live scoring through `ZoryaServer.handle`: a recipe opts in with
// `backend.liveScoring` (checked against the host's scorer catalog), its
// thread turns are scored off the request path, the scores are read back
// (list, aggregates, week-over-week summary, catalog) under the eval routes'
// namespace checks, and a failing score's turn goes into the agent's
// datasets through the operator feedback route.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import {
  InMemoryAgentRegistry,
  InMemoryMemoryStore,
  InMemoryRoleRegistry,
  resolveLocalAgent,
  type AgentLiveScoringRecipe,
} from "@promin/agent";
import {
  InMemoryEvalDatasetStore,
  InMemoryEvalRunStore,
  InMemoryEvalSuiteRegistry,
  InMemoryLiveScoreStore,
} from "@promin/evals";
import { InMemoryWorkflowStorage, createWorkflowRunner } from "@promin/workflow";
import { LocalWorkflows, ZoryaAgents, ZoryaEvals } from "../../../index.ts";
import { ZoryaServer } from "../../server.ts";
import type { ScopeAuthorizer } from "../agent-gateway-kit.ts";
import type {
  LiveAggregatesResponse,
  LiveScoresResponse,
  LiveSummaryResponse,
  ScorerCatalogResponse,
} from "../evals-live.ts";

function backend(liveScoring?: AgentLiveScoringRecipe) {
  return {
    type: "local" as const,
    model: { provider: "test", id: "m" },
    role: { inline: { systemPrompt: "echo", tools: [] as string[] } },
    ...(liveScoring !== undefined && { liveScoring }),
  };
}

async function boot(opts: { authorizeScope?: ScopeAuthorizer; live?: boolean } = {}) {
  const storage = new InMemoryWorkflowStorage();
  const runner = createWorkflowRunner({ storage });
  const workflows = new LocalWorkflows({
    storage,
    runner,
    definitions: {},
    sleepScanIntervalMs: 0,
    signalScanIntervalMs: 0,
  });
  const registry = new InMemoryAgentRegistry();
  const memory = new InMemoryMemoryStore();
  const datasets = new InMemoryEvalDatasetStore();
  const agents = new ZoryaAgents({
    registry,
    memory,
    roles: new InMemoryRoleRegistry(),
    resolve: (recipe) =>
      resolveLocalAgent(recipe, {
        runner,
        memory,
        tools: {},
        // Answers "hello" to a greeting, "nope" otherwise.
        llm: () => ({
          chat: async (params) => {
            const last = params.messages.findLast((m) => m.role === "user");
            const task = typeof last?.content === "string" ? last.content : "";
            return { content: task.startsWith("hi") ? "hello" : "nope", finishReason: "stop" };
          },
        }),
      }),
    ...(opts.authorizeScope !== undefined && { authorizeScope: opts.authorizeScope }),
  });
  const evals = new ZoryaEvals({
    suites: new InMemoryEvalSuiteRegistry(),
    runs: new InMemoryEvalRunStore(),
    datasets,
    workflows,
    agents,
    ...(opts.live !== false && {
      live: {
        store: new InMemoryLiveScoreStore(),
        scorers: { greets: { kind: "regexMatch", pattern: "hello", threshold: 1 } },
      },
    }),
  });
  const server = new ZoryaServer({ insecure: true, workflows, agents, evals });
  const send = async (params: { method: string; path: string; body?: unknown }) =>
    server.handle(
      new Request(`http://zorya${params.path}`, {
        method: params.method,
        headers: { "content-type": "application/json" },
        ...(params.body !== undefined && { body: JSON.stringify(params.body) }),
      }),
    );
  const json = async <T>(params: { method?: string; path: string }): Promise<T> => {
    const res = await send({ method: params.method ?? "GET", path: params.path });
    expect(res.status).toBe(200);
    return (await res.json()) as T;
  };
  return { send, json, evals, datasets };
}

type Harness = Awaited<ReturnType<typeof boot>>;

const SCOPE = { namespaceId: "acme", resourceId: "alice" };

async function createBot(h: Harness, liveScoring?: AgentLiveScoringRecipe): Promise<Response> {
  return h.send({
    method: "POST",
    path: "/api/agents",
    body: { id: "bot", backend: backend(liveScoring) },
  });
}

/** Send each task as a turn of thread t1, then wait for scoring to finish. */
async function chat(h: Harness, tasks: string[]): Promise<void> {
  for (const task of tasks) {
    const sent = await h.send({
      method: "POST",
      path: "/api/agents/bot/threads/t1",
      body: { ...SCOPE, task },
    });
    expect(sent.status).toBe(200);
  }
  await h.evals.live?.drain();
}

describe("live scoring routes", () => {
  it("validates a recipe's live scoring against the host's catalog", async () => {
    const h = await boot();
    const unknown = await createBot(h, { scorerRefs: ["ghost"] });
    expect(unknown.status).toBe(400);
    expect(((await unknown.json()) as { error: string }).error).toBe("invalid_live_scoring");
    const badRate = await createBot(h, { scorerRefs: ["greets"], sampling: { rate: 2 } });
    expect(badRate.status).toBe(400);
    expect((await createBot(h, { scorerRefs: ["greets"] })).status).toBe(201);

    const off = await boot({ live: false });
    const refused = await createBot(off, { scorerRefs: ["greets"] });
    expect(refused.status).toBe(400);
    expect(((await refused.json()) as { error: string }).error).toBe("invalid_live_scoring");
    expect((await off.send({ method: "GET", path: "/api/evals/live/scores" })).status).toBe(404);
    const catalog = await off.json<ScorerCatalogResponse>({ path: "/api/evals/scorers" });
    expect(catalog.live).toBeNull();
  });

  it("scores opted-in turns and reads them back", async () => {
    const h = await boot();
    expect((await createBot(h, { scorerRefs: ["greets"] })).status).toBe(201);
    await chat(h, ["hi there", "what is 2+2"]);

    const catalog = await h.json<ScorerCatalogResponse>({ path: "/api/evals/scorers" });
    expect(catalog.live?.refs.map((r) => r.ref)).toEqual(["greets"]);
    expect(catalog.scorers.some((s) => s.kind === "toxicity")).toBe(true);

    const all = await h.json<LiveScoresResponse>({
      path: "/api/evals/live/scores?namespaceId=acme&agentId=bot",
    });
    expect(all.records).toHaveLength(2);
    expect(all.records.every((r) => r.threadId === "t1" && r.resourceId === "alice")).toBe(true);
    expect(all.records.every((r) => r.runId.startsWith("thread-turn-"))).toBe(true);

    const failing = await h.json<LiveScoresResponse>({
      path: "/api/evals/live/scores?namespaceId=acme&agentId=bot&passed=false",
    });
    expect(failing.records).toHaveLength(1);
    expect(failing.records[0]?.metadata?.input).toBe("what is 2+2");

    const aggregates = await h.json<LiveAggregatesResponse>({
      path: "/api/evals/live/aggregates?namespaceId=acme&agentId=bot",
    });
    expect(aggregates.buckets).toEqual([
      expect.objectContaining({ scorerId: "greets", count: 2, passed: 1, passRate: 0.5 }),
    ]);
    const summary = await h.json<LiveSummaryResponse>({
      path: "/api/evals/live/summary?namespaceId=acme&agentId=bot",
    });
    expect(summary.scorers).toEqual([
      expect.objectContaining({
        scorerId: "greets",
        recent: expect.objectContaining({ count: 2, failRate: 0.5 }),
        alert: null,
      }),
    ]);

    // Another namespace sees none of it.
    const other = await h.json<LiveScoresResponse>({
      path: "/api/evals/live/scores?namespaceId=other",
    });
    expect(other.records).toEqual([]);
  });

  it("puts a failing turn into the agent's datasets through the feedback route", async () => {
    const h = await boot();
    await createBot(h, { scorerRefs: ["greets"] });
    await chat(h, ["what is 2+2"]);
    const [record] = (
      await h.json<LiveScoresResponse>({
        path: "/api/evals/live/scores?namespaceId=acme&passed=false",
      })
    ).records;
    const rated = await h.send({
      method: "POST",
      path: `/api/agents/bot/threads/${record!.threadId}/feedback`,
      body: {
        namespaceId: record!.namespaceId,
        resourceId: record!.resourceId,
        workflowId: record!.runId,
        rating: "negative",
        comment: `live score ${record!.scorerId}`,
        expected: "4",
      },
    });
    expect(rated.status).toBe(201);
    const ids = (await rated.json()) as { datasetId: string; regressionDatasetId: string };
    expect((await h.datasets.get(ids.datasetId))?.[0]).toMatchObject({
      input: "what is 2+2",
      tags: expect.arrayContaining(["negative"]),
    });
    expect((await h.datasets.get(ids.regressionDatasetId))?.[0]).toMatchObject({
      input: "what is 2+2",
      expected: "4",
    });
  });

  it("leaves turns of a recipe without live scoring unscored", async () => {
    const h = await boot();
    await createBot(h);
    await chat(h, ["hi"]);
    const page = await h.json<LiveScoresResponse>({ path: "/api/evals/live/scores" });
    expect(page.records).toEqual([]);
  });

  it("checks reads against the caller's namespace", async () => {
    let allowed = "acme";
    const h = await boot({
      authorizeScope: ({ scope }) => scope.kind === "operator" || scope.namespaceId === allowed,
    });
    for (const path of ["scores", "aggregates", "summary"]) {
      const missing = await h.send({ method: "GET", path: `/api/evals/live/${path}` });
      expect(missing.status).toBe(400);
      allowed = "other";
      const forbidden = await h.send({
        method: "GET",
        path: `/api/evals/live/${path}?namespaceId=acme`,
      });
      expect(forbidden.status).toBe(403);
      allowed = "acme";
      expect(
        (await h.send({ method: "GET", path: `/api/evals/live/${path}?namespaceId=acme` })).status,
      ).toBe(200);
    }
  });
});
