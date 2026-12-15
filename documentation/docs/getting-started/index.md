---
title: Getting Started
description: Install promin, build an agent, evaluate it, run it on Zorya, and write a durable workflow.
---

Promin is a self-hosted TypeScript stack for durable AI agents and workflows. Every agent turn runs as a durable workflow, so a turn that crashes or waits for a human continues where it stopped. Finished model and tool calls replay from the journal; they do not run again. This guide follows one path from start to finish:

1. [Install](#install) the packages.
2. [Build an agent](#build-an-agent) with a tool and a conversation thread.
3. [Evaluate it](#evaluate-it) on a dataset, offline.
4. [Run it on Zorya](#run-it-on-zorya), the self-hosted server and dashboard.
5. [Write a durable workflow](#write-a-durable-workflow), the engine agents run on.
6. [Make it survive restarts](#make-it-survive-restarts) with SQLite or Postgres.

If you already know another agent framework, [Concepts](/docs/getting-started/concepts) maps its vocabulary to promin's.

## Install

```bash
bun add @promin/agent @promin/workflow zod    # agents and the durable runner they run on
bun add @promin/evals                         # datasets, scorers, run history, promotion gates
bun add @promin/zorya @promin/zorya-client    # self-hosted server, dashboard and its client
```

Add the storage your deployment uses, and the data packages if you need them:

```bash
bun add @promin/sqlite           # single host: workflow, agent memory and eval stores on one file
bun add @promin/postgres         # several hosts: storage, step queue, scheduler, leases, pgvector
bun add @promin/redis            # Redis workflow storage, step queue, scheduler
bun add @promin/workflow-remote  # workflow storage and workers over HTTP
bun add @promin/container        # run steps in Docker, Kubernetes or a local process
bun add @promin/data             # DataFrame, profiling, diff, quality checks
bun add @promin/duckdb           # DuckDB executor for analytical queries
```

| Package                   | What it provides                                                                          |
| ------------------------- | ----------------------------------------------------------------------------------------- |
| `@promin/agent`           | `LocalAgent`, durable turns, tools, memory, approvals, MCP, retrieval, sub-agents, traces |
| `@promin/evals`           | `runEval`, datasets, scorers, run history, eval suites, live scoring, promotion gates     |
| `@promin/zorya`           | `ZoryaServer`: agent gateway, workflow runs, schedules, workers, evals, dashboard         |
| `@promin/zorya-client`    | Typed HTTP client for Zorya and remote workflow workers                                   |
| `@promin/workflow`        | Durable workflows, DAG steps, compensation, distributed workers, schedulers, SQL models   |
| `@promin/postgres`        | Postgres workflow storage, step queue, scheduler, leases, registries, agent stores        |
| `@promin/sqlite`          | SQLite workflow storage, step queue, scheduler, leases, registries, agent stores          |
| `@promin/redis`           | Redis workflow storage, step queue, scheduler, state machine storage                      |
| `@promin/workflow-remote` | Workflow storage and worker RPC over HTTP                                                 |
| `@promin/container`       | Container step executor (Docker, Kubernetes, local process)                               |
| `@promin/data`            | DataFrame, data profiler, diff, quality, contracts                                        |
| `@promin/duckdb`          | DuckDB executor for analytical queries                                                    |

Promin is built on [perfect](https://github.com/spilne/perfect). For resilient async actions, streams with backpressure and concurrency primitives, use `@spilne/perfect-core` directly.

## Start a project with the CLI

To build agents and workflows as an application, scaffold a project and run
it with the `promin` CLI (needs [Bun](https://bun.sh)):

```bash
bun create promin my-app        # or: npm create promin@latest my-app
cd my-app && bun install
bun run dev                     # promin dev
```

The project has an agent with a tool, a durable workflow, an eval suite and
a `promin.config.ts`. `promin dev` serves them with the Zorya dashboard on
SQLite under `.promin/`, prints the URL and what it discovered, and restarts
on every save, so new and edited files show up at once. Without an API key
the agent runs on an offline scripted model; set `ANTHROPIC_API_KEY` or
`OPENAI_API_KEY` to switch it to a real one.

`promin start` runs the same project as one production process, on Postgres
when `DATABASE_URL` is set; the scaffolded `Dockerfile` and `compose.yaml`
run it next to Postgres. See the [`@promin/cli` README](https://github.com/spilne/promin/tree/main/packages/cli)
for the layout and config reference.

## Build an agent

A `LocalAgent` pairs an agent definition (model, system prompt, tools) with a workflow runner and a memory store. `agent.thread(id)` opens a conversation, and each `send` is one durable turn over the thread's history.

<!-- @embed examples/agent-quickstart.ts -->

```ts
import { agent, InMemoryMemoryStore, openai, tool } from "@promin/agent";

const apiKey = process.env.OPENAI_API_KEY;
if (!apiKey) throw new Error("Set OPENAI_API_KEY before running bun run demo:agent");

const currentTime = tool("currentTime")
  .description("Get the current UTC time.")
  .execute(() => new Date().toISOString());

const assistant = agent("quickstart-agent")
  .model(openai(process.env.OPENAI_MODEL ?? "gpt-4o", { apiKey }))
  .instructions("Answer clearly. Use the currentTime tool when asked for the time.")
  .tools(currentTime)
  .build({ memory: new InMemoryMemoryStore(), namespaceId: "quickstart" });

const thread = await assistant.thread("first-conversation", { resourceId: "demo-user" });
const first = await thread.send("What time is it in UTC?");
console.log(await first.text);
const second = await thread.send("What did I ask you in my first message?");
console.log(await second.text);
```

<!-- @end -->

From a checkout of the repository, run it with `OPENAI_API_KEY=your-key bun run demo:agent`. `anthropic`, `gemini`, `ollama` and `llamacpp` are drop-in replacements for `openai`; see [LLM adapters](/docs/agent/overview#llm-adapters).

What makes the turn durable:

- The turn is a workflow run. The model call (`think-<n>`) and each tool call are journaled activities, so recovery after a crash replays finished calls instead of running them again.
- A tool that is not marked `idempotent` is never run twice. If a crash interrupted it, the model is told the outcome is unknown. An `idempotent: true` tool runs again with the same `ctx.toolCallId`, which you pass downstream as its idempotency key.
- Give a tool `requireApproval: true` and the turn suspends until someone calls `thread.resume(callId, { approved, by })`. The suspension is durable, and the decision is recorded once.

The [agent API](/docs/agent/overview) covers tools, memory, retrieval, MCP servers, sub-agents, budgets and the full [engine contract](/docs/agent/overview#engine-contract).

## Combine an agent and a workflow

Run `bun --conditions=@promin/source examples/app-support.ts` from the
repository root. The workflow selects a team. The scripted model lets you
try the agent without credentials.

<!-- @embed examples/app-support.ts -->

```ts
import { agent, promin } from "@promin/agent";
import { scriptedLLM } from "@promin/agent/testing";
import { workflow } from "@promin/workflow";
import { z } from "zod";

export async function triageTicket() {
  const triage = workflow("triage")
    .input(z.object({ subject: z.string().min(1) }))
    .step("route", ({ input }) => (/invoice|refund/i.test(input.subject) ? "billing" : "support"))
    .build();

  // The scripted reply keeps this example offline. Supply a provider for live traffic.
  const model = scriptedLLM(["I sent your invoice question to billing."]);
  const app = promin()
    .model(model)
    .agents({ support: agent("support").instructions("Confirm the routing decision.") })
    .workflows({ triage })
    .build();

  const team = await app.workflow("triage").run({
    workflowId: "triage-42",
    input: { subject: "Where is my invoice?" },
  });
  const answer = await app.agent("support").stream(`Ticket 42 went to ${team}.`).text;
  model.assertDone();
  return { team, answer };
}

if (import.meta.main) console.log(await triageTicket());
```

<!-- @end -->

For a simulated approval decision, run `examples/app-approval.ts` with the
same Bun flags and compare the outbox with and without `--approve`.
Run `examples/app-sqlite.ts` to verify replay after closing and reopening
SQLite. See [application configuration](/docs/agent/overview#compose-an-application)
for shared tools, model overrides and middleware.

## Evaluate it

`@promin/evals` runs a dataset of cases against a target and scores every output. This example evaluates an agent whose model is a deterministic stand-in, so it runs offline with no API key. `toolTrajectory` checks that the agent reached the answer by calling the tool.

<!-- @embed examples/agent-eval.ts -->

```ts
import { contentText, LocalAgent, tool, type LLMProvider } from "@promin/agent";
import {
  agentTarget,
  exactMatch,
  inlineDataset,
  runEval,
  toolTrajectory,
  type EvalRunSummary,
} from "@promin/evals";
import { createWorkflowRunner, InMemoryWorkflowStorage } from "@promin/workflow";
import { z } from "zod";

const add = tool({
  name: "add",
  description: "Add two numbers.",
  parameters: z.object({ a: z.number(), b: z.number() }),
  execute: async ({ a, b }) => String(a + b),
});

// A deterministic stand-in for a model, so the example runs offline: it calls
// `add` with the numbers in the question, then answers with the tool result.
// Swap in `openai(...)` or `anthropic(...)` to evaluate a real model.
const scriptedModel: LLMProvider = {
  async chat({ messages }) {
    const last = messages.at(-1);
    if (last?.role === "tool") return { content: last.content, finishReason: "stop" };
    const user = messages.findLast((m) => m.role === "user");
    const question = user ? contentText(user.content) : "";
    const [a = 0, b = 0] = (question.match(/-?\d+/g) ?? []).map(Number);
    return {
      content: null,
      finishReason: "tool_calls",
      toolCalls: [{ id: "call-1", name: "add", input: { a, b } }],
    };
  },
};

export async function evaluateCalculator(): Promise<EvalRunSummary> {
  // Every agent turn is a durable workflow run; this runner keeps them in memory.
  const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
  return runEval({
    dataset: inlineDataset({
      id: "sums",
      cases: [
        { id: "small", input: "What is 2 + 2?", expected: "4" },
        { id: "negative", input: "What is -7 + 10?", expected: "3" },
      ],
    }),
    target: agentTarget({
      id: "calculator",
      // A fresh agent per case, so no state leaks between cases.
      agent: () =>
        new LocalAgent({
          agent: { name: "calculator", llm: scriptedModel, tools: { add } },
          runner,
          namespaceId: "evals",
        }),
    }),
    // The answer must match, and the agent must have called `add` to get it.
    scorers: [exactMatch, toolTrajectory({ expected: ["add"] })],
  });
}

if (import.meta.main) {
  const summary = await evaluateCalculator();
  console.log(`pass rate: ${summary.passRate}`); // pass rate: 1
}
```

<!-- @end -->

From there, the [eval guide](/docs/agent/evals) covers:

- `llmJudge` for open-ended answers, and `retrievalRecall` and `budget` for retrieval and cost.
- `samplesPerCase` and `passThreshold` for nondeterministic models.
- `persist` to keep run history in SQLite or Postgres, and `compareRuns` to diff two runs.
- Versioned eval suites, and `liveScored` to score a sample of production traffic.
- Promotion gates: an `EvalGate` keeps a new agent version from becoming active until its suite scores at least `minScore`. Zorya enforces gates on every route that activates an agent version.
- `assertEvalSummary` for CI thresholds.

## Run it on Zorya

Zorya is one self-hosted Bun server. It hosts agent recipes, threads, streaming turns, approvals, memory, workflow runs, schedules, remote workers and evals, and it serves a dashboard and an HTTP API. From a checkout:

```bash
bun install
bun run build:ui                        # dashboard assets
ZORYA_INSECURE=1 bun run demo:server    # http://localhost:4100, no keys (local only)
bun run demo:worker                     # optional: a remote workflow worker
```

The demo server stores runs, schedules and registries in SQLite. It registers demo agents (`weather-bot` answers from a scripted model, so it works without an API key), workflows, schedules and eval suites. Open the dashboard to chat with an agent, follow a turn's trace, approve a pending tool call, edit and promote an agent version, or run an eval suite against it. Set `ANTHROPIC_API_KEY` or `OLLAMA_URL` to give the other demo agents a real model.

Send a message to a thread over HTTP:

```bash
curl -s localhost:4100/api/agents/weather-bot/threads/first-thread \
  -H 'content-type: application/json' \
  -d '{"task": "What is the weather in Kyiv?", "namespaceId": "default", "resourceId": "demo-user"}'
```

The answer comes back as JSON with `text`, `finishReason` and `usage`. `namespaceId` is the tenant and `resourceId` the user the thread belongs to.

A send retried with the same `turnKey` (or `Idempotency-Key` header) is the same turn: Zorya answers from the first attempt, or continues it, instead of running the model again.

To host your own agents and workflows, build a `ZoryaServer` from the services and stores you choose; the [Zorya guide](/docs/agent/zorya#quick-start) starts with a minimal SQLite host. It also covers [auth planes and keys](/docs/agent/zorya#auth-planes-and-keys), [threads, approvals and webhooks](/docs/agent/zorya#agent-threads-approvals-and-webhooks), [MCP servers](/docs/agent/zorya#agent-mcp-servers), [evals](/docs/agent/zorya#evals) and [remote workers](/docs/agent/zorya#writing-and-running-a-worker). `@promin/zorya-client` is the typed client for the same API.

## Write a durable workflow

Agents run on `@promin/workflow`, and you can use it directly for any process that has to survive crashes. Each step is persisted. On restart, completed steps are skipped.

```typescript
import { createWorkflowRunner, InMemoryWorkflowStorage, workflow } from "@promin/workflow";

declare function validate(order: { id: string }): Promise<{ id: string; total: number }>;
declare function charge(order: { id: string; total: number }): Promise<{ chargeId: string }>;
declare function refund(chargeId: string): Promise<void>;
declare function ship(chargeId: string): Promise<{ trackingId: string }>;

const orderFlow = workflow<{ id: string }>({ name: "process-order" })
  .step("validate", ({ input }) => validate(input))
  .step("charge", ({ prev }) => charge(prev), {
    compensate: ({ result }) => refund(result.chargeId),
  })
  .step("ship", ({ prev }) => ship(prev.chargeId))
  .build();

// A Workflow is plain data; a runner executes it against a storage.
const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
const result = await runner.run({ workflow: orderFlow, workflowId: "order-1", input: { id: "1" } });
```

If "ship" fails for good, the run compensates the completed "charge" step (refund) and then fails: a saga with no extra code. Running the same `workflowId` again after a crash resumes from the last checkpointed step, and running a completed one returns its stored result.

Workflows also wait durably: `.waitForSignal()` and `.approval()` suspend a run until an external event arrives, and `.sleep()` until a time ([sleep and signals](/docs/workflow/workflows#sleep-and-signals)). The same definition runs in process or on [distributed workers](/docs/workflow/distributed-workers), and the [scheduler](/docs/workflow/scheduler) starts runs on cron, RRULE or interval schedules with at-least-once ticks.

This runnable example uses in-memory storage and needs no external services. CI runs it and checks this embedded copy against its source.

<!-- @embed examples/docs-workflow.ts -->

```ts
import { createWorkflowRunner, InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import { succeed } from "@spilne/perfect-core";

export async function double(input: number): Promise<number> {
  const flow = workflow<number>({ name: "double" })
    .step("multiply", ({ input }) => succeed(input * 2))
    .build();
  const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
  return runner.run({ workflow: flow, workflowId: "double-1", input });
}

if (import.meta.main) console.log(await double(21)); // 42
```

<!-- @end -->

## Make it survive restarts

Every example above keeps state in memory. To keep turns, threads and runs across restarts, swap the in-memory stores for durable ones:

- **Workflow storage.** `InMemoryWorkflowStorage` becomes SQLite, Postgres or Redis storage. See [Storage](/docs/workflow/storage).
- **Agent memory.** `InMemoryMemoryStore` becomes `SqliteMemoryStore` (`@promin/sqlite`) or `PostgresMemoryStore` (`@promin/postgres`).
- **Pending approvals.** Pass a `SqlitePendingApprovalStore` or `PostgresPendingApprovalStore` as `approvals`.
- **Eval history.** `SqliteEvalRunStore` or `PostgresEvalRunStore` as `persist.store`.

Running several replicas? Use Postgres, and read [Zorya clustering](/docs/agent/zorya#clustering) for the shared leases and stores it requires.

## Next steps

- [Concepts](/docs/getting-started/concepts): promin's terms mapped to common agent-framework vocabulary
- [Agent API](/docs/agent/overview): turns, tools, memory, retrieval, MCP, approvals, budgets, traces
- [Agent graphs](/docs/agent/dags): fan-out, routing, loops and typed outputs across agents
- [Agent evaluations](/docs/agent/evals): datasets, scorers, suites, live scoring and promotion gates
- [Zorya platform](/docs/agent/zorya): the self-hosted server, its API, auth and deployment
- [Durable execution](/docs/workflow/workflows): the workflow builder, run lifecycle, retries, compensation, journaled steps
- [DataFrame](/docs/data/dataframe): lazy analytics with an expression builder
- [perfect](https://github.com/spilne/perfect): the effect runtime promin is built on (`@spilne/perfect-core`)
- [llms.txt](https://spilne.github.io/promin/llms.txt): these docs as Markdown for coding agents
