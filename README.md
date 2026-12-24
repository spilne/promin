# Promin

A self-hosted TypeScript stack for durable AI agents and workflows. Agents, workflows, evals, workers and the Zorya control plane run on your own infrastructure (Postgres, SQLite or Redis), and all of it is MIT licensed. Built on [perfect](https://github.com/spilne/perfect) and Bun.

Each agent turn in promin is a durable workflow run. Model calls, tool calls and approval decisions are journaled, so a turn that crashes, gets redeployed or waits days for a human continues where it stopped. Model and tool calls that already finished replay from the journal; they do not run (or bill) a second time.

## Why Promin?

- **Journaled agent turns.** On recovery, finished model and tool calls replay from the journal. A tool call interrupted mid-flight runs again only when the tool is marked `idempotent` (it receives a stable `toolCallId` to use as an idempotency key). Otherwise the model is told the outcome is unknown.
- **Human-in-the-loop approvals.** A `requireApproval` tool suspends the turn durably until someone approves or rejects it. The decision is recorded once, along with who made it, and the turn continues on any process.
- **Fenced leases.** Per-thread turn gates, worker step claims and scheduler leaders all hold leases fenced by epochs or claim tokens, so a stalled process cannot overwrite the work of the one that replaced it.
- **At-least-once scheduling.** Cron, RRULE and interval schedules start workflows and agent tasks. A tick that was missed is delivered again under its deterministic run id.
- **Built-in workers.** The same workflow definition runs in process or on distributed workers that claim steps from a Postgres, Redis or SQLite step queue. Zorya adds remote workflow workers and remote agent nodes.
- **Evals with promotion gates.** Datasets, scorers (exact, regex, JSON, tool trajectory, retrieval recall, budget, LLM judge), stored run history, live scoring of production traffic, and gates that keep an agent version from becoming active until its eval suite passes.
- **Zorya control plane.** One self-hosted Bun server for agent recipes, threads, approvals, workflows, schedules, workers and evals, with a dashboard and an HTTP API.
- **Tools, memory, MCP and retrieval.** Zod-typed tools, MCP servers, layered memory (facts, working memory, episodes), retrievers, sub-agents and agent graphs, with adapters for Anthropic, OpenAI, Gemini, Ollama and llama.cpp.

## Quick start: an agent

A `LocalAgent` with one typed tool and a conversation thread. Each `send` is one durable turn, and the thread's history is stored in the memory store. Run it with `OPENAI_API_KEY=... bun run demo:agent`.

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

To start an application, scaffold one and run it with the dashboard: `bun create promin my-app && cd my-app && bun install && bun run dev` (no API key needed; see [`@promin/cli`](./packages/cli/)).

The workflow storage and memory store above are in memory. Use the SQLite or Postgres stores to keep turns and threads across restarts.

Next:

- **Evaluate it.** [`examples/agent-eval.ts`](./examples/agent-eval.ts) scores an agent on a dataset with `exactMatch` and `toolTrajectory`, offline and with no API key.
- **Run the control plane.** `bun run build:ui && ZORYA_INSECURE=1 bun run demo:server`, then open `http://localhost:4100` to browse agents, threads, traces, approvals, workflows and evals.
- **Follow the guide.** [Getting started](https://spilne.github.io/promin/docs/getting-started/) walks through agent, evals, Zorya and workflows, and [Concepts](https://spilne.github.io/promin/docs/getting-started/concepts) maps promin's terms to common agent-framework vocabulary.

## Run an application offline

Try `bun --conditions=@promin/source examples/app-support.ts` in this checkout.
The [support starter](./examples/app-support.ts) shares one runner between a
workflow and an agent. The [approval starter](./examples/app-approval.ts)
simulates a reviewer, and the [SQLite starter](./examples/app-sqlite.ts)
reopens a database to replay an order. See [application configuration](./packages/agent/README.md#compose-an-application)
for shared models, tools, storage and middleware.

## Reusing a builder

| Start with | How to reuse it |
| --- | --- |
| `promin()`, `agent(name)`, `tool(name)`, `workflow(name)`, `flow(name)`, `memoryProfile(options)` | Save a preset and chain from it. Each branch keeps its own settings. |
| `zorya()` or `ZoryaServer.builder()` | Call `.fork()` before changing a preset. Forks share attached services. |
| `ZoryaWorker.builder()`, `McpEndpoint.builder()`, `RecoveryStrategy.builder()`, `stateMachine(options)`, `machine(options)` | Setters change the builder in place. Create a fresh builder for each variant. |

Use `.input(schema)` on tools, flows and workflows to infer input types.
For a tool with no arguments, skip that step. A tool ends at `.execute(fn)`.
Call `.configure({ requireApproval: true })` before `.execute(fn)` to request
approval. See the [tool builder](./packages/agent/README.md#tool-builder)
for timeouts and safe retries. Agents and durable workflows end at `.build()`.

## Durable workflows

Agents run on `@promin/workflow`, and you can use it on its own: typed DAG steps, journaled steps, durable sleep and signals, child workflows, sagas, state machines, distributed workers and schedules.

```typescript
import { createWorkflowRunner, InMemoryWorkflowStorage, workflow } from "@promin/workflow";

declare function submitCheck(input: { userId: string }): Promise<{ checkId: string }>;

const kyc = workflow<{ userId: string }>("kyc")
  .step("submit-check", ({ input }) => submitCheck(input))
  .waitForSignal<{ passed: boolean }>("result", {
    signalName: "check-done",
    timeoutMs: 30 * 60_000,
  })
  .step("decide", async ({ prev }) => (prev.passed ? "approved" : "rejected"))
  .build();

const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
const handle = await runner.start({ workflow: kyc, workflowId: "kyc-123", input: { userId: "u1" } });
// Later, from a webhook. The run waits durably until then.
await handle.signal({ signalName: "check-done", payload: { passed: true } });
console.log(await handle.result()); // "approved"
```

## Data

`@promin/data` is a lazy DataFrame with an expression builder, profiling, diff and data-quality checks. `@promin/duckdb` runs the same plans on DuckDB. A query can run inside a durable step.

```typescript
import { col, DataFrame } from "@promin/data";

declare const sales: { region: string; revenue: number }[];
const topRegions = await DataFrame.fromArray(sales)
  .filter(col("revenue").gt(1000))
  .groupBy("region")
  .agg({ revenue: "sum" })
  .sort("revenue", "desc")
  .limit(10)
  .collect();
```

## Packages

| Package                                                    | Description                                                                                       |
| ---------------------------------------------------------- | ------------------------------------------------------------------------------------------------- |
| **[@promin/agent](./packages/agent/)**                     | Durable agent turns, tools, memory, approvals, MCP, retrieval, sub-agents and tracing             |
| **[@promin/evals](./packages/evals/)**                     | Agent datasets, scorers, run history, eval suites, live scoring and promotion gates               |
| **[@promin/zorya](./packages/zorya/)**                     | Self-hosted agent and workflow server with dashboard                                              |
| **[@promin/zorya-host](./packages/zorya-host/)**           | Production host image, migrations, Helm chart and isolated sandbox runner                         |
| **[@promin/zorya-client](./packages/zorya-client/)**       | Typed client for the Zorya API, agent chat, remote workflow workers                               |
| **[@promin/agent-slack](./packages/agent-slack/)** | An agent in Slack: Socket Mode, live progress, approvals and files |
| **[@promin/ai-sdk](./packages/ai-sdk/)** | Any AI SDK model provider as an agent LLM or embedding provider |
| **[@promin/cli](./packages/cli/)** | `promin dev` and `promin start`: host a project's agents, workflows and evals with the dashboard |
| **[create-promin](./packages/create-promin/)** | Project scaffolder: `bun create promin my-app` |
| **[@promin/workflow](./packages/workflow/)**               | Durable workflows, distributed workers, state machines, scheduler, SQL models                     |
| **[@promin/postgres](./packages/postgres/)**               | Postgres workflow storage, step queue (SKIP LOCKED), durable scheduler, leader leases, registries |
| **[@promin/sqlite](./packages/sqlite/)**                   | SQLite workflow storage, step queue, scheduler, leader leases                                     |
| **[@promin/redis](./packages/redis/)**                     | Redis workflow storage, step queue, scheduler, state machines (Cluster-safe)                      |
| **[@promin/workflow-remote](./packages/workflow-remote/)** | Workflow storage and worker RPC over HTTP                                                         |
| **[@promin/container](./packages/container/)**             | Container step executor (Docker, K8s, local process)                                              |
| **[@promin/data](./packages/data/)**                       | DataFrame, data quality, profiling, diff, contracts                                               |
| **[@promin/data-agent-tools](./packages/data-agent-tools/)** | Agent tools over DataFrames and DuckDB: datasets by reference, read-only SQL |
| **[@promin/duckdb](./packages/duckdb/)**                   | DuckDB executor for DataFrame: SQL compilation, file sources                                      |

The effect runtime, streams and concurrency primitives come from [perfect](https://github.com/spilne/perfect) (`@spilne/perfect-core`). Its HTTP client, Kafka transport and stateful stream topology are `@spilne/perfect-http`, `@spilne/perfect-kafka` and `@spilne/perfect-topology`.

## Development

```bash
bun install          # install dependencies
bun run test         # every package's tests
bun run bench        # cross-language DataFrame benchmarks
bun run bench:all    # all benchmark suites
```

### Commands

| Command                                       | Description                                                                      |
| --------------------------------------------- | -------------------------------------------------------------------------------- |
| `bun run test`                                | Every package's tests, one nx task per package in parallel (Docker for PG/Redis) |
| `bun nx run @promin/<pkg>:test`               | One package's tests                                                              |
| `bun run test:src <path>`                     | `bun test` on files or folders, resolving workspace packages to their sources    |
| `bun run demo:agent`                          | The agent quickstart (needs `OPENAI_API_KEY`)                                    |
| `bun run demo`                                | Zorya demo server and a remote worker                                            |
| `bun run evals:ci`                            | The demo agents' eval suites against checked-in thresholds                       |
| `bun run build:ui`                            | Build the zorya dashboard into `packages/zorya/dist/public`                      |
| `docker build -f packages/zorya/Dockerfile .` | Zorya demo server image (dashboard included)                                     |
| `bun run docs`                                | Build the documentation site, `llms.txt` and `llms-full.txt`                     |
| `bun run bench`                               | Cross-language DataFrame benchmarks                                              |
| `bun run bench:all`                           | All benchmarks (dataframe, workflow, cross-language)                             |
| `bun nx run-many -t typecheck`                | Typecheck all packages                                                           |
| `bun nx run-many -t lint`                     | Lint all packages                                                                |

Workspace packages resolve to their `src/` through the `@promin/source` export
condition, so tests and the UI build need no prior `build`.

## Architecture

```
@spilne/perfect-core (external)
  Eff<A,S>, Stream<A,S>  — effect runtime, streams, retry, concurrency primitives

@promin/workflow
  workflow()             — durable workflows: DAG steps, journaled steps, signals, sleep, sagas
  /distributed           — distributed runner + workers over a step queue
  /scheduler             — cron / RRULE / interval schedules, fenced leader leases

@promin/agent
  LocalAgent, agentAction — durable agent turns on the workflow runner
  tool(), MCP, memory     — typed tools, MCP servers, layered memory, retrieval

@promin/evals
  runEval, EvalGate       — datasets, scorers, run history, promotion gates

@promin/zorya, @promin/zorya-client
  ZoryaServer            — agent gateway, workflow runs, schedules, workers, evals, dashboard

@promin/postgres, @promin/redis, @promin/sqlite, @promin/workflow-remote
  Workflow storage, step queue, scheduler and agent store backends (and HTTP transport)

@promin/data, @promin/duckdb
  DataFrame<T>           — lazy analytics with pluggable executors (Array, DuckDB)
```

## Documentation

- **[Docs](https://spilne.github.io/promin/)**: full documentation (build with `bun run docs`)
- **[llms.txt](https://spilne.github.io/promin/llms.txt)** and **[llms-full.txt](https://spilne.github.io/promin/llms-full.txt)**: the docs for coding agents; every page also has a `.md` copy next to its HTML
- **[Concepts](./documentation/docs/getting-started/concepts.md)**: promin's terms mapped to agent-framework vocabulary
- **[Glossary](./documentation/docs/reference/glossary.md)**: promin's workflow and data terms mapped to familiar orchestration and analytics tools
- **[Examples](./examples/)**: real-world scenarios, ordered simple to advanced
- **[Releasing](./RELEASING.md)**: prepare shared versions, validate package artifacts, publish and deploy docs
- **[perfect](https://github.com/spilne/perfect)**: the effect runtime promin is built on, with its own guide and examples

## License

[MIT](./LICENSE)
