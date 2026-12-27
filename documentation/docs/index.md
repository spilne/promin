---
title: Promin
description: Self-hosted TypeScript stack for durable AI agents and workflows, with evals, workers, scheduling, the Zorya control plane and DataFrame analytics.
---

Promin is a self-hosted TypeScript stack for durable AI agents and workflows. Every agent turn runs as a durable workflow: model calls, tool calls and approvals are journaled, so a recovered turn replays finished calls instead of running them again. Around that sit fenced leases, at-least-once scheduling, distributed workers, evals with promotion gates and the Zorya control plane. All of it is MIT licensed. Built on [perfect](https://github.com/spilne/perfect) (`@spilne/perfect-core`).

New here? Start with [Getting started](/docs/getting-started/), then [Concepts](/docs/getting-started/concepts). Coding agents can read these docs as Markdown: [llms.txt](https://spilne.github.io/promin/llms.txt), [llms-full.txt](https://spilne.github.io/promin/llms-full.txt), or any page's URL with `.md` appended.

## Packages

| Package                                                                | What it does                                                                         |
| ---------------------------------------------------------------------- | ------------------------------------------------------------------------------------ |
| [`@promin/agent`](/docs/agent/overview)                                | Durable agent turns, tools, memory, approvals, MCP, retrieval, sub-agents, tracing   |
| [`@promin/evals`](/docs/agent/evals)                                   | Agent datasets, scorers, run history, eval suites, live scoring and promotion gates  |
| [`@promin/zorya`](/docs/agent/zorya)                                   | Self-hosted agent and workflow server with dashboard                                 |
| [`@promin/zorya-host`](/docs/operations/execution-isolation)           | Production host image, migrations, Helm chart and isolated sandbox runner            |
| [`@promin/zorya-client`](/docs/agent/zorya)                            | Typed client for the Zorya API, agent chat, remote workflow workers                  |
| [`@promin/cli`](/docs/getting-started/#start-a-project-with-the-cli)   | `promin dev` / `promin start`: host a project's agents, workflows and evals on Zorya |
| [`create-promin`](/docs/getting-started/#start-a-project-with-the-cli) | Project scaffolder: `bun create promin my-app`                                       |
| [`@promin/workflow`](/docs/workflow/workflows)                         | Durable workflows, state machines, distributed workers, scheduler                    |
| [`@promin/postgres`](/docs/integrations/postgres)                      | Postgres stores: workflow storage, step queue, scheduler, leases, registries         |
| [`@promin/sqlite`](/docs/integrations/sqlite)                          | SQLite workflow storage, step queue, scheduler, registries                           |
| [`@promin/redis`](/docs/integrations/redis)                            | Redis workflow storage, step queue, scheduler, state machines (Cluster-safe)         |
| [`@promin/agent-slack`](https://github.com/spilne/promin/blob/main/packages/agent-slack/README.md) | An agent in Slack: Socket Mode, live progress, approvals and files                   |
| [`@promin/ai-sdk`](/docs/integrations/ai-sdk)                          | Any AI SDK model provider as an agent LLM or embedding provider                      |
| [`@promin/workflow-remote`](/docs/integrations/workflow-remote)        | Workflow storage and worker RPC over HTTP                                            |
| [`@promin/container`](/docs/workflow/workflows)                        | Container step executor (Docker, Kubernetes, local process)                          |
| [`@promin/data`](/docs/data/dataframe)                                 | DataFrame, data quality, profiling, diff                                             |
| [`@promin/data-agent-tools`](/docs/data/agent-tools)                   | Agent tools over DataFrames and DuckDB — datasets by reference, read-only SQL        |
| [`@promin/duckdb`](/docs/data/dataframe)                               | DuckDB executor for DataFrame: SQL, Arrow IPC                                        |

The effect runtime, streams, retry/timeout, and concurrency primitives (semaphore, queue, circuit breaker, rate limiter, cache) come from [perfect](https://github.com/spilne/perfect) — `@spilne/perfect-core`. HTTP client, Kafka transport, and stateful stream topology live there too: `@spilne/perfect-http`, `@spilne/perfect-kafka`, `@spilne/perfect-topology`.

## Highlights

### [Durable agents](/docs/agent/overview) — Turns that survive crashes and wait for people

A `LocalAgent` turn is a workflow run. Model calls and tool calls are journaled activities, so recovery replays finished calls instead of repeating them. A tool that is not idempotent never runs twice. Tools with `requireApproval` suspend the turn until someone decides, on any process. Threads keep history and layered memory, and the same agents can use MCP servers, retrievers, sub-agents and [agent graphs](/docs/agent/dags). Start with [Build your first agent](/docs/agent/quickstart).

### [Evals](/docs/agent/evals) — Measure agents, and gate what ships

Run datasets against agents with deterministic scorers, tool-trajectory checks, retrieval recall, budgets and LLM judges. Keep run history, version eval suites, score live traffic, and block an agent version from becoming active until its suite passes.

### [Zorya](/docs/agent/zorya) — Self-hosted control plane

One Bun server for agent recipes, threads, approvals, workflow runs, schedules, remote workers and evals, with a dashboard, an HTTP API, auth planes and clustering on Postgres.

### [Durable Workflows](/docs/workflow/workflows) — Crash-recoverable execution

Typed DAG steps on perfect `Eff`, checkpoint and resume, journaled steps, durable sleep and signals, child workflows, compensation (sagas) and typed errors. Storage is pluggable: in-memory, [Postgres](/docs/integrations/postgres), [Redis](/docs/integrations/redis), [SQLite](/docs/integrations/sqlite) or [over HTTP](/docs/integrations/workflow-remote).

```typescript
import { createWorkflowRunner, InMemoryWorkflowStorage, workflow } from "@promin/workflow";

declare function charge(orderId: string): Promise<{ chargeId: string }>;
declare function refund(chargeId: string): Promise<void>;
declare function ship(chargeId: string): Promise<{ trackingId: string }>;

const orderFlow = workflow<{ orderId: string }>({ name: "process-order" })
  .step("charge", ({ input }) => charge(input.orderId), {
    compensate: ({ result }) => refund(result.chargeId),
  })
  .step("ship", ({ prev }) => ship(prev.chargeId))
  .build();

const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
await runner.run({ workflow: orderFlow, workflowId: "order-1", input: { orderId: "1" } });
```

### [Distributed Workers](/docs/workflow/distributed-workers) — Multi-machine step execution

A distributed runner hands steps to a step queue; workers claim the steps they host (by step name, capabilities and version) and commit the outcome. Same workflow definition in-process and distributed; at-least-once step execution with claim-token fencing.

```typescript
import { InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import { createDistributedWorkflowRunner, InMemoryStepQueue } from "@promin/workflow/distributed";
import { succeed } from "@spilne/perfect-core";

const processVideo = workflow<{ videoId: string }>({ name: "process-video" })
  .step("transcribe", ({ input }) => succeed(input.videoId), { needs: ["gpu"] })
  .build();

const runner = createDistributedWorkflowRunner({
  storage: new InMemoryWorkflowStorage(),
  stepQueue: new InMemoryStepQueue(),
});
await runner.submit({ workflow: processVideo, workflowId: "v1", input: { videoId: "abc" } });
```

### [DataFrame](/docs/data/dataframe) — Lazy analytics

Composable DataFrame with expression builder, window functions, joins, and pluggable executors (Array or DuckDB).

```typescript
import { col, DataFrame, lit } from "@promin/data";

declare const sales: { region: string; amount: number }[];

const result = await DataFrame.fromArray(sales)
  .filter(col("amount").gt(lit(100)))
  .groupBy("region")
  .agg({ amount: "sum" })
  .sort("amount", "desc")
  .collect();
```

### Additional Modules

| Module                                           | Description                                                                       |
| ------------------------------------------------ | --------------------------------------------------------------------------------- |
| [Data Quality](/docs/data/quality)               | Profiling, expectations, diff, contracts                                          |
| [SQL Models](/docs/workflow/sql-models)          | dbt-style SQL model DAG with materialization                                      |
| [Scheduler](/docs/workflow/scheduler)            | Cron / RRULE / interval schedules, at-least-once ticks, fenced leader leases      |
| [Storage](/docs/workflow/storage)                | The storage contract, capabilities per backend, fencing                           |
| [Versioning](/docs/workflow/versioning)          | Strict / drain / `ctx.patched()` / rolling worker deploys                         |
| [Durability contract](/docs/workflow/durability) | Crash semantics with evidence: chaos run, benchmarks per backend, database sizing |
