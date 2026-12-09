---
title: Glossary
description: "Promin's agent, workflow, infrastructure and DataFrame terms, with the generic names other tools use for them."
---

Each table maps a promin term to the names it commonly goes by. For a guided tour of the agent vocabulary, with links into the package docs, read [Concepts](/docs/getting-started/concepts).

## Agents

| Promin                       | Also known as                            | Description                                                                         |
| ---------------------------- | ---------------------------------------- | ----------------------------------------------------------------------------------- |
| **LocalAgent**               | Agent                                    | Model, system prompt and tools, bound to a workflow runner and a memory store       |
| **Recipe**                   | Agent definition, agent config           | A stored, versioned agent definition in an `AgentRegistry`                          |
| **Turn**                     | Agent run, agent loop, step loop         | Think, approve, call tools, repeat until the model answers; one durable workflow run |
| **agentAction**              | Agent executor, runtime                  | The durable turn engine every `LocalAgent` turn runs on                             |
| **AgentThread**              | Session, conversation, chat              | A sequence of turns over a stored message history                                   |
| **AgentTool / tool()**       | Tool, function, action                   | A Zod-validated function the model can call                                         |
| **requireApproval**          | Human-in-the-loop, interrupt, tool gate  | Suspends the turn until someone approves or rejects the tool call                   |
| **subAgentTool**             | Delegation, handoff, sub-agent           | Calls another agent as a tool; runs as a journaled child workflow                   |
| **Agent graph**              | Multi-agent graph, crew, supervisor flow | A stored DAG recipe of agent, sub-graph, decide and transform nodes                 |
| **MemoryStore**              | Memory, long-term memory                 | Facts, working memory, episodes and messages per namespace, resource and thread     |
| **Retriever**                | RAG, knowledge base, vector search       | Returns scored, source-bearing chunks for a query                                   |
| **TurnTrace**                | Trace, spans                             | Timed think, tool, approval and compaction spans of one turn                        |
| **MCP tools**                | MCP client                               | Tools from Model Context Protocol servers, as ordinary `AgentTool`s                 |
| **EvalDataset / Scorer**     | Test set, grader, metric                 | Cases to run and functions that score each output from 0 to 1                       |
| **llmJudge**                 | LLM as a judge                           | A scorer that asks a model for a value and a reason                                 |
| **EvalGate**                 | Promotion gate, deployment check         | A minimum score an agent version needs before it may become active                  |
| **liveScored**               | Online evaluation                        | Scores a sample of production runs off the request path                             |
| **Zorya**                    | Agent platform, control plane            | The self-hosted server and dashboard for agents, workflows, schedules and evals     |

## Workflow & Orchestration

| Promin                           | Also known as                       | Description                                          |
| -------------------------------- | ----------------------------------- | ---------------------------------------------------- |
| **Workflow**                     | DAG, pipeline, flow                 | A sequence of steps with dependencies                |
| **Step**                         | Activity, task, operator, node      | A unit of work: a function that does something       |
| **workflow() builder**           | Workflow definition                 | Declarative API to define the workflow               |
| **Workflow** (from `build()`)    | Workflow type, workflow object      | The built, portable workflow definition              |
| **StepRegistry**                 | Activity or task registry           | Maps step names to handler functions                 |
| **WorkflowStorage**              | Event history, result backend       | Persists workflow state and step results             |
| **StepQueue**                    | Task queue, broker                  | Dispatches steps to workers                          |
| **Worker**                       | Worker, executor                    | Process that claims step tasks and runs handlers     |
| **DistributedWorkflowRunner**    | Orchestrator, coordinator           | Drives runs and dispatches steps to the queue        |
| **sleep**                        | Durable timer                       | Durable pause that survives a process restart        |
| **Signal**                       | Signal, external event              | External message delivered to a running workflow     |
| **waitForSignal / approval**     | Wait condition, sensor, interrupt   | Suspend the workflow until an external event         |
| **handle.signal / deliverSignal** | Send signal, resume                | Send a signal to a waiting workflow                  |
| **branch / match**               | Conditional, router                 | Conditional execution path                           |
| **mapOver**                      | Fan-out, dynamic task mapping, map  | Run the same step over a list, resuming per element  |
| **retry**                        | Retry policy                        | Retry failed steps with backoff                      |
| **compensate**                   | Saga, compensation                  | Undo completed steps when a later one fails for good |
| **journaled / ctx.activity**     | Durable function, replayed code     | Generator step whose side effects are journaled      |
| **runner.run / start**           | Start, execute, trigger             | Run a workflow (`runSafe` returns `{ data, error }`) |
| **getStatus / handle**           | Query, describe                     | Query workflow state                                 |

### How it is deployed

```
Promin:    A library. Storage + step queue on Postgres, Redis or SQLite;
           coordinators and workers are your own processes.
           No broker, no separate orchestration server to operate.
           Zorya is optional: one Bun server that hosts agents, runs,
           schedules and workers when you want a control plane.
```

---

## Stream Processing

Streams (`Stream`, `Chunk`, `Sink`, `Pipes`) come from [perfect](https://github.com/spilne/perfect) (`@spilne/perfect-core`); stateful stream topology lives in `@spilne/perfect-topology`. `DataFrame.stream()` returns a perfect `Stream`.

---

## DataFrame & Analytics

| Promin                    | Also known as                       | SQL equivalent        | Description                                |
| ------------------------- | ----------------------------------- | --------------------- | ------------------------------------------ |
| **DataFrame**             | DataFrame, lazy frame               | table / query         | Tabular data with operations               |
| **ArrayExecutor**         | In-memory engine                    | —                     | Runs plans over JavaScript arrays          |
| **DuckDBExecutor**        | SQL engine                          | —                     | Compiles plans to SQL and runs them on DuckDB |
| **AutoExecutor**          | Query router                        | —                     | Picks the engine per query by data size    |
| **LogicalPlan**           | Lazy plan, query plan               | logical plan          | Operations recorded before execution       |
| **collect()**             | Materialize, execute                | —                     | Run the plan and return rows               |
| **groupBy.agg**           | Group and aggregate                 | GROUP BY              | Group and aggregate                        |
| **filter**                | Where, row mask                     | WHERE                 | Row filtering                              |
| **withColumn**            | Derived column, mutate              | SELECT \*, expr AS col | Add computed column                       |
| **join**                  | Merge                               | JOIN                  | Combine two DataFrames                     |
| **sort**                  | Order by                            | ORDER BY              | Sort rows                                  |
| **select/drop**           | Projection                          | SELECT / EXCLUDE      | Column selection                           |
| **pivot/unpivot**         | Pivot, melt                         | PIVOT / UNPIVOT       | Reshape                                    |
| **window functions**      | Over, window                        | OVER()                | row_number, rank, lag, lead                |
| **col()**                 | Column expression                   | "column"              | Column reference expression                |
| **when().otherwise()**    | Conditional expression              | CASE WHEN             | Conditional expression                     |
| **Expr AST**              | Expression tree                     | SQL AST               | Inspectable expression for optimization    |
| **predicate pushdown**    | Filter pushdown                     | optimizer             | Push filter into the data source           |
| **CsvFile/ParquetFile**   | File readers                        | read_csv / read_parquet | File source adapters                     |
| **Frameable**             | Data source adapter                 | —                     | Typeclass for any data source              |
| **hint + registerLoader** | Native loader                       | —                     | Executor-native file loading               |

### How it executes

```
Promin:   TypeScript, lazy logical plan, pluggable executors (Array/DuckDB/Auto).
          Array for small data (<10K rows), DuckDB for analytics (10K+).
```

---

## Infrastructure

| Promin            | Also known as                      | What it does                                                          |
| ----------------- | ---------------------------------- | --------------------------------------------------------------------- |
| **Postgres**      | Queue, state store, coordination   | Workflow state, step queue, schedules, leases, agent and eval stores  |
| **SKIP LOCKED**   | Task dispatch                      | One claimer per task, fenced by a claim token (execution is at-least-once) |
| **Leader leases** | Leader election, HA scheduler      | One leader at a time, fenced by epoch                                 |
| **Turn gate**     | Per-conversation lock              | One turn per thread at a time, with renewed, fenced leases            |
| **Bun process**   | Worker runtime                     | Runs coordinators, workers and Zorya                                  |
| **`bun:test`**    | Test framework                     | Testing                                                               |
| **perfect**       | Effect runtime                     | Typed errors, fibers, retry, concurrency                              |
