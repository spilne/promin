---
title: Agent Data Tools
description: "Agent tools over DataFrames and DuckDB: datasets by reference, bounded previews, read-only SQL."
---

<!-- @embed packages/data-agent-tools/README.md -->

# @promin/data-agent-tools

Agent tools for data analysis over `@promin/data` DataFrames and DuckDB. An agent answers analytical questions over large datasets by reference: every result is a dataset handle, its schema, an exact row count and a small preview, so rows never fill the model's context.

## Install

```bash
bun add @promin/data-agent-tools @promin/agent @promin/data
bun add @promin/duckdb   # optional peer: the default "duckdb" engine and sql_query
```

## Quick example

```typescript
import { LocalAgent, anthropic } from "@promin/agent";
import { DataFrame } from "@promin/data";
import { createDataTools, createDataWorkspace } from "@promin/data-agent-tools";

const workspace = createDataWorkspace({
  dataRoot: "/srv/data", // file and DuckDB sources must live under it
  outputRoot: "/srv/exports", // export_dataset writes here, after approval
  datasets: [
    { kind: "file", name: "events", path: "events/2024.parquet", description: "Product events" },
    { kind: "duckdb", name: "orders", database: "warehouse.duckdb", table: "orders" },
    { kind: "frame", name: "targets", frame: DataFrame.fromArray(targets) },
  ],
});

const agent = new LocalAgent({
  agent: {
    name: "analyst",
    llm: anthropic("claude-sonnet-4-5"),
    systemPrompt: "Answer with the data tools. Aggregate in queries; you only see previews.",
    tools: { ...createDataTools({ workspace }) },
  },
  runner,
  namespaceId: "acme",
});
```

A runnable version with a scripted model (no API key needed) is in [`examples/03-data/07-agent-data-tools.ts`](https://github.com/spilne/promin/tree/main/examples/03-data/07-agent-data-tools.ts).

## Tools

| Tool                 | What the model gets                                                                                                         |
| -------------------- | --------------------------------------------------------------------------------------------------------------------------- |
| `list_datasets`      | Registered dataset names and descriptions, plus the handles earlier calls in the conversation derived                       |
| `describe_dataset`   | Columns with types, exact row count, a profile summary (`profileData`) and a preview                                        |
| `query_dataset`      | Structured join → filter → compute → groupBy/aggregate → select → sort → limit through the expression builder; a new handle |
| `sql_query`          | One read-only DuckDB `SELECT` over datasets and handles by name; a new handle (`"duckdb"` engine only)                      |
| `data_quality_check` | `not_null`, `unique`, `between`, `in_set`, `matches`, `row_count`, `references` via `ExpectationSuite`                      |
| `diff_datasets`      | Added / removed / modified / unchanged counts on a key, schema changes and samples (`dataDiff`)                             |
| `export_dataset`     | Writes csv, tsv, json, jsonl or parquet under `outputRoot`; `requireApproval: true` (only with `outputRoot`)                |

`query_dataset` validates every column against the input schema before running, so a typo comes back as `unknown column "x". Available: …` rather than a column of nulls. Aggregates skip nulls on both engines.

## Datasets and handles

Sources are named (`[A-Za-z_][A-Za-z0-9_]*`, not starting with `r_` or `__`):

- `frame` — any `DataFrame`; its plan is re-run on each use.
- `file` — CSV, TSV, Parquet, JSON or JSON Lines, relative to `dataRoot`.
- `duckdb` — a table of a DuckDB database file under `dataRoot`, attached read-only.

File and database paths are resolved through symlinks and refused outside `dataRoot`, with the same check as the agent's filesystem tools (`safePath`); export paths are confined to `outputRoot` the same way and written atomically.

What `query_dataset` and `sql_query` derive is registered as a handle (`r_` + 12 hex characters) scoped to the agent thread (namespace / resource / thread from the tool context). A handle is stored as a recipe, not rows: the parent handle plus the validated operations, or the validated SQL. Any later call, in the same turn or a later one, rebuilds it lazily from that recipe, so chaining `query_dataset` on a handle composes one plan that the engine optimizes as a whole.

### Durable replay

Handle ids are derived from the tool call id, which the agent engine keeps stable across crash recovery and unique within a conversation. A call the engine re-runs after a crash records the same handle again, and every tool is marked `idempotent`. Recipes live in a `DerivedDatasetStore` (default `InMemoryDerivedDatasetStore`, per process). When a turn can resume in another process — the journal replays the tool results that name a handle there — pass a durable store: it is three methods (`get`, `put`, `list`) over small JSON records. Because a recipe reruns against the current sources, a rebuilt handle reflects the data as it is now; snapshot sources that change if a resumed turn must see the original rows.

## Engines

- `"duckdb"` (default) — every query runs in a DuckDB database the workspace owns. File and DuckDB sources are views read in place; frames and handles are loaded on demand. After creating the views the database turns external access off (only the dataset files and the executor's temp directory stay readable) and locks its configuration.
- `"memory"` — queries run on `ArrayExecutor`; files are parsed in JS and kept in memory. No `sql_query`, no DuckDB sources, and `export_dataset` writes no parquet.

## Read-only SQL

`sql_query` decides on DuckDB's own parse tree (`json_serialize_sql`), not on the text:

- only a single `SELECT` (or `WITH … SELECT`) parses — DDL, DML, `COPY`, `ATTACH`, `SET`, `PRAGMA`, `INSTALL` / `LOAD` are refused;
- table functions are refused except `range`, `generate_series` and `unnest` — no `read_csv`, `read_parquet`, `glob`, `query`;
- every table must be a registered dataset, a handle or a CTE of the query — qualified names and quoted file paths (`FROM 'x.csv'`) are refused.

The locked database configuration backs this up: a file read that got past the check still fails.

## Limits

All bounds are in `limits` (`DataToolLimits`):

| Limit                 | Default   | Bounds                                                              |
| --------------------- | --------- | ------------------------------------------------------------------- |
| `previewRows`         | 10        | Preview rows when the model does not ask                            |
| `maxPreviewRows`      | 50        | Preview rows the model may ask for                                  |
| `maxPreviewChars`     | 4 000     | Preview JSON per result; extra rows are dropped and flagged         |
| `maxCellChars`        | 200       | Characters kept per preview cell                                    |
| `maxMaterializedRows` | 1 000 000 | Rows held in memory for quality checks, diffs and SQL inputs        |
| `maxProfileRows`      | 100 000   | Rows profiled by `describe_dataset` (first rows, flagged `sampled`) |
| `maxExportRows`       | 1 000 000 | Rows `export_dataset` writes                                        |
| `queryTimeoutMs`      | 30 000    | One tool operation, timed with the workspace `clock` (`WallClock`)  |

DuckDB's Node binding cannot interrupt a running query, so on the `"duckdb"` engine a timeout abandons the database: the tool fails at once, the next call opens a fresh database, and the abandoned one closes when its query returns. Cap what a runaway query can use with `duckdb: { memoryLimit: "2GB", threads: 2 }`. On the `"memory"` engine a timeout stops the wait, not the work.

## Serving the tools from Zorya

Add the pack to the tool map your resolver passes to `resolveLocalAgent` and to `DefaultAgentToolCatalog({ inProcess })`, so recipes can pick the tools by name in the agent editor. See the Zorya deployment guide's shared tool packs section.

<!-- @end -->
