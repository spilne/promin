import { z } from "zod";
import { tool, type ToolExecuteContext } from "@promin/agent";
import type { DataWorkspace } from "./data-workspace.ts";
import { QualityCheckSchema } from "./quality-checks.ts";
import { QuerySpecSchema } from "./query-spec.ts";

export interface DataToolsConfig {
  readonly workspace: DataWorkspace;
  /**
   * Ask a human before `export_dataset` writes a file. Default: `true`.
   * Turn it off only when the output root is scratch space.
   */
  readonly exportRequiresApproval?: boolean;
}

/** The data tool pack, keyed by tool name. */
export type DataTools = ReturnType<typeof createDataTools>;

const DATASET_DESCRIPTION = "Dataset name or handle id (from list_datasets or an earlier result)";

/**
 * Agent tools over a `DataWorkspace`: `list_datasets`,
 * `describe_dataset`, `query_dataset`, `data_quality_check`,
 * `diff_datasets`, plus `sql_query` with the `"duckdb"` engine and
 * `export_dataset` when the workspace has an output root.
 *
 * Results carry a dataset handle, schema, row count and a bounded preview;
 * the data stays in the workspace. Every tool is `idempotent`: reads are,
 * a derived handle is keyed by the tool call id so a re-run records the
 * same one, and an export rewrites the same file with the same content.
 *
 * Usage:
 *   const workspace = createDataWorkspace({ datasets, dataRoot: "/data" });
 *   agentAction({ tools: { ...createDataTools({ workspace }) }, ... });
 */
export function createDataTools(config: DataToolsConfig) {
  const { workspace } = config;
  const limits = workspace.limits;
  const previewRows = z
    .number()
    .int()
    .min(0)
    .max(limits.maxPreviewRows)
    .optional()
    .describe(
      `Preview rows to return (default ${limits.previewRows}, max ${limits.maxPreviewRows})`,
    );
  const scopeOf = (ctx: ToolExecuteContext | undefined): string => {
    const scope = ctx?.scope;
    return [scope?.namespaceId ?? "-", scope?.resourceId ?? "-", scope?.threadId ?? "-"].join("/");
  };
  const json = (output: unknown): string => JSON.stringify(output);

  const core = {
    list_datasets: tool({
      name: "list_datasets",
      description:
        "List the datasets you can analyze, and the results earlier data tool calls in this " +
        "conversation produced (handle ids you can pass to any data tool). Returns names and " +
        "descriptions only; call describe_dataset for a schema and preview.",
      parameters: z.object({}),
      idempotent: true,
      toModelOutput: json,
      execute: async (_input, ctx) => workspace.listDatasets({ scope: scopeOf(ctx) }),
    }),

    describe_dataset: tool({
      name: "describe_dataset",
      description:
        "Get a dataset's columns with types, exact row count, a profile summary (null rates, " +
        "distinct counts, numeric ranges and averages, top string values) and a few preview rows. " +
        "Call this before querying a dataset you have not seen.",
      parameters: z.object({
        dataset: z.string().min(1).describe(DATASET_DESCRIPTION),
        previewRows,
      }),
      idempotent: true,
      toModelOutput: json,
      execute: async ({ dataset, previewRows: rows }, ctx) =>
        workspace.describeDataset({
          scope: scopeOf(ctx),
          dataset,
          ...(rows !== undefined && { previewRows: rows }),
          ...(ctx?.signal && { signal: ctx.signal }),
        }),
    }),

    query_dataset: tool({
      name: "query_dataset",
      description:
        "Filter, compute, group and aggregate, select, sort, limit and join a dataset without " +
        "loading it into the conversation. Steps run in this order: join, filter, compute, " +
        "groupBy/aggregate, select, sort, limit. Returns a new handle id for the result with its " +
        "row count, columns and a preview; pass the handle to query_dataset again to refine it.",
      usage:
        "Prefer one query that aggregates over fetching rows. Example — revenue per region, " +
        "top 5: {dataset:'sales', filter:[{column:'year', op:'eq', value:2024}], groupBy:['region'], " +
        "aggregate:[{name:'revenue', fn:'sum', column:'amount'}], sort:[{column:'revenue', " +
        "order:'desc'}], limit:5}.",
      parameters: QuerySpecSchema.extend({ previewRows }),
      idempotent: true,
      toModelOutput: json,
      execute: async ({ previewRows: rows, ...spec }, ctx) =>
        workspace.queryDataset({
          scope: scopeOf(ctx),
          spec,
          ...(ctx?.toolCallId !== undefined && { callId: ctx.toolCallId }),
          ...(rows !== undefined && { previewRows: rows }),
          ...(ctx?.signal && { signal: ctx.signal }),
        }),
    }),

    data_quality_check: tool({
      name: "data_quality_check",
      description:
        "Run data quality checks on a dataset: not_null, unique, between (numeric range), in_set " +
        "(allowed values), matches (regular expression), row_count (min/max) and references " +
        "(every value exists in another dataset's column). Returns pass/fail per check with " +
        "failing row counts and a few failing values.",
      parameters: z.object({
        dataset: z.string().min(1).describe(DATASET_DESCRIPTION),
        checks: z.array(QualityCheckSchema).min(1).max(32),
      }),
      idempotent: true,
      toModelOutput: json,
      execute: async ({ dataset, checks }, ctx) =>
        workspace.checkQuality({
          scope: scopeOf(ctx),
          dataset,
          checks,
          ...(ctx?.signal && { signal: ctx.signal }),
        }),
    }),

    diff_datasets: tool({
      name: "diff_datasets",
      description:
        "Compare two datasets row by row, matching rows on a key column. Returns counts of " +
        "added, removed, modified and unchanged rows, added/removed columns, and samples of " +
        "the differences.",
      parameters: z.object({
        before: z.string().min(1).describe("Dataset name or handle id of the old version"),
        after: z.string().min(1).describe("Dataset name or handle id of the new version"),
        key: z.string().min(1).describe("Column identifying a row in both datasets"),
        columns: z
          .array(z.string().min(1))
          .max(256)
          .optional()
          .describe("Columns to compare (default: all shared columns)"),
        tolerance: z
          .number()
          .nonnegative()
          .optional()
          .describe("Numeric difference treated as equal (default 0)"),
      }),
      idempotent: true,
      toModelOutput: json,
      execute: async ({ before, after, key, columns, tolerance }, ctx) =>
        workspace.diffDatasets({
          scope: scopeOf(ctx),
          before,
          after,
          key,
          ...(columns !== undefined && { columns }),
          ...(tolerance !== undefined && { tolerance }),
          ...(ctx?.signal && { signal: ctx.signal }),
        }),
    }),
  };

  const sqlQuery = tool({
    name: "sql_query",
    description:
      "Run one read-only DuckDB SELECT (WITH … SELECT allowed) over the registered datasets " +
      "and earlier result handles, referenced by name as tables. Returns a new handle id for " +
      "the result with its row count, columns and a preview. Statements that change data or " +
      "settings, table functions such as read_csv, qualified names and file paths are refused.",
    usage:
      "Use for logic query_dataset cannot express (window functions, CASE, HAVING, OR of ANDs). " +
      "Aggregate in SQL instead of selecting raw rows: only a preview comes back.",
    parameters: z.object({
      sql: z.string().min(1).max(20_000).describe("A single SELECT statement"),
      previewRows,
    }),
    idempotent: true,
    toModelOutput: json,
    execute: async ({ sql, previewRows: rows }, ctx) =>
      workspace.sqlQuery({
        scope: scopeOf(ctx),
        sql,
        ...(ctx?.toolCallId !== undefined && { callId: ctx.toolCallId }),
        ...(rows !== undefined && { previewRows: rows }),
        ...(ctx?.signal && { signal: ctx.signal }),
      }),
  });

  const exportDataset = tool({
    name: "export_dataset",
    description:
      "Write a dataset or result handle to a file in the output directory (csv, tsv, json, " +
      `jsonl${workspace.engine === "duckdb" ? " or parquet" : ""}), replacing a file of the ` +
      `same name. At most ${limits.maxExportRows} rows. Needs human approval.`,
    parameters: z.object({
      dataset: z.string().min(1).describe(DATASET_DESCRIPTION),
      path: z
        .string()
        .min(1)
        .max(512)
        .describe("File path relative to the output directory, e.g. 'reports/top-regions.csv'"),
      format: z
        .enum(["csv", "tsv", "json", "jsonl", "parquet"])
        .optional()
        .describe("Default: from the path's extension"),
    }),
    requireApproval: config.exportRequiresApproval ?? true,
    idempotent: true,
    toModelOutput: json,
    execute: async ({ dataset, path, format }, ctx) =>
      workspace.exportDataset({
        scope: scopeOf(ctx),
        dataset,
        path,
        ...(format !== undefined && { format }),
        ...(ctx?.signal && { signal: ctx.signal }),
      }),
  });

  return {
    ...core,
    ...(workspace.engine === "duckdb" && { sql_query: sqlQuery }),
    ...(workspace.canExport && { export_dataset: exportDataset }),
  };
}
