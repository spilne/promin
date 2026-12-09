import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, readFile, rm, stat } from "node:fs/promises";
import { dirname, join } from "node:path";
import { safePath, writeFileAtomic } from "@promin/agent";
import {
  ArrayExecutor,
  CsvFile,
  DataFrame,
  JsonFile,
  ParquetFile,
  exprAgg,
  lit,
  profileData,
  quoteSqlIdentifier,
  sqlLiteral,
  type LogicalPlan,
  type Modification,
} from "@promin/data";
import type { DuckDBExecutor } from "@promin/duckdb";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import {
  InMemoryDerivedDatasetStore,
  type DerivedDatasetRecord,
  type DerivedDatasetStore,
} from "./derived-dataset-store.ts";
import {
  DataToolTimeoutError,
  DuckDbSandbox,
  type DataFileFormat,
  type SandboxFileView,
  type SandboxTableView,
} from "./duckdb-sandbox.ts";
import { formatFromPath, renderRows, type ExportFormat } from "./export-writer.ts";
import {
  DEFAULT_DATA_TOOL_LIMITS,
  boundedPreview,
  columnsOf,
  inferColumns,
  previewCell,
  type ColumnInfo,
  type DataToolLimits,
  type PreviewCell,
} from "./limits.ts";
import { summarizeProfile, type ProfileSummary } from "./profile-summary.ts";
import { runQualityChecks, type QualityCheck, type QualityReport } from "./quality-checks.ts";
import {
  QuerySpecError,
  applyQuerySpec,
  describeSpec,
  plannedColumns,
  type QuerySpec,
} from "./query-spec.ts";
import { SqlRejectedError, checkReadOnlySql } from "./sql-guard.ts";

type Row = Record<string, unknown>;

interface SourceBase {
  /** Name the model uses: a letter or `_`, then letters, digits, `_` (max 64). */
  readonly name: string;
  /** What the dataset holds, shown to the model by `list_datasets`. */
  readonly description?: string;
}

/**
 * A dataset the host registers. File and DuckDB paths are resolved under
 * the workspace's `dataRoot` (symlinks included) and refused outside it.
 */
export type DatasetSource =
  | (SourceBase & {
      readonly kind: "frame";
      /** Any `DataFrame`; its plan is re-run on each use. */
      readonly frame: { readonly plan: LogicalPlan };
    })
  | (SourceBase & {
      readonly kind: "file";
      /** Path relative to `dataRoot`. */
      readonly path: string;
      /** Default: from the extension (`.csv`, `.tsv`, `.parquet`, `.json`, `.jsonl` / `.ndjson`). */
      readonly format?: DataFileFormat;
    })
  | (SourceBase & {
      readonly kind: "duckdb";
      /** DuckDB database file, relative to `dataRoot`. Attached read-only. */
      readonly database: string;
      readonly table: string;
      /** Default: `main`. */
      readonly schema?: string;
    });

export interface DataWorkspaceConfig {
  readonly datasets: ReadonlyArray<DatasetSource>;
  /** Directory file and DuckDB sources must sit under. Required when any is configured. */
  readonly dataRoot?: string;
  /** Directory `export_dataset` writes under. Without it the export tool is not offered. */
  readonly outputRoot?: string;
  /**
   * - `"duckdb"` (default): every query runs in a locked-down DuckDB
   *   database (needs the optional `@promin/duckdb` peer). Files are read
   *   in place; `sql_query` and DuckDB sources are available.
   * - `"memory"`: queries run on the in-memory `ArrayExecutor`; files are
   *   parsed in JS and held in memory. No `sql_query`, no DuckDB sources.
   */
  readonly engine?: "duckdb" | "memory";
  readonly limits?: Partial<DataToolLimits>;
  /** Where derived dataset recipes live. Default: `InMemoryDerivedDatasetStore`. */
  readonly store?: DerivedDatasetStore;
  /** Time source for operation time limits. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
  /** DuckDB resource caps for the `"duckdb"` engine. */
  readonly duckdb?: { readonly memoryLimit?: string; readonly threads?: number };
}

/** A dataset a tool call returns: a handle plus a bounded look at it. */
export interface DatasetResult {
  /** Name or handle id; pass it to any data tool. */
  readonly dataset: string;
  readonly description: string;
  readonly rowCount: number;
  readonly columns: ReadonlyArray<ColumnInfo>;
  readonly preview: ReadonlyArray<Record<string, PreviewCell>>;
  /** Set when preview rows were left out to stay under the size limit. */
  readonly previewTruncated?: true;
}

export interface DatasetDescription extends DatasetResult {
  readonly profile: ProfileSummary;
}

export interface DatasetListing {
  readonly datasets: ReadonlyArray<{
    readonly name: string;
    readonly kind: DatasetSource["kind"];
    readonly description?: string;
  }>;
  /** Results earlier calls in this conversation derived, newest first. */
  readonly derived: ReadonlyArray<{
    readonly dataset: string;
    readonly description: string;
    readonly columns: ReadonlyArray<string>;
  }>;
}

export interface DiffReport {
  readonly before: string;
  readonly after: string;
  readonly key: string;
  readonly summary: {
    added: number;
    removed: number;
    modified: number;
    unchanged: number;
    total: number;
  };
  readonly schema: { addedColumns: string[]; removedColumns: string[] };
  readonly addedSample: ReadonlyArray<Record<string, PreviewCell>>;
  readonly removedSample: ReadonlyArray<Record<string, PreviewCell>>;
  readonly modifications: ReadonlyArray<{
    key: PreviewCell;
    column: string;
    before: PreviewCell;
    after: PreviewCell;
  }>;
}

export interface ExportReport {
  readonly dataset: string;
  /** Path as given, relative to the output root. */
  readonly path: string;
  readonly format: ExportFormat;
  readonly rows: number;
  readonly sha256: string;
}

/**
 * Datasets an agent can analyze by reference. Tools hand the model a
 * handle, a schema, a row count and a bounded preview, never the data;
 * what a call derives is recorded as a recipe (see `DerivedDatasetStore`)
 * under an id later calls can chain on.
 */
export interface DataWorkspace {
  readonly engine: "duckdb" | "memory";
  readonly limits: DataToolLimits;
  /** Whether an output root is configured. */
  readonly canExport: boolean;
  /** Validate sources (paths, names) and open the engine now instead of on first use. */
  open(): Promise<void>;
  close(): Promise<void>;
  listDatasets(params: { scope: string }): Promise<DatasetListing>;
  describeDataset(params: {
    scope: string;
    dataset: string;
    previewRows?: number;
    signal?: AbortSignal;
  }): Promise<DatasetDescription>;
  queryDataset(params: {
    scope: string;
    callId?: string;
    spec: QuerySpec;
    previewRows?: number;
    signal?: AbortSignal;
  }): Promise<DatasetResult>;
  sqlQuery(params: {
    scope: string;
    callId?: string;
    sql: string;
    previewRows?: number;
    signal?: AbortSignal;
  }): Promise<DatasetResult>;
  checkQuality(params: {
    scope: string;
    dataset: string;
    checks: ReadonlyArray<QualityCheck>;
    signal?: AbortSignal;
  }): Promise<QualityReport>;
  diffDatasets(params: {
    scope: string;
    before: string;
    after: string;
    key: string;
    columns?: ReadonlyArray<string>;
    tolerance?: number;
    signal?: AbortSignal;
  }): Promise<DiffReport>;
  exportDataset(params: {
    scope: string;
    dataset: string;
    path: string;
    format?: ExportFormat;
    signal?: AbortSignal;
  }): Promise<ExportReport>;
}

export function createDataWorkspace(config: DataWorkspaceConfig): DataWorkspace {
  return new DefaultDataWorkspace(config);
}

const NAME_PATTERN = /^[A-Za-z_][A-Za-z0-9_]{0,63}$/;
const HANDLE_PREFIX = "r_";
const MAX_RECIPE_DEPTH = 32;

interface PreparedSource {
  readonly source: DatasetSource;
  /** Real path of a file or DuckDB source. */
  readonly realPath?: string;
  readonly format?: DataFileFormat;
}

interface Prepared {
  readonly sources: ReadonlyMap<string, PreparedSource>;
  readonly sandbox?: DuckDbSandbox;
}

/** Per-operation state: the engine, and what this operation already resolved. */
interface OpContext {
  readonly scope: string;
  readonly executor?: DuckDBExecutor;
  readonly resolved: Map<string, Resolved>;
  /** Names already loaded as SQL tables in this operation. */
  readonly sqlReady: Set<string>;
}

interface Resolved {
  readonly id: string;
  readonly description: string;
  readonly frame: DataFrame<Row>;
  readonly columns: ReadonlyArray<string>;
}

class DefaultDataWorkspace implements DataWorkspace {
  readonly engine: "duckdb" | "memory";
  readonly limits: DataToolLimits;
  readonly canExport: boolean;
  private readonly store: DerivedDatasetStore;
  private readonly clock: WallClock;
  private readonly arrayExecutor = new ArrayExecutor();
  private prepared: Promise<Prepared> | null = null;
  /** Parsed files, `"memory"` engine only. */
  private readonly fileRows = new Map<string, Promise<Row[]>>();
  private readonly baseColumns = new Map<string, Promise<string[]>>();

  constructor(private readonly config: DataWorkspaceConfig) {
    this.engine = config.engine ?? "duckdb";
    this.limits = { ...DEFAULT_DATA_TOOL_LIMITS, ...config.limits };
    this.canExport = config.outputRoot !== undefined;
    this.store = config.store ?? new InMemoryDerivedDatasetStore();
    this.clock = config.clock ?? SystemWallClock;
  }

  async open(): Promise<void> {
    const prepared = await this.prepare();
    await prepared.sandbox?.open();
  }

  async close(): Promise<void> {
    const prepared = await this.prepared?.catch(() => null);
    await prepared?.sandbox?.close();
  }

  async listDatasets(params: { scope: string }): Promise<DatasetListing> {
    const prepared = await this.prepare();
    const max = this.limits.maxListedDatasets;
    const datasets = [...prepared.sources.values()].slice(0, max).map(({ source }) => ({
      name: source.name,
      kind: source.kind,
      ...(source.description !== undefined && { description: source.description }),
    }));
    const derived = (await this.store.list({ scope: params.scope, limit: max })).map((r) => ({
      dataset: r.id,
      description: r.description,
      columns: r.columns,
    }));
    return { datasets, derived };
  }

  describeDataset(params: {
    scope: string;
    dataset: string;
    previewRows?: number;
    signal?: AbortSignal;
  }): Promise<DatasetDescription> {
    return this.operation({
      scope: params.scope,
      signal: params.signal,
      work: async (ctx) => {
        const resolved = await this.resolve(ctx, params.dataset);
        const summary = await this.summarize({ resolved, previewRows: params.previewRows });
        const rows = await resolved.frame.limit(this.limits.maxProfileRows).collect();
        const report = await profileData(rows, { correlations: false, topValuesLimit: 5 });
        return {
          ...summary,
          profile: summarizeProfile({ report, sampled: summary.rowCount > rows.length }),
        };
      },
    });
  }

  queryDataset(params: {
    scope: string;
    callId?: string;
    spec: QuerySpec;
    previewRows?: number;
    signal?: AbortSignal;
  }): Promise<DatasetResult> {
    return this.operation({
      scope: params.scope,
      signal: params.signal,
      work: async (ctx) => {
        const input = await this.resolve(ctx, params.spec.dataset);
        const joinInput = params.spec.join
          ? await this.resolve(ctx, params.spec.join.dataset)
          : undefined;
        const columns = plannedColumns({
          spec: params.spec,
          input: input.columns,
          ...(joinInput && { joinInput: joinInput.columns }),
        });
        const record: DerivedDatasetRecord = {
          id: handleId({ scope: params.scope, tool: "query_dataset", callId: params.callId }),
          description: describeSpec(params.spec),
          columns,
          recipe: { kind: "query", spec: params.spec },
        };
        const frame = applyQuerySpec({
          spec: params.spec,
          input: input.frame,
          ...(joinInput && { joinWith: joinInput.frame }),
        });
        const resolved: Resolved = {
          id: record.id,
          description: record.description,
          frame,
          columns,
        };
        const summary = await this.summarize({ resolved, previewRows: params.previewRows });
        await this.store.put({ scope: params.scope, record });
        return summary;
      },
    });
  }

  sqlQuery(params: {
    scope: string;
    callId?: string;
    sql: string;
    previewRows?: number;
    signal?: AbortSignal;
  }): Promise<DatasetResult> {
    if (this.engine !== "duckdb") {
      return Promise.reject(new Error('sql_query needs the "duckdb" engine.'));
    }
    return this.operation({
      scope: params.scope,
      signal: params.signal,
      work: async (ctx) => {
        const executor = requireExecutor(ctx);
        const accepted = await this.acceptSql(ctx, params.sql);
        const previewRows = this.previewRowCount(params.previewRows);
        const wrapped = `(\n${accepted.sql}\n) AS __q`;
        const counted = await executor.query<{ n: number }>({
          sql: `SELECT count(*) AS n FROM ${wrapped}`,
        });
        const rows = await executor.query<Row>({
          sql: `SELECT * FROM ${wrapped} LIMIT ${Math.max(previewRows, 50)}`,
        });
        const columns = await this.sqlColumns({ executor, sql: accepted.sql, rows });
        const record: DerivedDatasetRecord = {
          id: handleId({ scope: params.scope, tool: "sql_query", callId: params.callId }),
          description: `sql: ${oneLine(accepted.sql, 160)}`,
          columns,
          recipe: { kind: "sql", sql: accepted.sql },
        };
        await this.store.put({ scope: params.scope, record });
        return this.result({
          id: record.id,
          description: record.description,
          rowCount: counted[0]?.n ?? 0,
          columns,
          rows,
          previewRows,
        });
      },
    });
  }

  checkQuality(params: {
    scope: string;
    dataset: string;
    checks: ReadonlyArray<QualityCheck>;
    signal?: AbortSignal;
  }): Promise<QualityReport> {
    return this.operation({
      scope: params.scope,
      signal: params.signal,
      work: async (ctx) => {
        const resolved = await this.resolve(ctx, params.dataset);
        const rows = await this.materialize({ resolved, max: this.limits.maxMaterializedRows });
        const references = new Map<string, { rows: Row[]; columns: ReadonlyArray<string> }>();
        for (const check of params.checks) {
          if (check.check !== "references" || references.has(check.dataset)) continue;
          const ref = await this.resolve(ctx, check.dataset);
          const refRows = await this.materialize({
            resolved: ref,
            max: this.limits.maxMaterializedRows,
          });
          references.set(check.dataset, { rows: refRows, columns: ref.columns });
        }
        return runQualityChecks({
          dataset: resolved.id,
          rows,
          columns: resolved.columns,
          checks: params.checks,
          references,
          maxCellChars: this.limits.maxCellChars,
        });
      },
    });
  }

  diffDatasets(params: {
    scope: string;
    before: string;
    after: string;
    key: string;
    columns?: ReadonlyArray<string>;
    tolerance?: number;
    signal?: AbortSignal;
  }): Promise<DiffReport> {
    return this.operation({
      scope: params.scope,
      signal: params.signal,
      work: async (ctx) => {
        const before = await this.resolve(ctx, params.before);
        const after = await this.resolve(ctx, params.after);
        for (const side of [before, after]) {
          if (!side.columns.includes(params.key)) {
            throw new QuerySpecError(
              `diff: key "${params.key}" is not a column of ${side.id}. ` +
                `Available: ${side.columns.join(", ")}.`,
            );
          }
          for (const column of params.columns ?? []) {
            if (!side.columns.includes(column)) {
              throw new QuerySpecError(`diff: unknown column "${column}" in ${side.id}.`);
            }
          }
        }
        const max = this.limits.maxMaterializedRows;
        const beforeRows = await this.materialize({ resolved: before, max });
        const afterRows = await this.materialize({ resolved: after, max });
        const result = await DataFrame.fromArray(beforeRows).diff(DataFrame.fromArray(afterRows), {
          key: params.key,
          ...(params.columns && { columns: [...params.columns] }),
          ...(params.tolerance !== undefined && { tolerance: params.tolerance }),
          sampleModifications: 20,
        });
        const schema = DataFrame.schemaDiff([...before.columns], [...after.columns]);
        const cell = (value: unknown): PreviewCell =>
          previewCell({ value, maxCellChars: this.limits.maxCellChars });
        const sample = (rows: Row[], columns: ReadonlyArray<string>) =>
          boundedPreview({
            rows: rows.slice(0, 5),
            columns,
            maxCellChars: this.limits.maxCellChars,
            maxChars: Math.floor(this.limits.maxPreviewChars / 3),
          }).rows;
        return {
          before: before.id,
          after: after.id,
          key: params.key,
          summary: result.summary,
          schema: { addedColumns: schema.addedColumns, removedColumns: schema.removedColumns },
          addedSample: sample(result.addedRows, after.columns),
          removedSample: sample(result.removedRows, before.columns),
          modifications: result.modifications.map((m: Modification) => ({
            key: cell(m.key),
            column: m.column,
            before: cell(m.before),
            after: cell(m.after),
          })),
        };
      },
    });
  }

  exportDataset(params: {
    scope: string;
    dataset: string;
    path: string;
    format?: ExportFormat;
    signal?: AbortSignal;
  }): Promise<ExportReport> {
    const outputRoot = this.config.outputRoot;
    if (outputRoot === undefined) {
      return Promise.reject(new Error("No output root is configured for exports."));
    }
    const format = params.format ?? formatFromPath(params.path);
    if (!format) {
      return Promise.reject(
        new QuerySpecError(
          "export: give a `format` or a path ending in .csv, .tsv, .json, .jsonl or .parquet.",
        ),
      );
    }
    if (format === "parquet" && this.engine !== "duckdb") {
      return Promise.reject(new QuerySpecError('export: parquet needs the "duckdb" engine.'));
    }
    return this.operation({
      scope: params.scope,
      signal: params.signal,
      work: async (ctx) => {
        await mkdir(outputRoot, { recursive: true });
        const target = await safePath({ rootDir: outputRoot, userPath: params.path });
        const resolved = await this.resolve(ctx, params.dataset);
        const rows = await this.materialize({ resolved, max: this.limits.maxExportRows });
        await mkdir(dirname(target), { recursive: true });
        const content =
          format === "parquet"
            ? await this.parquetBytes({ executor: requireExecutor(ctx), rows })
            : renderRows({ rows, columns: resolved.columns, format });
        const written = await writeFileAtomic({ target, content });
        if (written.status !== "written") throw new Error("export: the file was not written.");
        return {
          dataset: resolved.id,
          path: params.path,
          format,
          rows: rows.length,
          sha256: written.sha256,
        };
      },
    });
  }

  // ---- internals -------------------------------------------------------

  private operation<T>(params: {
    scope: string;
    signal: AbortSignal | undefined;
    work: (ctx: OpContext) => Promise<T>;
  }): Promise<T> {
    const start = async (): Promise<T> => {
      const prepared = await this.prepare();
      const fresh = (executor?: DuckDBExecutor): OpContext => ({
        scope: params.scope,
        ...(executor && { executor }),
        resolved: new Map(),
        sqlReady: new Set(),
      });
      if (prepared.sandbox) {
        return prepared.sandbox.run({
          work: (executor) => params.work(fresh(executor)),
          timeoutMs: this.limits.queryTimeoutMs,
          ...(params.signal && { signal: params.signal }),
        });
      }
      return this.withDeadline({ work: () => params.work(fresh()), signal: params.signal });
    };
    return start();
  }

  /**
   * The in-memory engine's time limit. It stops waiting, not the work:
   * `ArrayExecutor` runs synchronously and cannot be interrupted.
   */
  private async withDeadline<T>(params: {
    work: () => Promise<T>;
    signal: AbortSignal | undefined;
  }): Promise<T> {
    params.signal?.throwIfAborted();
    let timer: { clear(): void } | undefined;
    let onAbort: (() => void) | undefined;
    const stopped = new Promise<never>((_resolve, reject) => {
      timer = this.clock.setTimeout(() => {
        reject(
          new DataToolTimeoutError(
            `The operation took longer than ${this.limits.queryTimeoutMs} ms. ` +
              "Filter or aggregate to less data, or add a limit.",
          ),
        );
      }, this.limits.queryTimeoutMs);
      onAbort = () => reject(params.signal?.reason ?? new Error("Aborted"));
      params.signal?.addEventListener("abort", onAbort, { once: true });
    });
    stopped.catch(() => {});
    const running = params.work();
    running.catch(() => {});
    try {
      return await Promise.race([running, stopped]);
    } finally {
      timer?.clear();
      if (onAbort) params.signal?.removeEventListener("abort", onAbort);
    }
  }

  private prepare(): Promise<Prepared> {
    if (!this.prepared) {
      const preparing = this.prepareSources();
      this.prepared = preparing;
      preparing.catch(() => {
        if (this.prepared === preparing) this.prepared = null;
      });
    }
    return this.prepared;
  }

  private async prepareSources(): Promise<Prepared> {
    const sources = new Map<string, PreparedSource>();
    const files: SandboxFileView[] = [];
    const tables: SandboxTableView[] = [];
    for (const source of this.config.datasets) {
      if (!NAME_PATTERN.test(source.name) || source.name.startsWith("__")) {
        throw new Error(
          `Dataset name "${source.name}" must start with a letter or _, contain only letters, ` +
            "digits and _, be at most 64 characters, and not start with __.",
        );
      }
      if (source.name.toLowerCase().startsWith(HANDLE_PREFIX)) {
        throw new Error(
          `Dataset name "${source.name}" must not start with "${HANDLE_PREFIX}" (handle ids use it).`,
        );
      }
      const key = source.name.toLowerCase();
      if (sources.has(key)) throw new Error(`Dataset name "${source.name}" is registered twice.`);
      if (source.kind === "frame") {
        sources.set(key, { source });
        continue;
      }
      const dataRoot = this.config.dataRoot;
      if (dataRoot === undefined) {
        throw new Error(`Dataset "${source.name}" reads a file: configure \`dataRoot\`.`);
      }
      const userPath = source.kind === "file" ? source.path : source.database;
      const realPath = await safePath({ rootDir: dataRoot, userPath });
      const info = await stat(realPath).catch(() => null);
      if (!info?.isFile()) throw new Error(`Dataset "${source.name}": ${userPath} is not a file.`);
      if (source.kind === "file") {
        const format = source.format ?? fileFormat(realPath);
        if (!format) {
          throw new Error(
            `Dataset "${source.name}": cannot tell the format of ${userPath}; set \`format\`.`,
          );
        }
        sources.set(key, { source, realPath, format });
        files.push({ name: source.name, path: realPath, format });
      } else {
        if (this.engine !== "duckdb") {
          throw new Error(`Dataset "${source.name}": DuckDB sources need the "duckdb" engine.`);
        }
        sources.set(key, { source, realPath });
        tables.push({
          name: source.name,
          database: realPath,
          table: source.table,
          schema: source.schema ?? "main",
        });
      }
    }
    if (this.engine === "memory") return { sources };
    const sandbox = new DuckDbSandbox({
      files,
      tables,
      clock: this.clock,
      ...(this.config.duckdb?.memoryLimit !== undefined && {
        memoryLimit: this.config.duckdb.memoryLimit,
      }),
      ...(this.config.duckdb?.threads !== undefined && { threads: this.config.duckdb.threads }),
    });
    return { sources, sandbox };
  }

  /** The dataset or handle named `ref`, as a lazy frame with known columns. */
  private async resolve(ctx: OpContext, ref: string, depth = 0): Promise<Resolved> {
    const cached = ctx.resolved.get(ref.toLowerCase());
    if (cached) return cached;
    if (depth > MAX_RECIPE_DEPTH)
      throw new Error(`Dataset ${ref} is derived too deeply to rebuild.`);
    const prepared = await this.prepare();
    const base = prepared.sources.get(ref.toLowerCase());
    let resolved: Resolved;
    if (base) {
      resolved = await this.resolveBase(ctx, base);
    } else {
      const record = await this.store.get({ scope: ctx.scope, id: ref });
      if (!record) throw new QuerySpecError(unknownDataset(ref));
      resolved = await this.resolveDerived(ctx, record, depth);
    }
    ctx.resolved.set(ref.toLowerCase(), resolved);
    return resolved;
  }

  private async resolveBase(ctx: OpContext, prepared: PreparedSource): Promise<Resolved> {
    const { source } = prepared;
    const description = source.description ?? `${source.kind} dataset`;
    let frame: DataFrame<Row>;
    if (source.kind === "frame") {
      frame = DataFrame._fromPlan<Row>(source.frame.plan, ctx.executor ?? this.arrayExecutor);
    } else if (ctx.executor) {
      frame = ctx.executor.table(source.name);
    } else {
      frame = DataFrame.fromArray(await this.loadFile(prepared));
    }
    const columns = await this.columnsOfBase({
      ctx,
      name: source.name,
      frame,
      isView: source.kind !== "frame",
    });
    return { id: source.name, description, frame, columns };
  }

  private async resolveDerived(
    ctx: OpContext,
    record: DerivedDatasetRecord,
    depth: number,
  ): Promise<Resolved> {
    if (record.recipe.kind === "query") {
      const spec = record.recipe.spec;
      const input = await this.resolve(ctx, spec.dataset, depth + 1);
      const joinWith = spec.join
        ? await this.resolve(ctx, spec.join.dataset, depth + 1)
        : undefined;
      // Columns are re-planned so a recipe whose inputs changed shape fails clearly.
      const columns = plannedColumns({
        spec,
        input: input.columns,
        ...(joinWith && { joinInput: joinWith.columns }),
      });
      const frame = applyQuerySpec({
        spec,
        input: input.frame,
        ...(joinWith && { joinWith: joinWith.frame }),
      });
      return { id: record.id, description: record.description, frame, columns };
    }
    const executor = ctx.executor;
    if (!executor)
      throw new Error(`Dataset ${record.id} came from sql_query, which needs the "duckdb" engine.`);
    await this.prepareSqlHandle(ctx, record, depth);
    return {
      id: record.id,
      description: record.description,
      frame: executor.table(record.id),
      columns: record.columns,
    };
  }

  /** A SQL handle as a temp view, after the tables its query reads. */
  private async prepareSqlHandle(
    ctx: OpContext,
    record: DerivedDatasetRecord,
    depth: number,
  ): Promise<void> {
    if (record.recipe.kind !== "sql" || ctx.sqlReady.has(record.id)) return;
    const executor = requireExecutor(ctx);
    const accepted = await this.acceptSql(ctx, record.recipe.sql, depth + 1);
    await executor.exec(
      `CREATE OR REPLACE TEMP VIEW ${quoteSqlIdentifier(record.id)} AS ${accepted.sql}`,
    );
    ctx.sqlReady.add(record.id);
  }

  /**
   * Validate `sql` as read-only and make every dataset it reads queryable
   * by name: file and DuckDB sources are views already; frames and query
   * handles are loaded (bounded) as temp tables; SQL handles become views.
   */
  private async acceptSql(ctx: OpContext, sql: string, depth = 0): Promise<{ sql: string }> {
    if (depth > MAX_RECIPE_DEPTH) throw new Error("SQL handles nest too deeply.");
    const executor = requireExecutor(ctx);
    const parsed = await executor.query<{ j: string }>({
      sql: "SELECT json_serialize_sql(?::VARCHAR) AS j",
      params: [sql],
    });
    const accepted = checkReadOnlySql({ sql, serialized: parsed[0]?.j ?? "" });
    const prepared = await this.prepare();
    for (const name of accepted.tables) {
      const key = name.toLowerCase();
      if (ctx.sqlReady.has(key)) continue;
      const base = prepared.sources.get(key);
      if (base) {
        if (base.source.kind === "frame") {
          const resolved = await this.resolve(ctx, base.source.name, depth + 1);
          const rows = await this.materialize({ resolved, max: this.limits.maxMaterializedRows });
          await executor.registerTable({ name: base.source.name, rows });
        }
        ctx.sqlReady.add(key);
        continue;
      }
      const record = await this.store.get({ scope: ctx.scope, id: key });
      if (!record) throw new SqlRejectedError(unknownDataset(name));
      if (record.recipe.kind === "sql") {
        await this.prepareSqlHandle(ctx, record, depth + 1);
      } else {
        const resolved = await this.resolve(ctx, record.id, depth + 1);
        const rows = await this.materialize({ resolved, max: this.limits.maxMaterializedRows });
        await executor.registerTable({ name: record.id, rows });
        ctx.sqlReady.add(key);
      }
    }
    return { sql: accepted.sql };
  }

  private async sqlColumns(params: {
    executor: DuckDBExecutor;
    sql: string;
    rows: ReadonlyArray<Row>;
  }): Promise<string[]> {
    const described = await params.executor.query<{ column_name: string }>({
      sql: `DESCRIBE SELECT * FROM (\n${params.sql}\n) AS __q`,
    });
    const names = described.map((d) => d.column_name);
    return names.length > 0 ? names : columnsOf({ rows: params.rows });
  }

  private async columnsOfBase(params: {
    ctx: OpContext;
    name: string;
    frame: DataFrame<Row>;
    isView: boolean;
  }): Promise<string[]> {
    const key = params.name.toLowerCase();
    let columns = this.baseColumns.get(key);
    if (!columns) {
      const executor = params.ctx.executor;
      columns =
        params.isView && executor
          ? executor
              .query<{ column_name: string }>({
                sql: `DESCRIBE ${quoteSqlIdentifier(params.name)}`,
              })
              .then((rows) => rows.map((r) => r.column_name))
          : params.frame
              .limit(100)
              .collect()
              .then((rows) => columnsOf({ rows }));
      this.baseColumns.set(key, columns);
      columns.catch(() => this.baseColumns.delete(key));
    }
    return columns;
  }

  private loadFile(prepared: PreparedSource): Promise<Row[]> {
    const key = prepared.source.name.toLowerCase();
    let rows = this.fileRows.get(key);
    if (!rows) {
      rows = readFileRows({ path: prepared.realPath ?? "", format: prepared.format ?? "csv" }).then(
        (loaded) => {
          if (loaded.length > this.limits.maxMaterializedRows) {
            throw new Error(
              `Dataset "${prepared.source.name}" has more than ${this.limits.maxMaterializedRows} rows; ` +
                'use the "duckdb" engine for files this large.',
            );
          }
          return loaded;
        },
      );
      this.fileRows.set(key, rows);
      rows.catch(() => this.fileRows.delete(key));
    }
    return rows;
  }

  /** All rows of `resolved`, or a clear error when there are more than `max`. */
  private async materialize(params: { resolved: Resolved; max: number }): Promise<Row[]> {
    const rows = await params.resolved.frame.limit(params.max + 1).collect();
    if (rows.length > params.max) {
      throw new QuerySpecError(
        `${params.resolved.id} has more than ${params.max} rows, too many for this operation. ` +
          "Filter or aggregate it with query_dataset first.",
      );
    }
    return rows;
  }

  private async summarize(params: {
    resolved: Resolved;
    previewRows: number | undefined;
  }): Promise<DatasetResult> {
    const previewRows = this.previewRowCount(params.previewRows);
    const rowCount = await countRows(params.resolved.frame);
    const rows = await params.resolved.frame.limit(Math.max(previewRows, 50)).collect();
    return this.result({
      id: params.resolved.id,
      description: params.resolved.description,
      rowCount,
      columns: params.resolved.columns,
      rows,
      previewRows,
    });
  }

  private result(params: {
    id: string;
    description: string;
    rowCount: number;
    columns: ReadonlyArray<string>;
    rows: ReadonlyArray<Row>;
    previewRows: number;
  }): DatasetResult {
    const columns = columnsOf({ rows: params.rows, known: params.columns });
    const preview = boundedPreview({
      rows: params.rows.slice(0, params.previewRows),
      columns,
      maxCellChars: this.limits.maxCellChars,
      maxChars: this.limits.maxPreviewChars,
    });
    return {
      dataset: params.id,
      description: params.description,
      rowCount: params.rowCount,
      columns: inferColumns({ rows: params.rows, columns }),
      preview: preview.rows,
      ...(preview.truncated && { previewTruncated: true as const }),
    };
  }

  private previewRowCount(requested: number | undefined): number {
    const n = requested ?? this.limits.previewRows;
    return Math.max(0, Math.min(Math.floor(n), this.limits.maxPreviewRows));
  }

  private async parquetBytes(params: {
    executor: DuckDBExecutor;
    rows: ReadonlyArray<Row>;
  }): Promise<Uint8Array> {
    const table = `__export_${randomBytes(6).toString("hex")}`;
    const file = join(params.executor.tempDirectory, `${table}.parquet`);
    await params.executor.registerTable({ name: table, rows: params.rows });
    try {
      await params.executor.exec(
        `COPY (SELECT * FROM ${quoteSqlIdentifier(table)}) TO ${sqlLiteral(file)} (FORMAT parquet)`,
      );
      return await readFile(file);
    } finally {
      await params.executor
        .exec(`DROP TABLE IF EXISTS ${quoteSqlIdentifier(table)}`)
        .catch(() => {});
      await rm(file, { force: true });
    }
  }
}

/**
 * Handle id for what a tool call derives. Derived from the call id, which
 * the agent engine keeps stable across crash recovery and unique within a
 * conversation, so a re-run call records the same handle again.
 */
function handleId(params: { scope: string; tool: string; callId: string | undefined }): string {
  const seed =
    params.callId === undefined
      ? randomUUID()
      : `${params.scope}\n${params.tool}\n${params.callId}`;
  return HANDLE_PREFIX + createHash("sha256").update(seed).digest("hex").slice(0, 12);
}

function requireExecutor(ctx: OpContext): DuckDBExecutor {
  if (!ctx.executor) throw new Error('This operation needs the "duckdb" engine.');
  return ctx.executor;
}

function unknownDataset(ref: string): string {
  return `Unknown dataset "${ref}". Call list_datasets for the names and handle ids you can use.`;
}

/** Row count without pulling rows into JS: a one-row aggregate. */
async function countRows(frame: DataFrame<Row>): Promise<number> {
  const rows = await frame
    .groupBy()
    .agg({ __rows: exprAgg({ expr: lit(1), agg: "count" }) })
    .collect();
  const n = rows[0]?.["__rows"];
  return typeof n === "number" ? n : 0;
}

function fileFormat(path: string): DataFileFormat | undefined {
  const format = formatFromPath(path);
  return format === "parquet" ||
    format === "csv" ||
    format === "tsv" ||
    format === "json" ||
    format === "jsonl"
    ? format
    : undefined;
}

async function readFileRows(params: { path: string; format: DataFileFormat }): Promise<Row[]> {
  switch (params.format) {
    case "csv":
      return CsvFile<Row>(params.path).load();
    case "tsv":
      return CsvFile<Row>(params.path, { delimiter: "\t" }).load();
    case "parquet":
      return ParquetFile<Row>(params.path).load();
    case "json": {
      const rows: unknown = await JsonFile<Row>(params.path).load();
      if (!Array.isArray(rows))
        throw new Error(`${params.path} does not hold a JSON array of rows.`);
      return rows.filter(isRow);
    }
    case "jsonl": {
      const text = await readFile(params.path, "utf8");
      const rows: Row[] = [];
      for (const line of text.split("\n")) {
        if (line.trim() === "") continue;
        const value: unknown = JSON.parse(line);
        if (isRow(value)) rows.push(value);
      }
      return rows;
    }
  }
}

function isRow(value: unknown): value is Row {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function oneLine(text: string, max: number): string {
  const flat = text.replace(/\s+/g, " ").trim();
  return flat.length > max ? `${flat.slice(0, max)}…` : flat;
}
