// ---------------------------------------------------------------------------
// DuckDBExecutor — compiles DataFrame logical plans to SQL, executes via DuckDB
//
// ## When to use DuckDB vs ArrayExecutor
//
// DuckDB has a fixed overhead per query: data must be loaded from JS into
// DuckDB's columnar format (~65ms for 100K rows via JSON serialization).
// Once loaded, DuckDB's vectorized engine is significantly faster for
// analytical operations.
//
// Benchmarks (1M rows, Apple M2 Max):
//
//   Operation          DuckDB (warm)    Array         Winner
//   ─────────────────  ──────────────   ──────────    ──────
//   groupBy+sum+avg    4.0ms            11.5ms        DuckDB (3x)
//   sort+limit 10      1.4ms            215ms         DuckDB (154x)
//   distinct            3.5ms            6.7ms         DuckDB (2x)
//   filter (return 50%) 190ms            9.1ms         Array (21x)
//
// Rule of thumb:
//   - DuckDB wins on operations that REDUCE data (groupBy, sort+limit, distinct)
//   - Array wins on operations that RETURN most rows (filter, map)
//   - DuckDB wins more as data size grows (columnar scales better)
//   - "Load once, query many" pattern: DuckDB is 12x faster at 1M rows
//
// ## Table caching
//
// Source data is cached in DuckDB tables by identity (WeakRef to source array).
// First query pays the load cost; subsequent queries on the same source skip it.
// This makes the "load once, query many" pattern automatic:
//
//   const executor = new DuckDBExecutor();
//   const df = DataFrame.fromArray(bigData).withExecutor(executor);
//
//   await df.groupBy("region").agg({ revenue: "sum" }).collect();  // loads data
//   await df.sort("revenue", "desc").limit(10).collect();           // cached, fast
//   await df.distinct().collect();                                   // cached, fast
//
// ---------------------------------------------------------------------------

import type { Database as DuckDBDatabase } from "duckdb-async";
import { writeFileSync, unlinkSync, mkdtempSync } from "fs";
import { join } from "path";
import { tmpdir } from "os";
import type { DataFrameExecutor, ExecutionCost, LogicalPlan, AggFn, WindowFn } from "@promin/data";
import { ArrayExecutor, DataFrame } from "@promin/data";
import { isCompilable, astToSql, quoteSqlIdentifier, sqlLiteral } from "@promin/data";
import {
  rowsToArrow,
  ensureArrowExtension,
  releaseArrowSlot,
  resetArrowState,
} from "./arrow-bridge.ts";

/**
 * DuckDB-backed DataFrame executor. Compiles logical plans to SQL and
 * executes via an in-memory DuckDB instance.
 *
 * Source data is cached — the first query on a dataset loads it into DuckDB,
 * subsequent queries reuse the cached table. Best for analytical workloads
 * (groupBy, sort, join, window) on 10K+ rows.
 *
 * @example
 * ```ts
 * const executor = new DuckDBExecutor();
 * const df = DataFrame.fromArray(data).withExecutor(executor);
 *
 * // First query loads data into DuckDB (~65ms for 100K rows)
 * await df.groupBy("region").agg({ revenue: "sum" }).collect();
 *
 * // Subsequent queries are fast (data already in DuckDB)
 * await df.sort("revenue", "desc").limit(10).collect(); // ~1.4ms
 * ```
 */
export interface DuckDBExecutorConfig {
  /**
   * Control Arrow IPC usage for data transfer.
   * - `"auto"` — try to load arrow extension, fall back to JSON (default)
   * - `true` — require Arrow, throw if extension unavailable
   * - `false` — disable Arrow, always use JSON (for debugging or compatibility)
   */
  arrow?: "auto" | boolean;
}

export class DuckDBExecutor implements DataFrameExecutor {
  private db: DuckDBDatabase | null = null;
  private tmpDir: string;
  private sourceCache = new Map<number, { ref: WeakRef<unknown[]>; tableName: string }>();
  private cacheCounter = 0;
  private readonly arrowConfig: "auto" | boolean;

  /**
   * Registry of hint → SQL expression builder.
   * When a SourcePlan has a `hint` like `"csv:/path/to/file.csv"`,
   * the executor splits on `:` to get the format and path, then
   * looks up the format in this registry.
   */
  private loaders = new Map<string, (path: string) => string>();

  constructor(config?: DuckDBExecutorConfig) {
    this.arrowConfig = config?.arrow ?? "auto";
    this.tmpDir = mkdtempSync(join(tmpdir(), "duckdb-df-"));

    // Built-in loaders for common formats
    this.registerLoader("csv", (path) => `read_csv_auto(${sqlLiteral(path)})`);
    this.registerLoader("parquet", (path) => `read_parquet(${sqlLiteral(path)})`);
    this.registerLoader("json", (path) => `read_json_auto(${sqlLiteral(path)})`);

    // Auto-close on process exit to avoid NAPI segfault
    if (typeof process !== "undefined") {
      process.on("exit", () => {
        if (this.db) {
          try {
            // Access underlying sync close — duckdb-async wraps the sync duckdb driver
            (this.db as any).db?.close?.();
          } catch {
            /* ignore */
          }
          this.db = null;
        }
      });
    }
  }

  /**
   * Register a native loader for a source hint format.
   * The loader receives the path and returns a DuckDB SQL expression.
   *
   * @example
   * ```ts
   * executor.registerLoader("ndjson", (path) => `read_ndjson_auto('${path}')`);
   * executor.registerLoader("excel", (path) => `st_read('${path}')`);
   * ```
   */
  registerLoader(format: string, toSql: (path: string) => string): this {
    this.loaders.set(format, toSql);
    return this;
  }

  private arrowAvailable = false;

  private async getDb(): Promise<DuckDBDatabase> {
    if (!this.db) {
      let Database: typeof import("duckdb-async").Database;
      try {
        ({ Database } = await import("duckdb-async"));
      } catch (error) {
        const detail = error instanceof Error ? ` ${error.message}` : "";
        throw new Error(
          `DuckDB's native binary could not be loaded.${detail} Install dependencies with DuckDB's install script enabled (for Bun, run "bun install --force"; if your project sets trustedDependencies, include "duckdb"), then retry.`,
          { cause: error },
        );
      }

      try {
        this.db = await Database.create(":memory:");
      } catch (error) {
        const detail = error instanceof Error ? ` ${error.message}` : "";
        throw new Error(
          `DuckDB could not start its native database.${detail} Check that the DuckDB binary matches your operating system, architecture, and Node ABI, then reinstall dependencies with DuckDB's install script enabled.`,
          { cause: error },
        );
      }

      if (this.arrowConfig === false) {
        this.arrowAvailable = false;
      } else if (this.arrowConfig === true) {
        // Required — throw if unavailable
        await ensureArrowExtension(this.db);
        this.arrowAvailable = true;
      } else {
        // "auto" — try, fall back silently
        try {
          await ensureArrowExtension(this.db);
          this.arrowAvailable = true;
        } catch {
          resetArrowState();
          this.arrowAvailable = false;
        }
      }
    }
    return this.db;
  }

  /** Close the DuckDB connection. Call this before process exit to avoid NAPI crash. */
  async close(): Promise<void> {
    if (this.db) {
      try {
        await this.db.close();
      } catch {
        // Ignore close errors — DuckDB NAPI cleanup can segfault
      }
      this.db = null;
      if (this.arrowAvailable) {
        this.arrowAvailable = false;
        releaseArrowSlot();
      }
      this.sourceCache.clear();
    }
  }

  async execute<T>(plan: LogicalPlan): Promise<T[]> {
    if (needsArraySemantics(plan)) return new ArrayExecutor().execute<T>(plan);
    const db = await this.getDb();
    const ctx = new CompilationContext(
      db,
      this.tmpDir,
      this.sourceCache,
      this.cacheCounter,
      this.loaders,
      this.arrowAvailable,
    );

    try {
      const sql = await ctx.compile(plan);
      this.cacheCounter = ctx.getCacheCounter();
      // NOTE: We use db.all() for output instead of arrowIPCAll() because
      // arrowIPCAll causes NAPI segfaults during cleanup in Bun runtime.
      // Arrow IPC is used only for INPUT (register_buffer) where it's stable.
      const rows = await db.all(sql);
      return convertBigInts(rows) as T[];
    } finally {
      await ctx.cleanupTempTables();
    }
  }

  /**
   * Load a CSV file directly into DuckDB — no JS serialization overhead.
   * DuckDB reads and parses the file natively (much faster than JS CSV parsing).
   *
   * @example
   * ```ts
   * const executor = new DuckDBExecutor();
   * const df = await executor.fromCsv<SalesRow>("data/sales.csv");
   * await df.groupBy("region").agg({ revenue: "sum" }).collect();
   * ```
   */
  async fromCsv<T>(
    path: string,
    params?: { delimiter?: string; header?: boolean },
  ): Promise<import("@promin/data").DataFrame<T>> {
    const db = await this.getDb();
    const tableName = `_file${this.cacheCounter++}`;
    const opts: string[] = [];
    if (params?.delimiter) opts.push(`delim=${sqlLiteral(params.delimiter)}`);
    if (params?.header === false) opts.push("header=false");
    const optsStr = opts.length > 0 ? `, ${opts.join(", ")}` : "";
    await db.run(
      `CREATE TABLE "${tableName}" AS SELECT * FROM read_csv_auto(${sqlLiteral(path)}${optsStr})`,
    );

    // Create a DataFrame with a sentinel source that the compiler recognizes
    const { DataFrame } = await import("@promin/data");
    return DataFrame._fromPlan<T>(
      { _tag: "Source", data: [], _duckdbTable: tableName } as any,
      this,
    );
  }

  /**
   * Load a Parquet file directly into DuckDB — zero-copy columnar read.
   * This is the fastest path: no serialization, no JS parsing.
   *
   * @example
   * ```ts
   * const executor = new DuckDBExecutor();
   * const df = await executor.fromParquet<LogRow>("logs/2024-01.parquet");
   * await df.filter(r => r.level === "error").collect();
   * ```
   */
  async fromParquet<T>(path: string): Promise<import("@promin/data").DataFrame<T>> {
    const db = await this.getDb();
    const tableName = `_file${this.cacheCounter++}`;
    await db.run(`CREATE TABLE "${tableName}" AS SELECT * FROM read_parquet(${sqlLiteral(path)})`);

    const { DataFrame } = await import("@promin/data");
    return DataFrame._fromPlan<T>(
      { _tag: "Source", data: [], _duckdbTable: tableName } as any,
      this,
    );
  }

  /**
   * Load a JSON file directly into DuckDB.
   *
   * @example
   * ```ts
   * const df = await executor.fromJson<Event>("events.json");
   * ```
   */
  async fromJson<T>(path: string): Promise<import("@promin/data").DataFrame<T>> {
    const db = await this.getDb();
    const tableName = `_file${this.cacheCounter++}`;
    await db.run(
      `CREATE TABLE "${tableName}" AS SELECT * FROM read_json_auto(${sqlLiteral(path)})`,
    );

    const { DataFrame } = await import("@promin/data");
    return DataFrame._fromPlan<T>(
      { _tag: "Source", data: [], _duckdbTable: tableName } as any,
      this,
    );
  }

  /**
   * Execute raw SQL against the DuckDB instance.
   * Useful for complex queries, CTEs, or operations not expressible via DataFrame API.
   *
   * @example
   * ```ts
   * const executor = new DuckDBExecutor();
   * await executor.fromCsv("sales.csv");
   * const df = await executor.sql<Result>("SELECT region, SUM(revenue) FROM _file0 GROUP BY region");
   * ```
   */
  async sql<T>(query: string): Promise<import("@promin/data").DataFrame<T>> {
    const db = await this.getDb();
    const tableName = `_sql${this.cacheCounter++}`;
    await db.run(`CREATE TABLE "${tableName}" AS ${query}`);

    const { DataFrame } = await import("@promin/data");
    return DataFrame._fromPlan<T>(
      { _tag: "Source", data: [], _duckdbTable: tableName } as any,
      this,
    );
  }

  /**
   * Execute raw SQL against named DataFrames.
   * Each entry in `tables` is registered as a temp table that can be
   * referenced by name in the SQL query. Tables are cleaned up after execution.
   *
   * @example
   * ```ts
   * const executor = new DuckDBExecutor();
   * const users = DataFrame.fromArray([{ id: 1, name: "Alice" }]);
   * const orders = DataFrame.fromArray([{ user_id: 1, amount: 100 }]);
   *
   * const rows = await executor.executeSql<{ name: string; total: number }>(
   *   `SELECT u.name, SUM(o.amount) as total
   *    FROM users u JOIN orders o ON u.id = o.user_id
   *    GROUP BY u.name`,
   *   { users, orders },
   * );
   * ```
   */
  async executeSql<T>(
    sql: string,
    tables: Record<string, import("@promin/data").DataFrame<any>>,
  ): Promise<T[]> {
    const db = await this.getDb();
    const registeredTables: string[] = [];
    const arrowBufferNames: string[] = [];
    const tempFiles: string[] = [];

    try {
      // Register each DataFrame as a named temp table
      for (const [name, dataframe] of Object.entries(tables)) {
        const rows = await dataframe.collect();
        const loaded = await this.loadRows({ db, name, rows: rows as Record<string, unknown>[] });
        registeredTables.push(name);
        if (loaded.arrowBuffer) arrowBufferNames.push(loaded.arrowBuffer);
        if (loaded.file) tempFiles.push(loaded.file);
      }

      // Execute the user's SQL
      const result = await db.all(sql);
      return convertBigInts(result) as T[];
    } finally {
      // Clean up temp tables, arrow buffers, and files
      for (const name of registeredTables) {
        try {
          await db.run(`DROP TABLE IF EXISTS ${quoteSqlIdentifier(name)}`);
        } catch {
          /* ignore */
        }
      }
      for (const name of arrowBufferNames) {
        try {
          await db.unregister_buffer(name);
        } catch {
          /* ignore */
        }
      }
      for (const file of tempFiles) {
        try {
          unlinkSync(file);
        } catch {
          /* ignore */
        }
      }
    }
  }

  /**
   * Run one or more statements that return nothing (DDL, `SET`, `ATTACH`)
   * on this executor's database. The SQL runs as given: never pass text
   * that came from an untrusted caller.
   */
  async exec(sql: string): Promise<void> {
    const db = await this.getDb();
    await db.exec(sql);
  }

  /**
   * Run one statement and return its rows, with DuckDB integers converted
   * to numbers. `params` bind to `?` placeholders in order.
   */
  async query<T = Record<string, unknown>>(params: {
    sql: string;
    params?: ReadonlyArray<unknown>;
  }): Promise<T[]> {
    const db = await this.getDb();
    const rows = await db.all(params.sql, ...(params.params ?? []));
    return convertBigInts(rows) as T[];
  }

  /**
   * A DataFrame over a table or view that already exists in this
   * executor's database (created with `exec`, `registerTable` or an
   * attached database). Nothing is copied: plans built on it compile to
   * SQL that reads the table in place.
   *
   * @example
   * ```ts
   * await executor.exec(`CREATE VIEW sales AS SELECT * FROM read_parquet('sales.parquet')`);
   * const top = await executor.table("sales").sort("amount", "desc").limit(5).collect();
   * ```
   */
  table<T = Record<string, unknown>>(name: string): DataFrame<T> {
    const source: Extract<LogicalPlan, { _tag: "Source" }> & { readonly _duckdbTable: string } = {
      _tag: "Source",
      data: [],
      _duckdbTable: name,
    };
    return DataFrame._fromPlan<T>(source, this);
  }

  /**
   * Load rows into a temporary table named `name`, replacing one of that
   * name. Uses Arrow IPC when available, a JSON file in
   * `tempDirectory` otherwise.
   */
  async registerTable(params: {
    name: string;
    rows: ReadonlyArray<Record<string, unknown>>;
  }): Promise<void> {
    const db = await this.getDb();
    await db.run(`DROP TABLE IF EXISTS ${quoteSqlIdentifier(params.name)}`);
    const loaded = await this.loadRows({ db, name: params.name, rows: params.rows });
    if (loaded.arrowBuffer) await db.unregister_buffer(loaded.arrowBuffer);
    if (loaded.file) {
      try {
        unlinkSync(loaded.file);
      } catch {
        /* ignore */
      }
    }
  }

  /**
   * Directory this executor writes intermediate JSON files to (when Arrow
   * is unavailable). A host that disables DuckDB's external access must
   * keep it in `allowed_directories`.
   */
  get tempDirectory(): string {
    return this.tmpDir;
  }

  private async loadRows(params: {
    db: DuckDBDatabase;
    name: string;
    rows: ReadonlyArray<Record<string, unknown>>;
  }): Promise<{ arrowBuffer?: string; file?: string }> {
    const { db, name, rows } = params;
    const table = quoteSqlIdentifier(name);
    if (rows.length === 0) {
      await db.run(`CREATE TEMP TABLE ${table} AS SELECT 1 WHERE FALSE`);
      return {};
    }
    if (this.arrowAvailable) {
      try {
        const buffers = rowsToArrow(rows as Record<string, unknown>[]);
        const bufferName = `_arrowbuf_${this.cacheCounter++}`;
        await db.register_buffer(bufferName, buffers, true);
        await db.run(`CREATE TEMP TABLE ${table} AS SELECT * FROM "${bufferName}"`);
        return { arrowBuffer: bufferName };
      } catch {
        // Fall through to JSON path
      }
    }
    const filePath = join(this.tmpDir, `_sql_${this.cacheCounter++}.json`);
    writeFileSync(filePath, JSON.stringify(rows));
    await db.run(
      `CREATE TEMP TABLE ${table} AS SELECT * FROM read_json_auto(${sqlLiteral(filePath)})`,
    );
    return { file: filePath };
  }

  supports(_plan: LogicalPlan): boolean {
    return true;
  }

  estimateCost(plan: LogicalPlan): ExecutionCost {
    const rows = estimateRows(plan);
    return { ms: 5 + rows * 0.0001, memory: rows * 100 };
  }
}

// ---------------------------------------------------------------------------
// BigInt → Number conversion (DuckDB returns BigInt for integers)
// ---------------------------------------------------------------------------

function convertBigInts(rows: any[]): any[] {
  return rows.map((row) => {
    const converted: any = {};
    for (const [key, value] of Object.entries(row)) {
      converted[key] = typeof value === "bigint" ? Number(value) : value;
    }
    return converted;
  });
}

// ---------------------------------------------------------------------------
// SQL compilation context
// ---------------------------------------------------------------------------

type SourceCache = Map<number, { ref: WeakRef<unknown[]>; tableName: string }>;

class CompilationContext {
  /** Temp tables created during this execution (cleaned up after). */
  private tempTables: string[] = [];
  private arrowBufferNames: string[] = [];
  private files: string[] = [];
  private tempCounter = 0;
  private cacheCounter: number;

  constructor(
    private db: DuckDBDatabase,
    private tmpDir: string,
    private sourceCache: SourceCache,
    cacheCounter: number,
    private loaders: Map<string, (path: string) => string>,
    private arrowAvailable: boolean,
  ) {
    this.cacheCounter = cacheCounter;
  }

  getCacheCounter(): number {
    return this.cacheCounter;
  }

  private nextTempTable(): string {
    const name = `_tmp${this.tempCounter++}`;
    this.tempTables.push(name);
    return name;
  }

  async cleanupTempTables(): Promise<void> {
    for (const file of this.files) {
      try {
        unlinkSync(file);
      } catch {
        // ignore
      }
    }
    // Only clean up temp tables, NOT cached source tables
    for (const table of this.tempTables) {
      try {
        await this.db.run(`DROP TABLE IF EXISTS "${table}"`);
      } catch {
        // ignore
      }
    }
    for (const name of this.arrowBufferNames) {
      try {
        await this.db.unregister_buffer(name);
      } catch {
        // ignore
      }
    }
  }

  /**
   * Register source data in DuckDB with caching.
   * If the same array (by identity) was already loaded, reuse the cached table.
   */
  async registerSource(data: unknown[]): Promise<string> {
    // Check cache — look for a live WeakRef pointing to the same array
    for (const [id, entry] of this.sourceCache) {
      const cached = entry.ref.deref();
      if (cached === data) {
        return entry.tableName;
      }
      // Clean up dead refs
      if (!cached) {
        try {
          await this.db.run(`DROP TABLE IF EXISTS "${entry.tableName}"`);
        } catch {
          // ignore
        }
        this.sourceCache.delete(id);
      }
    }

    // Not cached — load into DuckDB
    if (data.length === 0) {
      const name = `_src${this.cacheCounter++}`;
      await this.db.run(`CREATE TABLE "${name}" AS SELECT 1 WHERE FALSE`);
      this.sourceCache.set(this.cacheCounter, { ref: new WeakRef(data), tableName: name });
      return name;
    }

    const name = `_src${this.cacheCounter++}`;
    let loaded = false;

    if (this.arrowAvailable) {
      try {
        const buffers = rowsToArrow(data as Record<string, unknown>[]);
        const bufferName = `_arrowsrc_${name}`;
        await this.db.register_buffer(bufferName, buffers, true);
        await this.db.run(`CREATE TABLE "${name}" AS SELECT * FROM "${bufferName}"`);
        await this.db.unregister_buffer(bufferName);
        loaded = true;
      } catch {
        // Fall through to JSON path
      }
    }

    if (!loaded) {
      const filePath = join(this.tmpDir, `${name}.json`);
      writeFileSync(filePath, JSON.stringify(data));
      this.files.push(filePath);
      await this.db.run(`CREATE TABLE "${name}" AS SELECT * FROM read_json_auto('${filePath}')`);
    }

    this.sourceCache.set(this.cacheCounter, { ref: new WeakRef(data), tableName: name });
    return name;
  }

  /** Register intermediate data as a temp table (not cached). */
  async registerTemp(data: unknown[]): Promise<string> {
    if (data.length === 0) {
      const name = this.nextTempTable();
      await this.db.run(`CREATE TEMP TABLE "${name}" AS SELECT 1 WHERE FALSE`);
      return name;
    }

    const name = this.nextTempTable();
    let loaded = false;

    if (this.arrowAvailable) {
      try {
        const buffers = rowsToArrow(data as Record<string, unknown>[]);
        const bufferName = `_arrowtmp_${name}`;
        await this.db.register_buffer(bufferName, buffers, true);
        await this.db.run(`CREATE TEMP TABLE "${name}" AS SELECT * FROM "${bufferName}"`);
        await this.db.unregister_buffer(bufferName);
        loaded = true;
      } catch {
        // Fall through to JSON path
      }
    }

    if (!loaded) {
      const filePath = join(this.tmpDir, `${name}.json`);
      writeFileSync(filePath, JSON.stringify(data));
      this.files.push(filePath);
      await this.db.run(
        `CREATE TEMP TABLE "${name}" AS SELECT * FROM read_json_auto('${filePath}')`,
      );
    }

    return name;
  }

  async compile(plan: LogicalPlan): Promise<string> {
    switch (plan._tag) {
      case "Source": {
        // Check if pre-loaded from executor.fromCsv/fromParquet/fromJson
        const preloaded = (plan as any)._duckdbTable as string | undefined;
        if (preloaded) {
          return `SELECT * FROM ${quoteTableName(preloaded)}`;
        }

        // Check if source has a hint — look up registered native loader
        if (plan.hint) {
          const colonIdx = plan.hint.indexOf(":");
          if (colonIdx > 0) {
            const format = plan.hint.slice(0, colonIdx);
            const path = plan.hint.slice(colonIdx + 1);
            const toSql = this.loaders.get(format);
            if (toSql) {
              const tableName = `_file${this.tempCounter++}`;
              await this.db.run(`CREATE TABLE "${tableName}" AS SELECT * FROM ${toSql(path)}`);
              this.tempTables.push(tableName);
              return `SELECT * FROM "${tableName}"`;
            }
          }
        }

        // Check if source has an async loader (file-backed Frameable)
        if (plan.load && plan.data.length === 0) {
          const data = await plan.load();
          const table = await this.registerSource(data);
          return `SELECT * FROM "${table}"`;
        }

        // Otherwise, load JS array data with caching
        const table = await this.registerSource(plan.data);
        return `SELECT * FROM "${table}"`;
      }

      case "Filter": {
        const input = await this.compile(plan.input);
        // If we have a compilable AST, generate SQL WHERE instead of JS fallback
        if (plan.expr && isCompilable(plan.expr)) {
          return `SELECT * FROM (${input}) WHERE ${astToSql(plan.expr)}`;
        }
        return this.applyJsFilter(input, plan.fn);
      }

      case "Map": {
        const input = await this.compile(plan.input);
        return this.applyJsMap(input, plan.fn);
      }

      case "Select": {
        const input = await this.compile(plan.input);
        const cols = plan.columns.map(quoteSqlIdentifier).join(", ");
        return `SELECT ${cols} FROM (${input})`;
      }

      case "Drop": {
        const input = await this.compile(plan.input);
        return `SELECT * EXCLUDE (${plan.columns.map(quoteSqlIdentifier).join(", ")}) FROM (${input})`;
      }

      case "Rename": {
        const input = await this.compile(plan.input);
        const renames = Object.entries(plan.mapping)
          .map(([from, to]) => `${quoteSqlIdentifier(from)} AS ${quoteSqlIdentifier(to)}`)
          .join(", ");
        return `SELECT * REPLACE (${renames}) FROM (${input})`;
      }

      case "WithColumn": {
        const input = await this.compile(plan.input);
        if (plan.expr && isCompilable(plan.expr)) {
          return `SELECT *, ${astToSql(plan.expr)} AS ${quoteSqlIdentifier(plan.name)} FROM (${input})`;
        }
        return this.applyJsWithColumn(input, plan.name, plan.fn);
      }

      case "Sort": {
        const input = await this.compile(plan.input);
        const keys = Array.isArray(plan.by) ? plan.by : [{ column: plan.by, order: plan.order }];
        const orderBy = keys
          .map((k) => `${quoteSqlIdentifier(k.column)} ${k.order === "desc" ? "DESC" : "ASC"}`)
          .join(", ");
        return `SELECT * FROM (${input}) ORDER BY ${orderBy}`;
      }

      case "Limit": {
        const input = await this.compile(plan.input);
        return `SELECT * FROM (${input}) LIMIT ${plan.n}`;
      }

      case "Offset": {
        const input = await this.compile(plan.input);
        return `SELECT * FROM (${input}) OFFSET ${plan.n}`;
      }

      case "Slice": {
        const input = await this.compile(plan.input);
        const limit = plan.end !== undefined ? plan.end - plan.start : "ALL";
        return `SELECT * FROM (${input}) LIMIT ${limit} OFFSET ${plan.start}`;
      }

      case "Distinct": {
        const input = await this.compile(plan.input);
        if (plan.by) {
          return `SELECT * FROM (SELECT *, ROW_NUMBER() OVER (PARTITION BY ${quoteSqlIdentifier(plan.by)} ORDER BY ROWID) as _rn FROM (${input})) WHERE _rn = 1`;
        }
        return `SELECT DISTINCT * FROM (${input})`;
      }

      case "GroupBy": {
        const input = await this.compile(plan.input);
        const groupCols = plan.columns.map(quoteSqlIdentifier).join(", ");
        const aggExprs = Object.entries(plan.aggs)
          .map(([col, fn]) => `${aggFnToExpr(fn, col)} AS ${quoteSqlIdentifier(col)}`)
          .join(", ");
        // No group columns: one row aggregating the whole input.
        if (plan.columns.length === 0) return `SELECT ${aggExprs} FROM (${input})`;
        return `SELECT ${groupCols}, ${aggExprs} FROM (${input}) GROUP BY ${groupCols}`;
      }

      case "Join": {
        const left = await this.compile(plan.left);
        const right = await this.compile(plan.right);

        const on = Array.isArray(plan.on) ? plan.on : [plan.on];
        if (plan.type === "semi" || plan.type === "anti") {
          const match = on
            .map((c) => `__right.${quoteSqlIdentifier(c)} = __left.${quoteSqlIdentifier(c)}`)
            .join(" AND ");
          const exists = `EXISTS (SELECT 1 FROM (${right}) AS __right WHERE ${match})`;
          return `SELECT __left.* FROM (${left}) AS __left WHERE ${plan.type === "anti" ? "NOT " : ""}${exists}`;
        }

        const joinType = joinTypeToSql(plan.type);
        return `SELECT * FROM (${left}) AS __left ${joinType} (${right}) AS __right USING (${on.map(quoteSqlIdentifier).join(", ")})`;
      }

      case "Window": {
        const input = await this.compile(plan.input);
        const partitionClause = plan.partitionBy
          ? `PARTITION BY ${quoteSqlIdentifier(plan.partitionBy)}`
          : "";
        const orderClause = `ORDER BY ${quoteSqlIdentifier(plan.orderBy)}`;
        const windowFn = windowFnToSql(plan.fn, plan.orderBy, plan.args);
        const frame = ["sum", "avg", "min", "max", "running_total", "first", "last"].includes(
          plan.fn,
        )
          ? " ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW"
          : "";
        return `SELECT *, ${windowFn} OVER (${partitionClause} ${orderClause}${frame}) AS ${quoteSqlIdentifier(plan.name)} FROM (${input})`;
      }

      case "Concat": {
        const queries = await Promise.all(plan.inputs.map((input) => this.compile(input)));
        return queries.join(" UNION ALL ");
      }

      case "Union": {
        const left = await this.compile(plan.left);
        const right = await this.compile(plan.right);
        return `${left} UNION ${right}`;
      }

      case "Reverse": {
        const input = await this.compile(plan.input);
        return `SELECT * EXCLUDE (_rn) FROM (SELECT *, ROW_NUMBER() OVER () AS _rn FROM (${input})) ORDER BY _rn DESC`;
      }

      case "Pivot":
      case "Unpivot":
      case "Explode":
      case "Rolling":
      case "Cumulative":
      case "FillNull": {
        // Fallback to ArrayExecutor for operations that don't compile to SQL
        const { ArrayExecutor } = await import("@promin/data");
        const rows = await new ArrayExecutor().execute(plan);
        const table = await this.registerTemp(rows);
        return `SELECT * FROM "${table}"`;
      }
    }
  }

  // -------------------------------------------------------------------------
  // JS function fallbacks
  // -------------------------------------------------------------------------

  private async applyJsFilter(inputSql: string, fn: (row: any) => boolean): Promise<string> {
    const rows = await this.db.all(inputSql);
    const filtered = convertBigInts(rows).filter(fn);
    const table = await this.registerTemp(filtered);
    return `SELECT * FROM "${table}"`;
  }

  private async applyJsMap(inputSql: string, fn: (row: any) => any): Promise<string> {
    const rows = await this.db.all(inputSql);
    const mapped = convertBigInts(rows).map(fn);
    const table = await this.registerTemp(mapped);
    return `SELECT * FROM "${table}"`;
  }

  private async applyJsWithColumn(
    inputSql: string,
    name: string,
    fn: (row: any) => any,
  ): Promise<string> {
    const rows = await this.db.all(inputSql);
    const result = convertBigInts(rows).map((row) => ({ ...row, [name]: fn(row) }));
    const table = await this.registerTemp(result);
    return `SELECT * FROM "${table}"`;
  }
}

// ---------------------------------------------------------------------------
// SQL helpers
// ---------------------------------------------------------------------------

/**
 * Plain JS rows have no schema when empty. A callback over those rows can
 * also distinguish a missing property from SQL NULL. Keep these unary plans
 * in JS instead of round-tripping them through a temporary SQL table.
 */
function needsArraySemantics(plan: LogicalPlan): boolean {
  let current = plan;
  let callback = false;
  while ("input" in current) {
    if (
      current._tag === "Map" ||
      ((current._tag === "Filter" || current._tag === "WithColumn") && !current.expr)
    ) {
      callback = true;
    }
    current = current.input;
  }
  return (
    current._tag === "Source" &&
    !current.hint &&
    !current.load &&
    !current.stream &&
    !("_duckdbTable" in current) &&
    (current.data.length === 0 || callback)
  );
}

/** Build a full SQL aggregate expression like `SUM("col")` or `COUNT(DISTINCT "col")`. */
function aggFnToExpr(fn: AggFn, col: string): string {
  if (typeof fn === "object" && fn._tag === "expr") {
    if (!isCompilable(fn.expr.ast) || (fn.filter && !isCompilable(fn.filter.ast))) {
      throw new Error(`Aggregate "${col}" uses an expression that cannot be compiled to SQL`);
    }
    const inner = aggregateSql({ fn: fn.agg, column: astToSql(fn.expr.ast) });
    const filtered = fn.filter ? `${inner} FILTER (WHERE ${astToSql(fn.filter.ast)})` : inner;
    return fn.agg === "sum" ? `COALESCE(${filtered}, 0)` : filtered;
  }
  const sql = aggregateSql({ fn, column: quoteSqlIdentifier(col) });
  return fn === "sum" ? `COALESCE(${sql}, 0)` : sql;
}

function aggregateSql(params: { fn: AggFn; column: string }): string {
  const { fn, column: c } = params;
  if (typeof fn === "object") {
    throw new Error("Custom aggregation functions are not supported in DuckDB executor");
  }
  switch (fn) {
    case "sum":
      return `SUM(${c})`;
    case "count":
      return `COUNT(${c})`;
    case "avg":
      return `AVG(${c})`;
    case "min":
      return `MIN(${c})`;
    case "max":
      return `MAX(${c})`;
    case "first":
      return `FIRST(${c})`;
    case "last":
      return `LAST(${c})`;
    case "collect":
      return `LIST(${c})`;
    case "median":
      return `MEDIAN(${c})`;
    case "stddev":
      return `STDDEV_SAMP(${c})`;
    case "variance":
      return `VAR_SAMP(${c})`;
    case "mode":
      return `MODE(${c})`;
    case "countDistinct":
      return `COUNT(DISTINCT ${c})`;
  }
}

function joinTypeToSql(type: string): string {
  switch (type) {
    case "inner":
      return "INNER JOIN";
    case "left":
      return "LEFT JOIN";
    case "right":
      return "RIGHT JOIN";
    case "full":
      return "FULL OUTER JOIN";
    default:
      return "INNER JOIN";
  }
}

function windowFnToSql(
  fn: WindowFn,
  column: string,
  args?: { offset?: number; n?: number; default?: unknown },
): string {
  const c = quoteSqlIdentifier(column);
  switch (fn) {
    case "row_number":
      return "ROW_NUMBER()";
    case "rank":
      return "RANK()";
    case "dense_rank":
      return "DENSE_RANK()";
    case "lag":
      return `LAG(${c}, ${args?.offset ?? 1}, ${sqlLiteral(args?.default ?? null)})`;
    case "lead":
      return `LEAD(${c}, ${args?.offset ?? 1}, ${sqlLiteral(args?.default ?? null)})`;
    case "sum":
    case "running_total":
      return `SUM(${c})`;
    case "avg":
      return `AVG(${c})`;
    case "min":
      return `MIN(${c})`;
    case "max":
      return `MAX(${c})`;
    case "first":
      return `FIRST_VALUE(${c})`;
    case "last":
      return `LAST_VALUE(${c})`;
    case "ntile":
      return `NTILE(${args?.n ?? 4})`;
  }
}

function estimateRows(plan: LogicalPlan): number {
  switch (plan._tag) {
    case "Source":
      return plan.data.length;
    case "Filter":
      return estimateRows(plan.input) * 0.5;
    case "Limit":
      return Math.min(plan.n, estimateRows(plan.input));
    case "GroupBy":
      return Math.min(100, estimateRows(plan.input));
    case "Join":
      return estimateRows(plan.left) * estimateRows(plan.right) * 0.1;
    default:
      return "input" in plan ? estimateRows((plan as any).input) : 1000;
  }
}

/**
 * Quote a possibly qualified table name (`orders`, `db.main.orders`) part
 * by part. Names that are not plain dotted identifiers are quoted whole.
 */
function quoteTableName(name: string): string {
  if (/^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*){0,2}$/.test(name)) {
    return name.split(".").map(quoteSqlIdentifier).join(".");
  }
  return quoteSqlIdentifier(name);
}
