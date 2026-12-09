import type { DuckDBExecutor } from "@promin/duckdb";
import { quoteSqlIdentifier, sqlLiteral } from "@promin/data";
import type { WallClock } from "@promin/workflow";

/** File formats a dataset can be read from. */
export type DataFileFormat = "csv" | "tsv" | "parquet" | "json" | "jsonl";

/** A view the sandbox creates over a confined file. */
export interface SandboxFileView {
  readonly name: string;
  /** Real (symlink-resolved) absolute path, already checked against the data root. */
  readonly path: string;
  readonly format: DataFileFormat;
}

/** A view the sandbox creates over a table of a DuckDB database file, attached read-only. */
export interface SandboxTableView {
  readonly name: string;
  /** Real absolute path of the database file, already checked against the data root. */
  readonly database: string;
  readonly table: string;
  readonly schema: string;
}

export interface DuckDbSandboxConfig {
  readonly files: ReadonlyArray<SandboxFileView>;
  readonly tables: ReadonlyArray<SandboxTableView>;
  /** DuckDB `memory_limit`, e.g. `"2GB"`. Default: DuckDB's (80% of RAM). */
  readonly memoryLimit?: string;
  /** DuckDB worker threads. Default: DuckDB's (one per core). */
  readonly threads?: number;
  readonly clock: WallClock;
}

/** An operation that ran past its time limit. */
export class DataToolTimeoutError extends Error {
  override readonly name = "DataToolTimeoutError";
}

interface Generation {
  readonly executor: DuckDBExecutor;
  inflight: number;
  abandoned: boolean;
}

/**
 * The DuckDB database the data tools query. It holds one view per file
 * and DuckDB-table dataset and nothing else; after the views exist it
 * turns off external access (only the dataset files and the executor's
 * own temp directory stay readable) and locks its configuration, so a
 * query cannot read other files, attach databases, load extensions or
 * re-enable any of that.
 *
 * Operations run one at a time. DuckDB's Node binding cannot interrupt a
 * running query, so a time limit is enforced by abandoning the database:
 * the caller gets `DataToolTimeoutError` at once, the next operation
 * opens a fresh database, and the abandoned one is closed when its query
 * finally returns. Bound how much a runaway query can take meanwhile
 * with `memoryLimit` and `threads`.
 */
export class DuckDbSandbox {
  private generation: Promise<Generation> | null = null;
  private active: Generation | null = null;
  private queue: Promise<void> = Promise.resolve();
  private closed = false;

  constructor(private readonly config: DuckDbSandboxConfig) {}

  /**
   * Run `work` against the sandbox executor, after operations queued
   * before it, failing with `DataToolTimeoutError` past `timeoutMs` and
   * with the signal's reason when `signal` aborts.
   */
  run<T>(params: {
    work: (executor: DuckDBExecutor) => Promise<T>;
    timeoutMs: number;
    signal?: AbortSignal;
  }): Promise<T> {
    const result = this.queue.then(() => this.runNow(params));
    this.queue = result.then(
      () => undefined,
      () => undefined,
    );
    return result;
  }

  /** Open the database now, so configuration errors (a missing file) surface early. */
  async open(): Promise<void> {
    await this.current();
  }

  async close(): Promise<void> {
    this.closed = true;
    const generation = this.generation;
    this.generation = null;
    this.active = null;
    if (!generation) return;
    const g = await generation.catch(() => null);
    if (g && g.inflight === 0) await this.retire(g);
    else if (g) g.abandoned = true;
  }

  private async runNow<T>(params: {
    work: (executor: DuckDBExecutor) => Promise<T>;
    timeoutMs: number;
    signal?: AbortSignal;
  }): Promise<T> {
    if (this.closed) throw new Error("The data workspace is closed.");
    params.signal?.throwIfAborted();
    const generation = await this.current();
    // The signal may have aborted while the database was opening: an abort
    // listener added now would never fire, so check before starting work.
    params.signal?.throwIfAborted();
    generation.inflight += 1;
    const running = params.work(generation.executor);
    const settled = running.then(
      () => undefined,
      () => undefined,
    );
    void settled.then(async () => {
      generation.inflight -= 1;
      if (generation.abandoned && generation.inflight === 0) await this.retire(generation);
    });

    let timer: { clear(): void } | undefined;
    let onAbort: (() => void) | undefined;
    const stopped = new Promise<never>((_resolve, reject) => {
      timer = this.config.clock.setTimeout(() => {
        this.abandon(generation);
        reject(
          new DataToolTimeoutError(
            `The operation took longer than ${params.timeoutMs} ms and was stopped. ` +
              "Filter or aggregate to less data, or add a limit.",
          ),
        );
      }, params.timeoutMs);
      onAbort = () => {
        this.abandon(generation);
        reject(params.signal?.reason ?? new Error("Aborted"));
      };
      params.signal?.addEventListener("abort", onAbort, { once: true });
    });
    stopped.catch(() => {});
    try {
      return await Promise.race([running, stopped]);
    } finally {
      timer?.clear();
      if (onAbort) params.signal?.removeEventListener("abort", onAbort);
    }
  }

  private abandon(generation: Generation): void {
    generation.abandoned = true;
    // Later operations open a fresh database; this one closes once idle.
    if (this.active === generation) {
      this.active = null;
      this.generation = null;
    }
  }

  private async retire(generation: Generation): Promise<void> {
    await generation.executor.close().catch(() => {});
  }

  private current(): Promise<Generation> {
    if (!this.generation) {
      const opening = this.openGeneration().then((generation) => {
        this.active = generation;
        return generation;
      });
      this.generation = opening;
      opening.catch(() => {
        if (this.generation === opening) this.generation = null;
      });
    }
    return this.generation;
  }

  private async openGeneration(): Promise<Generation> {
    const { DuckDBExecutor } = await import("@promin/duckdb");
    const executor = new DuckDBExecutor();
    try {
      const statements: string[] = [];
      if (this.config.memoryLimit !== undefined) {
        statements.push(`SET memory_limit = ${sqlLiteral(this.config.memoryLimit)}`);
      }
      if (this.config.threads !== undefined) {
        statements.push(`SET threads = ${Math.max(1, Math.floor(this.config.threads))}`);
      }
      const aliases = new Map<string, string>();
      for (const view of this.config.tables) {
        let alias = aliases.get(view.database);
        if (alias === undefined) {
          alias = `__source_db_${aliases.size}`;
          aliases.set(view.database, alias);
          statements.push(
            `ATTACH ${sqlLiteral(view.database)} AS ${quoteSqlIdentifier(alias)} (READ_ONLY)`,
          );
        }
        statements.push(
          `CREATE VIEW ${quoteSqlIdentifier(view.name)} AS SELECT * FROM ` +
            `${quoteSqlIdentifier(alias)}.${quoteSqlIdentifier(view.schema)}.${quoteSqlIdentifier(view.table)}`,
        );
      }
      for (const view of this.config.files) {
        statements.push(
          `CREATE VIEW ${quoteSqlIdentifier(view.name)} AS SELECT * FROM ${fileReader(view)}`,
        );
      }
      const tempDir = executor.tempDirectory.endsWith("/")
        ? executor.tempDirectory
        : `${executor.tempDirectory}/`;
      statements.push(
        `SET allowed_paths = [${this.config.files.map((f) => sqlLiteral(f.path)).join(", ")}]`,
        `SET allowed_directories = [${sqlLiteral(tempDir)}]`,
        "SET enable_external_access = false",
        "SET lock_configuration = true",
      );
      for (const statement of statements) await executor.exec(statement);
      return { executor, inflight: 0, abandoned: false };
    } catch (err) {
      await executor.close().catch(() => {});
      throw err;
    }
  }
}

function fileReader(view: SandboxFileView): string {
  const path = sqlLiteral(view.path);
  switch (view.format) {
    case "csv":
      return `read_csv_auto(${path})`;
    case "tsv":
      return `read_csv_auto(${path}, delim = '\\t')`;
    case "parquet":
      return `read_parquet(${path})`;
    case "json":
      return `read_json_auto(${path})`;
    case "jsonl":
      return `read_json_auto(${path}, format = 'newline_delimited')`;
  }
}
