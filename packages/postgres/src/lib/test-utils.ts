// ---------------------------------------------------------------------------
// Test utilities — Postgres container for integration tests
// ---------------------------------------------------------------------------

import { describe, beforeAll, afterAll } from "bun:test";
import { GenericContainer, Wait, type StartedTestContainer } from "testcontainers";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import type { DrizzleDb } from "@spilne/perfect-postgres";

const POSTGRES_IMAGE = "postgres:17-alpine";

export interface PostgresContainerConfig {
  /** Docker image. Default `postgres:17-alpine`; extension tests pass e.g. a pgvector image. */
  image?: string;
  user?: string;
  password?: string;
  database?: string;
  startupTimeout?: number;
}

export class PostgresTestContainer {
  private container?: StartedTestContainer;
  private _sql?: ReturnType<typeof postgres>;
  private _db?: DrizzleDb;
  private _url?: string;

  private readonly image: string;
  private readonly user: string;
  private readonly password: string;
  private readonly database: string;
  private readonly startupTimeout: number;

  constructor(config?: PostgresContainerConfig) {
    this.image = config?.image ?? POSTGRES_IMAGE;
    this.user = config?.user ?? "test";
    this.password = config?.password ?? "test";
    this.database = config?.database ?? "test";
    this.startupTimeout = config?.startupTimeout ?? 30_000;
  }

  async start(): Promise<void> {
    this.container = await new GenericContainer(this.image)
      .withExposedPorts(5432)
      .withEnvironment({
        POSTGRES_USER: this.user,
        POSTGRES_PASSWORD: this.password,
        POSTGRES_DB: this.database,
      })
      .withCommand(["postgres", "-c", "fsync=off", "-c", "synchronous_commit=off"])
      .withWaitStrategy(Wait.forLogMessage("database system is ready to accept connections", 2))
      .withStartupTimeout(this.startupTimeout)
      .start();

    const connectionString = `postgres://${this.user}:${this.password}@${this.container.getHost()}:${this.container.getMappedPort(5432)}/${this.database}`;
    this._url = connectionString;
    // Idempotent migrations re-run per suite answer with a NOTICE per object
    // that already exists; printed, they bury the test output (and CI logs).
    this._sql = postgres(connectionString, { onnotice: () => {} });
    this._db = drizzle(this._sql);
  }

  async stop(): Promise<void> {
    await this._sql?.end();
    await this.container?.stop();
    this.container = undefined;
    this._sql = undefined;
    this._db = undefined;
  }

  get db(): DrizzleDb {
    if (!this._db) throw new Error("Container not started. Call start() first.");
    return this._db;
  }

  /** Connection string, for processes the test spawns. */
  get url(): string {
    if (!this._url) throw new Error("Container not started. Call start() first.");
    return this._url;
  }

  get sql(): ReturnType<typeof postgres> {
    if (!this._sql) throw new Error("Container not started. Call start() first.");
    return this._sql;
  }
}

// ---------------------------------------------------------------------------
// postgresDescribe — describe() wrapper with auto container lifecycle
// ---------------------------------------------------------------------------

export interface PostgresDescribeOptions extends PostgresContainerConfig {
  /** Run migrations before tests. Pass a function that receives db. */
  migrate?: (db: DrizzleDb) => Promise<void>;
  /** Container startup timeout. Default: 60_000. */
  timeout?: number;
}

/**
 * Wraps `describe()` with automatic Postgres container lifecycle.
 *
 * Starts a fresh Postgres container in `beforeAll`, runs optional migrations,
 * and tears down in `afterAll`. The callback receives a `PostgresTestContainer`
 * with `.db` and `.sql` accessors.
 *
 * @example
 * ```ts
 * import { postgresDescribe } from "./test-utils.ts";
 * import { migrate } from "./migrate.ts";
 *
 * postgresDescribe("MyFeature", { migrate }, (pg) => {
 *   it("works", async () => {
 *     const result = await pg.db.execute(sql`SELECT 1`);
 *     expect(result).toBeDefined();
 *   });
 * });
 * ```
 */
export function postgresDescribe(
  name: string,
  optionsOrFn: PostgresDescribeOptions | ((pg: PostgresTestContainer) => void),
  maybeFn?: (pg: PostgresTestContainer) => void,
): void {
  const options = typeof optionsOrFn === "function" ? {} : optionsOrFn;
  const fn = typeof optionsOrFn === "function" ? optionsOrFn : maybeFn!;
  const timeout = options.timeout ?? 60_000;

  const pg = new PostgresTestContainer(options);

  describe(name, () => {
    beforeAll(async () => {
      await pg.start();
      if (options.migrate) {
        await options.migrate(pg.db);
      }
    }, timeout);

    afterAll(async () => {
      await pg.stop();
    });

    fn(pg);
  });
}
