// ---------------------------------------------------------------------------
// The storage backends the durability benchmark runs against: in-memory,
// SQLite (a WAL file in a temp dir), and Postgres and Redis in
// testcontainers (Docker required). Each backend hands out fresh storages
// and reports the server version it ran on.
// ---------------------------------------------------------------------------

import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { drizzle } from "drizzle-orm/postgres-js";
import { Redis as IoRedis } from "ioredis";
import postgres from "postgres";
import { GenericContainer, Wait, type StartedTestContainer } from "testcontainers";
import { InMemoryWorkflowStorage, type WorkflowStorage } from "@promin/workflow";
import { migrate, PostgresWorkflowStorage } from "@promin/postgres";
import { RedisWorkflowStorage, type RedisStoreClient } from "@promin/redis";
import { SqliteWorkflowStorage } from "@promin/sqlite";
import type { DrizzleDb } from "@spilne/perfect-postgres";

export type BackendName = "memory" | "sqlite" | "postgres" | "redis";
export const BACKENDS: readonly BackendName[] = ["memory", "sqlite", "postgres", "redis"];

export const POSTGRES_IMAGE = "postgres:17-alpine";
export const REDIS_IMAGE = "redis:7-alpine";

export interface Backend {
  readonly name: BackendName;
  /** Server version string, or the embedded library version. */
  readonly version: string;
  /** Settings that matter for the numbers (durability knobs, pool size). */
  readonly settings: string;
  /** A storage over the backend; every call isolates its data from the last. */
  storage(): Promise<WorkflowStorage>;
  stop(): Promise<void>;
}

export async function startBackend(name: BackendName): Promise<Backend> {
  switch (name) {
    case "memory":
      return {
        name,
        version: `Bun ${Bun.version}`,
        settings: "InMemoryWorkflowStorage, single process",
        storage: async () => new InMemoryWorkflowStorage(),
        stop: async () => {},
      };
    case "sqlite":
      return startSqlite();
    case "postgres":
      return startPostgres();
    case "redis":
      return startRedis();
  }
}

/** Opens a SQLite file the way the README recommends (WAL). */
export function openSqlite(file: string): Database {
  const db = new Database(file);
  db.run("PRAGMA journal_mode = WAL");
  db.run("PRAGMA synchronous = NORMAL");
  return db;
}

function startSqlite(): Backend {
  const dir = mkdtempSync(path.join(tmpdir(), "promin-bench-"));
  const dbs: Database[] = [];
  let n = 0;
  const probe = new Database(":memory:");
  const version = (probe.query("select sqlite_version() as v").get() as { v: string }).v;
  probe.close();
  return {
    name: "sqlite",
    version: `SQLite ${version} (bun:sqlite)`,
    settings: "file on local disk, journal_mode=WAL, synchronous=NORMAL",
    storage: async () => {
      const db = openSqlite(path.join(dir, `bench-${++n}.db`));
      dbs.push(db);
      return SqliteWorkflowStorage.make({ db });
    },
    stop: async () => {
      for (const db of dbs) db.close();
      rmSync(dir, { recursive: true, force: true });
    },
  };
}

export interface PostgresHandle {
  readonly container: StartedTestContainer;
  readonly url: string;
  readonly version: string;
}

/** A Postgres container with default durability settings (fsync on). */
export async function startPostgresContainer(): Promise<PostgresHandle> {
  const container = await new GenericContainer(POSTGRES_IMAGE)
    .withExposedPorts(5432)
    .withEnvironment({ POSTGRES_USER: "b", POSTGRES_PASSWORD: "b", POSTGRES_DB: "b" })
    .withWaitStrategy(Wait.forLogMessage("database system is ready to accept connections", 2))
    .withStartupTimeout(180_000)
    .start();
  const url = `postgres://b:b@${container.getHost()}:${container.getMappedPort(5432)}/b`;
  const sql = postgres(url, { max: 1, onnotice: () => {} });
  const [row] = await sql<{ server_version: string }[]>`show server_version`;
  await sql.end();
  return { container, url, version: `PostgreSQL ${row!.server_version}` };
}

/** A migrated, empty database in the container (one per call). */
export async function createPostgresDatabase(params: {
  readonly handle: PostgresHandle;
  readonly name: string;
  readonly poolSize: number;
}): Promise<{ sql: postgres.Sql; db: DrizzleDb }> {
  const admin = postgres(params.handle.url, { max: 1, onnotice: () => {} });
  await admin.unsafe(`CREATE DATABASE "${params.name}"`);
  await admin.end();
  const url = params.handle.url.replace(/\/b$/, `/${params.name}`);
  const sql = postgres(url, { max: params.poolSize, onnotice: () => {} });
  const db = drizzle(sql) as unknown as DrizzleDb;
  await migrate(db);
  return { sql, db };
}

const PG_POOL = 20;

async function startPostgres(): Promise<Backend> {
  const handle = await startPostgresContainer();
  const pools: postgres.Sql[] = [];
  let n = 0;
  return {
    name: "postgres",
    version: handle.version,
    settings: `${POSTGRES_IMAGE} in Docker, default fsync/synchronous_commit, pool ${PG_POOL}`,
    storage: async () => {
      const { sql, db } = await createPostgresDatabase({
        handle,
        name: `bench_${++n}`,
        poolSize: PG_POOL,
      });
      pools.push(sql);
      return PostgresWorkflowStorage.create({ db });
    },
    stop: async () => {
      for (const sql of pools) await sql.end({ timeout: 2 });
      await handle.container.stop();
    },
  };
}

async function startRedis(): Promise<Backend> {
  const container = await new GenericContainer(REDIS_IMAGE)
    .withExposedPorts(6379)
    .withWaitStrategy(Wait.forLogMessage("Ready to accept connections"))
    .withStartupTimeout(180_000)
    .start();
  const clients: IoRedis[] = [];
  const connect = (): IoRedis => {
    const c = new IoRedis(container.getMappedPort(6379), container.getHost());
    clients.push(c);
    return c;
  };
  const info = await connect().info("server");
  const version = /redis_version:(\S+)/.exec(info)?.[1] ?? "unknown";
  let n = 0;
  return {
    name: "redis",
    version: `Redis ${version}`,
    settings: `${REDIS_IMAGE} in Docker, image defaults (RDB snapshots, no AOF), one connection`,
    storage: async () =>
      new RedisWorkflowStorage({
        // ioredis's overloads don't line up with the variadic driver-agnostic
        // signatures, though it implements every command (see the README).
        redis: connect() as unknown as RedisStoreClient,
        prefix: `bench${++n}`,
      }),
    stop: async () => {
      for (const c of clients) c.disconnect();
      await container.stop();
    },
  };
}
