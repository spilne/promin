import { migrate } from "@promin/postgres";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres, { type Sql } from "postgres";
import { log } from "./log.ts";

export interface Database {
  readonly sql: Sql;
  readonly db: DrizzleDb;
}

/**
 * Waits up to a minute for the database: it may still be starting, and a
 * network policy lets a new pod through only a few seconds after its start.
 */
export async function connect(url: string): Promise<Database> {
  const sql = postgres(url, { max: 10, connect_timeout: 5, onnotice: () => {} });
  for (let attempt = 1; ; attempt++) {
    try {
      await sql`SELECT 1`;
      return { sql, db: drizzle(sql) as unknown as DrizzleDb };
    } catch (error) {
      if (attempt === 30) throw error;
      log("waiting-for-database", { error: String(error) });
      await Bun.sleep(2_000);
    }
  }
}

/** Safe to run from every pod at once: one of them migrates, the others wait. */
export async function migrateAll(params: {
  readonly database: Database;
  readonly migrationsDir: string;
}): Promise<void> {
  const { sql, db } = params.database;
  const lock = await sql.reserve();
  try {
    await lock`SELECT pg_advisory_lock(727274)`;
    await migrate(db, { migrationsFolder: params.migrationsDir });
    await sql`
      CREATE TABLE IF NOT EXISTS repository_head (name text PRIMARY KEY, commit text NOT NULL)`;
  } finally {
    await lock`SELECT pg_advisory_unlock(727274)`;
    lock.release();
  }
}

/** The newest commit in each shared mirror, written by the job that refreshes them. */
export class RepositoryHeads {
  constructor(private readonly sql: Sql) {}

  async save(params: { name: string; commit: string }): Promise<void> {
    await this.sql`
      INSERT INTO repository_head (name, commit) VALUES (${params.name}, ${params.commit})
      ON CONFLICT (name) DO UPDATE SET commit = excluded.commit`;
  }

  async get(name: string): Promise<string> {
    const [row] = await this.sql<{ commit: string }[]>`
      SELECT commit FROM repository_head WHERE name = ${name}`;
    if (!row) throw new Error(`The mirror of ${name} is not ready yet. Try again in a minute.`);
    return row.commit;
  }
}
