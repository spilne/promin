import { migrate } from "@promin/postgres";
import type { SlackInbound } from "@promin/agent-slack";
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
      CREATE TABLE IF NOT EXISTS inbox (
        event_id text PRIMARY KEY,
        thread_key text NOT NULL,
        inbound jsonb NOT NULL,
        context text,
        progress_ts text,
        attempts int NOT NULL DEFAULT 0,
        received_at timestamptz NOT NULL DEFAULT clock_timestamp(),
        done_at timestamptz
      )`;
    await sql`CREATE INDEX IF NOT EXISTS inbox_open ON inbox (thread_key, received_at) WHERE done_at IS NULL`;
    await sql`CREATE INDEX IF NOT EXISTS inbox_thread ON inbox (thread_key, received_at)`;
    await sql`
      CREATE TABLE IF NOT EXISTS learning (
        id text PRIMARY KEY,
        body text NOT NULL,
        approved_by text NOT NULL,
        created_at timestamptz NOT NULL DEFAULT now()
      )`;
    await sql`
      CREATE TABLE IF NOT EXISTS repository_head (name text PRIMARY KEY, commit text NOT NULL)`;
    await sql`
      CREATE INDEX IF NOT EXISTS learning_search ON learning USING gin (to_tsvector('english', body))`;
  } finally {
    await lock`SELECT pg_advisory_unlock(727274)`;
    lock.release();
  }
}

export interface InboxItem {
  readonly event_id: string;
  readonly thread_key: string;
  readonly inbound: SlackInbound;
  readonly context: string | null;
  readonly progress_ts: string | null;
  readonly attempts: number;
}

/**
 * Everything people sent, stored before Slack gets its receipt. Whoever holds
 * a thread's lease works through its items in order, so a follow-up waits for
 * the turn before it, and any worker can pick up what another one left.
 */
export class Inbox {
  constructor(private readonly sql: Sql) {}

  async add(inbound: SlackInbound): Promise<void> {
    const key = `${inbound.teamId}:${inbound.thread.channel}:${inbound.thread.threadTs}`;
    // A stop is not work of its own: it ends what was sent before it.
    await this.sql`
      INSERT INTO inbox (event_id, thread_key, inbound, done_at)
      VALUES (${inbound.eventId}, ${key}, ${JSON.stringify(inbound)}::text::jsonb,
              ${inbound.kind === "stop" ? this.sql`clock_timestamp()` : null})
      ON CONFLICT (event_id) DO NOTHING`;
  }

  async waitingThreads(): Promise<string[]> {
    const rows = await this.sql<{ thread_key: string }[]>`
      SELECT thread_key FROM inbox WHERE done_at IS NULL
      GROUP BY thread_key ORDER BY min(received_at) LIMIT 50`;
    return rows.map((row) => row.thread_key);
  }

  async next(threadKey: string): Promise<InboxItem | undefined> {
    const [item] = await this.sql<InboxItem[]>`
      UPDATE inbox SET attempts = attempts + 1
      WHERE event_id = (
        SELECT event_id FROM inbox WHERE thread_key = ${threadKey} AND done_at IS NULL
        ORDER BY received_at LIMIT 1)
      RETURNING *`;
    return item;
  }

  async stopRequested(item: InboxItem): Promise<boolean> {
    const rows = await this.sql`
      SELECT 1 FROM inbox stop JOIN inbox item ON item.event_id = ${item.event_id}
      WHERE stop.thread_key = item.thread_key AND stop.inbound->>'kind' = 'stop'
        AND stop.received_at > item.received_at LIMIT 1`;
    return rows.length > 0;
  }

  /** Timestamp of the last message the agent dealt with: it has seen the thread up to there. */
  async lastHandled(threadKey: string): Promise<string | undefined> {
    const [row] = await this.sql<{ ts: string }[]>`
      SELECT inbound->>'ts' AS ts FROM inbox
      WHERE thread_key = ${threadKey} AND done_at IS NOT NULL AND inbound->>'kind' = 'message'
      ORDER BY received_at DESC LIMIT 1`;
    return row?.ts;
  }

  async saveContext(params: { eventId: string; context: string }): Promise<void> {
    await this.sql`UPDATE inbox SET context = ${params.context} WHERE event_id = ${params.eventId}`;
  }

  async saveProgress(params: { eventId: string; ts: string }): Promise<void> {
    await this.sql`UPDATE inbox SET progress_ts = ${params.ts} WHERE event_id = ${params.eventId}`;
  }

  async done(eventId: string): Promise<void> {
    await this.sql`UPDATE inbox SET done_at = clock_timestamp() WHERE event_id = ${eventId}`;
  }
}

/** What the team taught the agent. Written only after a person approved it. */
export class Learnings {
  constructor(private readonly sql: Sql) {}

  async add(params: { id: string; body: string; approvedBy: string }): Promise<void> {
    await this.sql`
      INSERT INTO learning (id, body, approved_by)
      VALUES (${params.id}, ${params.body}, ${params.approvedBy}) ON CONFLICT (id) DO NOTHING`;
  }

  async search(query: string): Promise<string[]> {
    // Any of the words may match; the best matches come first.
    const rows = await this.sql<{ body: string }[]>`
      WITH q AS (
        SELECT replace(plainto_tsquery('english', ${query})::text, '&', '|')::tsquery AS query)
      SELECT body FROM learning, q WHERE to_tsvector('english', body) @@ q.query
      ORDER BY ts_rank(to_tsvector('english', body), q.query) DESC, created_at DESC LIMIT 10`;
    return rows.map((row) => row.body);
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

  async get(name: string): Promise<string | undefined> {
    const [row] = await this.sql<{ commit: string }[]>`
      SELECT commit FROM repository_head WHERE name = ${name}`;
    return row?.commit;
  }
}
