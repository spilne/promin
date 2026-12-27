import { sql, type SQL } from "drizzle-orm";
import type { AgentInbox, ChannelOutcome, InboxItem } from "@promin/agent";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { execRaw } from "../exec-raw.ts";

export interface PostgresAgentInboxConfig {
  readonly db: DrizzleDb;
  readonly namespaceId: string;
}

interface Row {
  id: string;
  thread_id: string;
  kind: "event" | "notice";
  payload: unknown;
  attempts: number;
  state: unknown;
  outcome: ChannelOutcome | null;
}

const json = (value: unknown) => sql`${JSON.stringify(value ?? null)}::text::jsonb`;

/** `AgentInbox` shared by the gateways that fill it and the hosts that empty it. */
export class PostgresAgentInbox implements AgentInbox {
  private readonly db: DrizzleDb;
  private readonly namespaceId: string;

  constructor(config: PostgresAgentInboxConfig) {
    this.db = config.db;
    this.namespaceId = config.namespaceId;
  }

  async add(item: {
    id: string;
    threadId: string;
    payload: unknown;
    kind?: "event" | "notice";
  }): Promise<boolean> {
    const { id, threadId, payload, kind = "event" } = item;
    const added = await this.run(
      sql`INSERT INTO agent_inbox (namespace_id, id, thread_id, kind, payload)
          VALUES (${this.namespaceId}, ${id}, ${threadId}, ${kind}, ${json(payload)})
          ON CONFLICT (namespace_id, id) DO NOTHING RETURNING id`,
    );
    return added.length > 0;
  }

  async requestStop(params: { id: string; threadId: string }): Promise<void> {
    await this.run(
      sql`INSERT INTO agent_inbox (namespace_id, id, thread_id, kind, payload, done_at)
          VALUES (${this.namespaceId}, ${params.id}, ${params.threadId}, 'stop', 'null',
                  clock_timestamp())
          ON CONFLICT (namespace_id, id) DO NOTHING`,
    );
  }

  async stopRequested(params: { id: string }): Promise<boolean> {
    const rows = await this.run(
      sql`SELECT 1 FROM agent_inbox stop
          JOIN agent_inbox item USING (namespace_id, thread_id)
          WHERE item.namespace_id = ${this.namespaceId} AND item.id = ${params.id}
            AND stop.kind = 'stop' AND stop.seq > item.seq LIMIT 1`,
    );
    return rows.length > 0;
  }

  async waitingThreads(params: { limit: number; offset?: number }): Promise<string[]> {
    const rows = await this.run(
      sql`SELECT thread_id FROM (
            SELECT DISTINCT ON (thread_id) thread_id, seq, available_at FROM agent_inbox
            WHERE namespace_id = ${this.namespaceId} AND done_at IS NULL AND NOT held
            ORDER BY thread_id, seq) oldest
          WHERE available_at <= clock_timestamp()
          ORDER BY seq LIMIT ${params.limit} OFFSET ${params.offset ?? 0}`,
    );
    return rows.map((row) => row.thread_id);
  }

  async next(params: { threadId: string }): Promise<InboxItem | null> {
    const rows = await this.run(
      sql`UPDATE agent_inbox SET attempts = attempts + 1
          WHERE namespace_id = ${this.namespaceId} AND id = (
            SELECT id FROM agent_inbox
            WHERE namespace_id = ${this.namespaceId} AND thread_id = ${params.threadId}
              AND done_at IS NULL AND NOT held
            ORDER BY seq LIMIT 1)
            AND available_at <= clock_timestamp()
          RETURNING *`,
    );
    return rows[0] ? decode(rows[0]) : null;
  }

  async saveState(params: { id: string; state: unknown }): Promise<void> {
    await this.update({ id: params.id, change: sql`state = ${json(params.state)}` });
  }

  async saveOutcome(params: { id: string; outcome: ChannelOutcome }): Promise<void> {
    const { id, outcome } = params;
    const kept = outcome.type === "failed" ? { ...outcome, error: String(outcome.error) } : outcome;
    // Postgres cannot hold NUL, which an answer or the input of a tool may contain.
    const text = JSON.stringify(kept, (_, value: unknown) =>
      typeof value === "string" ? value.replaceAll("\0", "\uFFFD") : value,
    );
    await this.update({ id, change: sql`outcome = ${text}::text::jsonb` });
  }

  async retry(params: { id: string; delayMs: number; uncounted?: boolean }): Promise<void> {
    const { id, delayMs, uncounted } = params;
    const change = sql`available_at = clock_timestamp() + ${delayMs} * interval '1 millisecond',
                       attempts = greatest(0, attempts - ${uncounted ? 1 : 0}::int)`;
    await this.update({ id, change });
  }

  async hold(params: { id: string }): Promise<void> {
    const change = sql`held = true, attempts = greatest(0, attempts - 1)`;
    await this.update({ id: params.id, change });
  }

  async releaseHeld(params: { threadId: string }): Promise<void> {
    await this.run(
      sql`UPDATE agent_inbox SET held = false
          WHERE namespace_id = ${this.namespaceId} AND thread_id = ${params.threadId} AND held`,
    );
  }

  async done(params: { id: string }): Promise<void> {
    const change = sql`done_at = coalesce(done_at, clock_timestamp())`;
    await this.update({ id: params.id, change });
  }

  async handled(params: { threadId: string; limit: number }): Promise<InboxItem[]> {
    const rows = await this.run(
      sql`SELECT * FROM agent_inbox
          WHERE namespace_id = ${this.namespaceId} AND thread_id = ${params.threadId}
            AND kind = 'event' AND done_at IS NOT NULL
          ORDER BY done_at DESC LIMIT ${params.limit}`,
    );
    return rows.map(decode);
  }

  private async update(params: { id: string; change: SQL }): Promise<void> {
    await this.run(
      sql`UPDATE agent_inbox SET ${params.change}
          WHERE namespace_id = ${this.namespaceId} AND id = ${params.id}`,
    );
  }

  private run(query: SQL): Promise<Row[]> {
    return execRaw(this.db, query);
  }
}

function decode(row: Row): InboxItem {
  const { id, thread_id: threadId, kind, payload, attempts, state, outcome } = row;
  return { id, threadId, kind, payload, attempts, state, outcome };
}
