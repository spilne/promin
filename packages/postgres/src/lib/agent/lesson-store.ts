import { sql } from "drizzle-orm";
import type { Lesson, LessonStore } from "@promin/agent";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { execRaw } from "../exec-raw.ts";

export interface PostgresLessonStoreConfig {
  readonly db: DrizzleDb;
}

/** `LessonStore` on Postgres full-text search, for English text. */
export class PostgresLessonStore implements LessonStore {
  private readonly db: DrizzleDb;

  constructor(config: PostgresLessonStoreConfig) {
    this.db = config.db;
  }

  async add(params: { namespaceId: string; lesson: Lesson }): Promise<void> {
    const { namespaceId, lesson } = params;
    await execRaw(
      this.db,
      sql`INSERT INTO agent_lesson (namespace_id, id, text, thread_id)
          VALUES (${namespaceId}, ${lesson.id}, ${lesson.text}, ${lesson.threadId})
          ON CONFLICT (namespace_id, id) DO NOTHING`,
    );
  }

  async search(params: { namespaceId: string; query: string; limit?: number }): Promise<Lesson[]> {
    const { namespaceId, query, limit = 10 } = params;
    // plainto_tsquery wants every word; any of them is enough here.
    const rows = (await execRaw(
      this.db,
      sql`WITH q AS (
            SELECT replace(plainto_tsquery('english', ${query})::text, '&', '|')::tsquery AS query)
          SELECT id, text, thread_id FROM agent_lesson, q
          WHERE namespace_id = ${namespaceId} AND to_tsvector('english', text) @@ q.query
          ORDER BY ts_rank(to_tsvector('english', text), q.query) DESC, created_at DESC
          LIMIT ${limit}`,
    )) as Array<{ id: string; text: string; thread_id: string }>;
    return rows.map(({ id, text, thread_id: threadId }) => ({ id, text, threadId }));
  }

  async delete(params: { namespaceId: string; id: string }): Promise<void> {
    await execRaw(
      this.db,
      sql`DELETE FROM agent_lesson WHERE namespace_id = ${params.namespaceId} AND id = ${params.id}`,
    );
  }
}
