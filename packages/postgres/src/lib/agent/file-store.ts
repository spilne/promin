import { sql } from "drizzle-orm";
import type { AgentFile, AgentFileStore, FileThread } from "@promin/agent";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { execRaw } from "../exec-raw.ts";

export interface PostgresAgentFileStoreConfig {
  readonly db: DrizzleDb;
}

interface Row {
  name: string;
  media_type: string;
  size: string | number;
  chunks: string[];
}

/** `AgentFileStore` shared by every worker. The bytes are in a `BlobStore`. */
export class PostgresAgentFileStore implements AgentFileStore {
  private readonly db: DrizzleDb;

  constructor(config: PostgresAgentFileStoreConfig) {
    this.db = config.db;
  }

  async put(params: { thread: FileThread; file: AgentFile }): Promise<void> {
    const { thread, file } = params;
    await execRaw(
      this.db,
      sql`INSERT INTO agent_file (namespace_id, thread_id, name, media_type, size, chunks)
          VALUES (${thread.namespaceId}, ${thread.threadId}, ${file.name}, ${file.mediaType},
                  ${file.size}, ${JSON.stringify(file.chunks)}::text::jsonb)
          ON CONFLICT (namespace_id, thread_id, name) DO UPDATE
            SET media_type = excluded.media_type, size = excluded.size,
                chunks = excluded.chunks, created_at = now()`,
    );
  }

  async get(params: { thread: FileThread; name: string }): Promise<AgentFile | null> {
    const { thread, name } = params;
    const rows = (await execRaw(
      this.db,
      sql`SELECT * FROM agent_file WHERE namespace_id = ${thread.namespaceId}
            AND thread_id = ${thread.threadId} AND name = ${name}`,
    )) as Row[];
    return rows[0] ? decode(rows[0]) : null;
  }

  async list(params: { thread: FileThread }): Promise<ReadonlyArray<AgentFile>> {
    const { thread } = params;
    const rows = (await execRaw(
      this.db,
      sql`SELECT * FROM agent_file WHERE namespace_id = ${thread.namespaceId}
            AND thread_id = ${thread.threadId} ORDER BY name COLLATE "C"`,
    )) as Row[];
    return rows.map(decode);
  }

  async deleteThread(params: { thread: FileThread }): Promise<void> {
    const { thread } = params;
    await execRaw(
      this.db,
      sql`DELETE FROM agent_file WHERE namespace_id = ${thread.namespaceId}
            AND thread_id = ${thread.threadId}`,
    );
  }
}

function decode(row: Row): AgentFile {
  const { name, media_type: mediaType, size, chunks } = row;
  return { name, mediaType, size: Number(size), chunks };
}
