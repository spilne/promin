// ---------------------------------------------------------------------------
// PostgresWorkspaceStore — `WorkspaceStore` shared by every worker.
//
// Each write checks the owner's epoch in its own statement, so a worker that
// lost the workspace while it was paused changes nothing. `finish` stores the
// output and moves the checkpoint in one statement: there is no moment at
// which only one of them is saved.
// ---------------------------------------------------------------------------

import { sql } from "drizzle-orm";
import type { KeptFile, WorkspaceRecord, WorkspaceStore } from "@promin/agent";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { execRaw } from "../exec-raw.ts";

export interface PostgresWorkspaceStoreConfig {
  readonly db: DrizzleDb;
}

interface Row {
  id: string;
  image: string;
  base_commit: string;
  epoch: string | number;
  checkpoint: string | null;
  files: KeptFile[];
  inflight: string | null;
}

export class PostgresWorkspaceStore implements WorkspaceStore {
  private readonly db: DrizzleDb;

  constructor(config: PostgresWorkspaceStoreConfig) {
    this.db = config.db;
  }

  async create(params: {
    id: string;
    image: string;
    baseCommit: string;
    checkpoint?: string | null;
    files?: ReadonlyArray<KeptFile>;
  }): Promise<void> {
    await execRaw(
      this.db,
      sql`INSERT INTO agent_workspace (id, image, base_commit, checkpoint, files)
          VALUES (${params.id}, ${params.image}, ${params.baseCommit}, ${params.checkpoint ?? null},
                  ${JSON.stringify(params.files ?? [])}::text::jsonb)
          ON CONFLICT (id) DO NOTHING`,
    );
  }

  async get(params: { id: string }): Promise<WorkspaceRecord | null> {
    const rows = await execRaw(this.db, sql`SELECT * FROM agent_workspace WHERE id = ${params.id}`);
    return decode(rows[0]);
  }

  async claim(params: { id: string; epoch: number }): Promise<WorkspaceRecord | null> {
    const rows = await execRaw(
      this.db,
      sql`UPDATE agent_workspace SET epoch = ${params.epoch}, updated_at = now()
          WHERE id = ${params.id} AND epoch <= ${params.epoch}
          RETURNING *`,
    );
    return decode(rows[0]);
  }

  async getOutput(params: { id: string; callId: string }): Promise<string | null> {
    const rows = (await execRaw(
      this.db,
      sql`SELECT output FROM agent_workspace_call
          WHERE workspace_id = ${params.id} AND call_id = ${params.callId}`,
    )) as Array<{ output: string }>;
    return rows[0]?.output ?? null;
  }

  async begin(params: { id: string; epoch: number; callId: string }): Promise<boolean> {
    const rows = await execRaw(
      this.db,
      sql`UPDATE agent_workspace SET inflight = ${params.callId}, updated_at = now()
          WHERE id = ${params.id} AND epoch = ${params.epoch}
          RETURNING id`,
    );
    return rows.length > 0;
  }

  async finish(params: {
    id: string;
    epoch: number;
    callId: string;
    output: string;
    checkpoint: string | null;
    files: ReadonlyArray<KeptFile>;
  }): Promise<boolean> {
    // Postgres text cannot hold NUL, which a command may well print.
    const output = params.output.replaceAll("\0", "\uFFFD");
    const rows = await execRaw(
      this.db,
      sql`WITH moved AS (
            UPDATE agent_workspace
            SET checkpoint = ${params.checkpoint}, files = ${JSON.stringify(params.files)}::text::jsonb,
                inflight = NULL, updated_at = now()
            WHERE id = ${params.id} AND epoch = ${params.epoch}
            RETURNING id
          )
          INSERT INTO agent_workspace_call (workspace_id, call_id, output)
          SELECT id, ${params.callId}, ${output} FROM moved
          RETURNING call_id`,
    );
    return rows.length > 0;
  }

  async delete(params: { id: string }): Promise<void> {
    await execRaw(this.db, sql`DELETE FROM agent_workspace WHERE id = ${params.id}`);
  }
}

function decode(row: Row | undefined): WorkspaceRecord | null {
  if (!row) return null;
  return {
    id: row.id,
    image: row.image,
    baseCommit: row.base_commit,
    epoch: Number(row.epoch),
    checkpoint: row.checkpoint,
    files: row.files,
    inflight: row.inflight,
  };
}
