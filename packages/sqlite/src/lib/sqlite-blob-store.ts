// ---------------------------------------------------------------------------
// `SqliteBlobStore` — `BlobStore` in a SQLite table, so a single-host
// deployment keeps attachments in the same database file as its runs and
// threads. Mirrors `PostgresBlobStore`.
//
// Schema (auto-created on first use; `<table>` defaults to `promin_blobs`):
//
//   CREATE TABLE <table> (
//     scope TEXT, ref TEXT, media_type TEXT, size INTEGER,
//     data BLOB, created_at INTEGER,
//     PRIMARY KEY (scope, ref)
//   )
//
// A put is one `INSERT OR IGNORE`, so the first put of some bytes wins and
// later puts return its info. `createdAt` comes from the injected clock.
// ---------------------------------------------------------------------------

import {
  assertBlobRef,
  computeBlobRef,
  SystemWallClock,
  type BlobInfo,
  type BlobPage,
  type BlobStore,
  type StoredBlob,
  type WallClock,
} from "@promin/workflow";
import {
  assertBlobCursor,
  assertBlobMediaType,
  blobListLimit,
  blobScope,
} from "@promin/workflow/storage-kit";
import type { SqliteDatabase } from "./sqlite-database.ts";

export interface SqliteBlobStoreConfig {
  readonly db: SqliteDatabase;
  /** Table name (default `promin_blobs`). */
  readonly tableName?: string;
  /** Time source for `createdAt`. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
}

interface InfoRow {
  ref: string;
  media_type: string;
  size: number;
  created_at: number;
}

interface BlobRow extends InfoRow {
  data: Uint8Array;
}

const INFO_COLUMNS = "ref, media_type, size, created_at";

export class SqliteBlobStore implements BlobStore {
  private readonly db: SqliteDatabase;
  private readonly table: string;
  private readonly clock: WallClock;

  private constructor(config: SqliteBlobStoreConfig) {
    this.db = config.db;
    this.clock = config.clock ?? SystemWallClock;
    const table = config.tableName ?? "promin_blobs";
    if (!/^[A-Za-z_][A-Za-z0-9_]*$/.test(table)) {
      throw new Error(`SqliteBlobStore: invalid tableName "${table}"`);
    }
    this.table = table;
    this.db.run(`
      CREATE TABLE IF NOT EXISTS ${this.table} (
        scope      TEXT NOT NULL,
        ref        TEXT NOT NULL,
        media_type TEXT NOT NULL,
        size       INTEGER NOT NULL,
        data       BLOB NOT NULL,
        created_at INTEGER NOT NULL,
        PRIMARY KEY (scope, ref)
      )
    `);
  }

  static make(config: SqliteBlobStoreConfig): SqliteBlobStore {
    return new SqliteBlobStore(config);
  }

  async put(params: { scope?: string; data: Uint8Array; mediaType: string }): Promise<BlobInfo> {
    const scope = blobScope(params.scope);
    assertBlobMediaType(params.mediaType);
    const ref = await computeBlobRef(params.data);
    this.db.run(
      `INSERT OR IGNORE INTO ${this.table} (scope, ref, media_type, size, data, created_at)
       VALUES (?, ?, ?, ?, ?, ?)`,
      scope,
      ref,
      params.mediaType,
      params.data.byteLength,
      params.data,
      this.clock.currentTimeMs(),
    );
    const info = this.info({ scope, ref });
    if (!info) throw new Error(`blob ${ref} is missing right after it was written`);
    return info;
  }

  async get(params: { scope?: string; ref: string }): Promise<StoredBlob | null> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    const row = this.db
      .query<BlobRow>(`SELECT ${INFO_COLUMNS}, data FROM ${this.table} WHERE scope = ? AND ref = ?`)
      .get(scope, params.ref);
    if (!row) return null;
    return { info: toInfo(row), data: new Uint8Array(row.data) };
  }

  async head(params: { scope?: string; ref: string }): Promise<BlobInfo | null> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    return this.info({ scope, ref: params.ref });
  }

  async delete(params: { scope?: string; ref: string }): Promise<boolean> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    const existed = this.info({ scope, ref: params.ref }) !== null;
    this.db.run(`DELETE FROM ${this.table} WHERE scope = ? AND ref = ?`, scope, params.ref);
    return existed;
  }

  async list(params: {
    scope?: string;
    createdBefore?: number;
    after?: string;
    limit?: number;
  }): Promise<BlobPage> {
    const scope = blobScope(params.scope);
    assertBlobCursor(params.after);
    const limit = blobListLimit(params.limit);
    const rows = this.db
      .query<InfoRow>(
        `SELECT ${INFO_COLUMNS} FROM ${this.table}
         WHERE scope = ? AND ref > ? AND created_at < ?
         ORDER BY ref LIMIT ?`,
      )
      .all(scope, params.after ?? "", params.createdBefore ?? Number.MAX_SAFE_INTEGER, limit + 1);
    const blobs = rows.slice(0, limit).map(toInfo);
    return rows.length > limit ? { blobs, next: blobs[blobs.length - 1]!.ref } : { blobs };
  }

  private info(params: { scope: string; ref: string }): BlobInfo | null {
    const row = this.db
      .query<InfoRow>(`SELECT ${INFO_COLUMNS} FROM ${this.table} WHERE scope = ? AND ref = ?`)
      .get(params.scope, params.ref);
    return row ? toInfo(row) : null;
  }
}

function toInfo(row: InfoRow): BlobInfo {
  return { ref: row.ref, mediaType: row.media_type, size: row.size, createdAt: row.created_at };
}
