// ---------------------------------------------------------------------------
// PostgresBlobStore — `BlobStore` over the `wf_blob` table, for deployments
// that want attachments in the database they already run instead of an
// object store. Mirrors `SqliteBlobStore`.
//
// A put is one `INSERT ... ON CONFLICT DO NOTHING`: replicas putting the
// same bytes at once store one row, and every caller gets the first put's
// info back. Bytes live in a `bytea` column, so keep this for attachments
// (megabytes); use `S3BlobStore` for large files or heavy traffic.
//
// `createdAt` comes from the injected clock: it is compared only against
// the same clock (`list({ createdBefore })` in retention sweeps), never
// against the database's `NOW()`.
// ---------------------------------------------------------------------------

import { and, asc, eq, gt, lt, type SQL } from "drizzle-orm";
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
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { wfBlob } from "./schema.ts";

export interface PostgresBlobStoreConfig {
  readonly db: DrizzleDb;
  /** Time source for `createdAt`. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
}

const INFO_COLUMNS = {
  ref: wfBlob.ref,
  mediaType: wfBlob.mediaType,
  size: wfBlob.size,
  createdAt: wfBlob.createdAt,
};

export class PostgresBlobStore implements BlobStore {
  private readonly db: DrizzleDb;
  private readonly clock: WallClock;

  constructor(config: PostgresBlobStoreConfig) {
    this.db = config.db;
    this.clock = config.clock ?? SystemWallClock;
  }

  async put(params: { scope?: string; data: Uint8Array; mediaType: string }): Promise<BlobInfo> {
    const scope = blobScope(params.scope);
    assertBlobMediaType(params.mediaType);
    const ref = await computeBlobRef(params.data);
    const [inserted] = await this.db
      .insert(wfBlob)
      .values({
        scope,
        ref,
        mediaType: params.mediaType,
        size: params.data.byteLength,
        data: params.data,
        createdAt: this.clock.currentTimeMs(),
      })
      .onConflictDoNothing()
      .returning(INFO_COLUMNS);
    if (inserted) return inserted;
    const existing = await this.head({ scope, ref });
    if (!existing) throw new Error(`blob ${ref} conflicted on insert but is missing`);
    return existing;
  }

  async get(params: { scope?: string; ref: string }): Promise<StoredBlob | null> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    const [row] = await this.db
      .select({ ...INFO_COLUMNS, data: wfBlob.data })
      .from(wfBlob)
      .where(and(eq(wfBlob.scope, scope), eq(wfBlob.ref, params.ref)));
    if (!row) return null;
    const { data, ...info } = row;
    return { info, data };
  }

  async head(params: { scope?: string; ref: string }): Promise<BlobInfo | null> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    const [row] = await this.db
      .select(INFO_COLUMNS)
      .from(wfBlob)
      .where(and(eq(wfBlob.scope, scope), eq(wfBlob.ref, params.ref)));
    return row ?? null;
  }

  async delete(params: { scope?: string; ref: string }): Promise<boolean> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    const deleted = await this.db
      .delete(wfBlob)
      .where(and(eq(wfBlob.scope, scope), eq(wfBlob.ref, params.ref)))
      .returning({ ref: wfBlob.ref });
    return deleted.length > 0;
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
    const conditions: SQL[] = [eq(wfBlob.scope, scope)];
    if (params.after !== undefined) conditions.push(gt(wfBlob.ref, params.after));
    if (params.createdBefore !== undefined) {
      conditions.push(lt(wfBlob.createdAt, params.createdBefore));
    }
    const rows = await this.db
      .select(INFO_COLUMNS)
      .from(wfBlob)
      .where(and(...conditions))
      .orderBy(asc(wfBlob.ref))
      .limit(limit + 1);
    const blobs = rows.slice(0, limit);
    return rows.length > limit ? { blobs, next: blobs[blobs.length - 1]!.ref } : { blobs };
  }
}
