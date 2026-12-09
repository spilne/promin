// ---------------------------------------------------------------------------
// `BlobStore` on an S3-compatible bucket (AWS S3, Cloudflare R2, MinIO, GCS
// interoperability). The store takes a client rather than credentials, so
// this module imports no SDK: Bun's built-in `S3Client` (or `Bun.s3`)
// satisfies `S3BlobClient` as is.
//
//   import { S3Client } from "bun";
//   const blobs = new S3BlobStore({
//     client: new S3Client({ bucket: "promin-blobs", endpoint, accessKeyId, secretAccessKey }),
//   });
//
// Objects are keyed `<prefix><URI-encoded scope>/<ref>` with the media type
// as their Content-Type. `createdAt` is the object's Last-Modified time,
// which the bucket stamps; a repeated put of existing bytes writes nothing,
// so it stays the first put's time.
// ---------------------------------------------------------------------------

import {
  assertBlobCursor,
  assertBlobMediaType,
  assertBlobRef,
  blobListLimit,
  blobScope,
  computeBlobRef,
  isBlobRef,
  type BlobInfo,
  type BlobPage,
  type BlobStore,
  type StoredBlob,
} from "./blob-store.ts";

/** One object as `S3BlobClient.file` returns it. */
export interface S3BlobObject {
  arrayBuffer(): Promise<ArrayBuffer>;
  exists(): Promise<boolean>;
  stat(): Promise<{ readonly size: number; readonly lastModified: Date; readonly type: string }>;
  delete(): Promise<void>;
}

/** The part of an S3 client the store uses. Bun's `S3Client` implements it. */
export interface S3BlobClient {
  file(path: string): S3BlobObject;
  write(path: string, data: Uint8Array, options?: { type?: string }): Promise<number>;
  list(input?: { prefix?: string; startAfter?: string; maxKeys?: number }): Promise<{
    readonly contents?: ReadonlyArray<{ readonly key: string }>;
    readonly isTruncated?: boolean;
  }>;
}

export interface S3BlobStoreConfig {
  client: S3BlobClient;
  /** Key prefix inside the bucket, e.g. `"blobs/"`. Default `""`. */
  prefix?: string;
}

export class S3BlobStore implements BlobStore {
  private readonly client: S3BlobClient;
  private readonly prefix: string;

  constructor(config: S3BlobStoreConfig) {
    this.client = config.client;
    this.prefix = config.prefix ?? "";
  }

  async put(params: { scope?: string; data: Uint8Array; mediaType: string }): Promise<BlobInfo> {
    const scope = blobScope(params.scope);
    assertBlobMediaType(params.mediaType);
    const ref = await computeBlobRef(params.data);
    const existing = await this.stat({ scope, ref });
    if (existing) return existing;
    await this.client.write(this.key({ scope, ref }), params.data, { type: params.mediaType });
    const written = await this.stat({ scope, ref });
    if (!written) throw new Error(`blob ${ref} is missing right after it was written`);
    return written;
  }

  async get(params: { scope?: string; ref: string }): Promise<StoredBlob | null> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    const info = await this.stat({ scope, ref: params.ref });
    if (!info) return null;
    try {
      const data = new Uint8Array(
        await this.client.file(this.key({ scope, ref: params.ref })).arrayBuffer(),
      );
      return { info, data };
    } catch (err) {
      if (isNotFound(err)) return null;
      throw err;
    }
  }

  async head(params: { scope?: string; ref: string }): Promise<BlobInfo | null> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    return this.stat({ scope, ref: params.ref });
  }

  async delete(params: { scope?: string; ref: string }): Promise<boolean> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    const file = this.client.file(this.key({ scope, ref: params.ref }));
    if (!(await file.exists())) return false;
    await file.delete();
    return true;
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
    const scopePrefix = this.scopePrefix(scope);
    const blobs: BlobInfo[] = [];
    let startAfter = params.after === undefined ? undefined : scopePrefix + params.after;
    for (;;) {
      const page = await this.client.list({
        prefix: scopePrefix,
        ...(startAfter !== undefined && { startAfter }),
        maxKeys: limit + 1,
      });
      const keys = (page.contents ?? []).map((c) => c.key);
      for (const key of keys) {
        startAfter = key;
        const ref = key.slice(scopePrefix.length);
        // Deeper keys (another scope whose encoding extends this one) are not ours.
        if (!isBlobRef(ref)) continue;
        const info = await this.stat({ scope, ref });
        if (!info) continue;
        if (params.createdBefore !== undefined && info.createdAt >= params.createdBefore) continue;
        if (blobs.length === limit) return { blobs, next: blobs[blobs.length - 1]!.ref };
        blobs.push(info);
      }
      if (!page.isTruncated || keys.length === 0) return { blobs };
    }
  }

  private scopePrefix(scope: string): string {
    return `${this.prefix}${encodeURIComponent(scope)}/`;
  }

  private key(params: { scope: string; ref: string }): string {
    return this.scopePrefix(params.scope) + params.ref;
  }

  private async stat(params: { scope: string; ref: string }): Promise<BlobInfo | null> {
    try {
      const stat = await this.client.file(this.key(params)).stat();
      return {
        ref: params.ref,
        mediaType: stat.type.split(";")[0]!.trim(),
        size: stat.size,
        createdAt: stat.lastModified.getTime(),
      };
    } catch (err) {
      if (isNotFound(err)) return null;
      throw err;
    }
  }
}

function isNotFound(err: unknown): boolean {
  if (typeof err !== "object" || err === null) return false;
  const e = err as { code?: unknown; name?: unknown; message?: unknown };
  return (
    e.code === "NoSuchKey" ||
    e.code === "ENOENT" ||
    e.code === "NotFound" ||
    e.name === "NoSuchKey" ||
    (typeof e.message === "string" && /no such key|not found|404/i.test(e.message))
  );
}
