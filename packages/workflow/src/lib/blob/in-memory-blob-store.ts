// ---------------------------------------------------------------------------
// `BlobStore` in process memory, for tests and single-process demos. Bytes
// are copied on the way in and out, so callers cannot mutate stored blobs.
// ---------------------------------------------------------------------------

import { SystemWallClock, type WallClock } from "../shared/wall-clock.ts";
import {
  assertBlobCursor,
  assertBlobMediaType,
  assertBlobRef,
  blobListLimit,
  blobScope,
  computeBlobRef,
  type BlobInfo,
  type BlobPage,
  type BlobStore,
  type StoredBlob,
} from "./blob-store.ts";

export interface InMemoryBlobStoreConfig {
  /** Time source for `createdAt`. Default: `SystemWallClock`. */
  clock?: WallClock;
}

export class InMemoryBlobStore implements BlobStore {
  private readonly clock: WallClock;
  /** scope → ref → blob */
  private readonly scopes = new Map<string, Map<string, StoredBlob>>();

  constructor(config: InMemoryBlobStoreConfig = {}) {
    this.clock = config.clock ?? SystemWallClock;
  }

  async put(params: { scope?: string; data: Uint8Array; mediaType: string }): Promise<BlobInfo> {
    const scope = blobScope(params.scope);
    assertBlobMediaType(params.mediaType);
    const ref = await computeBlobRef(params.data);
    let blobs = this.scopes.get(scope);
    if (!blobs) {
      blobs = new Map();
      this.scopes.set(scope, blobs);
    }
    const existing = blobs.get(ref);
    if (existing) return existing.info;
    const info: BlobInfo = {
      ref,
      mediaType: params.mediaType,
      size: params.data.byteLength,
      createdAt: this.clock.currentTimeMs(),
    };
    blobs.set(ref, { info, data: params.data.slice() });
    return info;
  }

  async get(params: { scope?: string; ref: string }): Promise<StoredBlob | null> {
    const blob = this.find(params);
    return blob ? { info: blob.info, data: blob.data.slice() } : null;
  }

  async head(params: { scope?: string; ref: string }): Promise<BlobInfo | null> {
    return this.find(params)?.info ?? null;
  }

  async delete(params: { scope?: string; ref: string }): Promise<boolean> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    return this.scopes.get(scope)?.delete(params.ref) ?? false;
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
    const matching = [...(this.scopes.get(scope)?.values() ?? [])]
      .map((b) => b.info)
      .filter((i) => params.after === undefined || i.ref > params.after)
      .filter((i) => params.createdBefore === undefined || i.createdAt < params.createdBefore)
      .sort((a, b) => (a.ref < b.ref ? -1 : a.ref > b.ref ? 1 : 0));
    const blobs = matching.slice(0, limit);
    return matching.length > limit ? { blobs, next: blobs[blobs.length - 1]!.ref } : { blobs };
  }

  private find(params: { scope?: string; ref: string }): StoredBlob | undefined {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    return this.scopes.get(scope)?.get(params.ref);
  }
}
