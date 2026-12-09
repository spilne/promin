// ---------------------------------------------------------------------------
// `BlobStore` on a local directory, for development and single-host
// deployments. Layout under `root`:
//
//   <scope dir>/<first two hex digits>/<ref>        the bytes
//   <scope dir>/<first two hex digits>/<ref>.json   { mediaType, size, createdAt }
//
// The scope directory is `s-` plus the URI-encoded scope, so any scope
// string maps to one safe directory name. Writes go to a temporary file
// and are renamed into place, bytes before metadata, so a reader never
// sees a half-written blob: a blob exists once its metadata file does.
//
// `node:fs` is loaded on first use, so importing `@promin/workflow` stays
// free of Node built-ins in runtimes that never touch this store.
// ---------------------------------------------------------------------------

import { SystemWallClock, type WallClock } from "../shared/wall-clock.ts";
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

export interface FileSystemBlobStoreConfig {
  /** Directory the store owns. Created on first write. */
  root: string;
  /** Time source for `createdAt`. Default: `SystemWallClock`. */
  clock?: WallClock;
}

type Fs = typeof import("node:fs/promises");
let fsModule: Promise<Fs> | undefined;
const loadFs = (): Promise<Fs> => (fsModule ??= import("node:fs/promises"));

const join = (...parts: string[]): string => parts.join("/");

interface BlobMeta {
  mediaType: string;
  size: number;
  createdAt: number;
}

export class FileSystemBlobStore implements BlobStore {
  private readonly root: string;
  private readonly clock: WallClock;

  constructor(config: FileSystemBlobStoreConfig) {
    this.root = config.root.replace(/[\\/]+$/, "") || "/";
    this.clock = config.clock ?? SystemWallClock;
  }

  async put(params: { scope?: string; data: Uint8Array; mediaType: string }): Promise<BlobInfo> {
    const scope = blobScope(params.scope);
    assertBlobMediaType(params.mediaType);
    const ref = await computeBlobRef(params.data);
    const existing = await this.readMeta({ scope, ref });
    if (existing) return existing;
    const dir = this.shardDir({ scope, ref });
    await (await loadFs()).mkdir(dir, { recursive: true });
    const meta: BlobMeta = {
      mediaType: params.mediaType,
      size: params.data.byteLength,
      createdAt: this.clock.currentTimeMs(),
    };
    await this.writeAtomic({ path: join(dir, ref), data: params.data });
    await this.writeAtomic({ path: join(dir, `${ref}.json`), data: JSON.stringify(meta) });
    return { ref, ...meta };
  }

  async get(params: { scope?: string; ref: string }): Promise<StoredBlob | null> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    const info = await this.readMeta({ scope, ref: params.ref });
    if (!info) return null;
    const bytes = await readIfExists(join(this.shardDir({ scope, ref: params.ref }), params.ref));
    return bytes ? { info, data: new Uint8Array(bytes) } : null;
  }

  async head(params: { scope?: string; ref: string }): Promise<BlobInfo | null> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    return this.readMeta({ scope, ref: params.ref });
  }

  async delete(params: { scope?: string; ref: string }): Promise<boolean> {
    const scope = blobScope(params.scope);
    assertBlobRef(params.ref);
    const dir = this.shardDir({ scope, ref: params.ref });
    const existed = (await this.readMeta({ scope, ref: params.ref })) !== null;
    // Metadata first: once it is gone the blob no longer exists to readers.
    const fs = await loadFs();
    await fs.rm(join(dir, `${params.ref}.json`), { force: true });
    await fs.rm(join(dir, params.ref), { force: true });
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
    const scopeDir = this.scopeDir(scope);
    const shards = (await readdirIfExists(scopeDir)).filter((s) => /^[0-9a-f]{2}$/.test(s)).sort();
    const blobs: BlobInfo[] = [];
    for (const shard of shards) {
      // Every ref in this shard sorts at or before the cursor: skip it.
      if (params.after !== undefined && shard < params.after.slice(7, 9)) continue;
      const refs = (await readdirIfExists(join(scopeDir, shard)))
        .filter((name) => name.endsWith(".json"))
        .map((name) => name.slice(0, -5))
        .filter((ref) => isBlobRef(ref) && (params.after === undefined || ref > params.after))
        .sort();
      for (const ref of refs) {
        const info = await this.readMeta({ scope, ref });
        if (!info) continue;
        if (params.createdBefore !== undefined && info.createdAt >= params.createdBefore) continue;
        if (blobs.length === limit) return { blobs, next: blobs[blobs.length - 1]!.ref };
        blobs.push(info);
      }
    }
    return { blobs };
  }

  private scopeDir(scope: string): string {
    return join(this.root, `s-${encodeURIComponent(scope)}`);
  }

  private shardDir(params: { scope: string; ref: string }): string {
    return join(this.scopeDir(params.scope), params.ref.slice(7, 9));
  }

  private async readMeta(params: { scope: string; ref: string }): Promise<BlobInfo | null> {
    const raw = await readIfExists(join(this.shardDir(params), `${params.ref}.json`));
    if (!raw) return null;
    const meta = JSON.parse(new TextDecoder().decode(raw)) as BlobMeta;
    return {
      ref: params.ref,
      mediaType: meta.mediaType,
      size: meta.size,
      createdAt: meta.createdAt,
    };
  }

  private async writeAtomic(params: { path: string; data: Uint8Array | string }): Promise<void> {
    const fs = await loadFs();
    const tmp = `${params.path}.tmp-${crypto.randomUUID()}`;
    await fs.writeFile(tmp, params.data);
    await fs.rename(tmp, params.path);
  }
}

async function readIfExists(path: string): Promise<Uint8Array | null> {
  try {
    return await (await loadFs()).readFile(path);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return null;
    throw err;
  }
}

async function readdirIfExists(path: string): Promise<string[]> {
  try {
    return await (await loadFs()).readdir(path);
  } catch (err) {
    if ((err as NodeJS.ErrnoException).code === "ENOENT") return [];
    throw err;
  }
}
