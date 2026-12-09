// ---------------------------------------------------------------------------
// Content-addressed blob storage: bytes too large or too reused to live in
// a database row or a workflow journal (chat attachments, generated files,
// exported datasets). Callers keep a `BlobInfo` (or just its `ref`) and
// fetch the bytes back when they need them.
//
// A ref is the SHA-256 of the bytes, so storing the same bytes twice in a
// scope stores them once and returns the same ref. Blobs are immutable:
// there is no update, only put and delete. Every blob lives in a `scope`
// (a tenant or namespace id, `""` by default); a ref resolves only in the
// scope it was put in, so one tenant cannot read another's blob by ref.
//
// Implementations: `InMemoryBlobStore`, `FileSystemBlobStore`,
// `S3BlobStore` (here), `PostgresBlobStore` (`@promin/postgres`) and
// `SqliteBlobStore` (`@promin/sqlite`). All pass `blobStoreTestSuite`
// from `@promin/workflow/testing`.
// ---------------------------------------------------------------------------

/** What a store knows about one blob. */
export interface BlobInfo {
  /** Content address: `sha256-` plus the lowercase hex SHA-256 of the bytes. */
  readonly ref: string;
  /** IANA media type given when the blob was first put. */
  readonly mediaType: string;
  /** Size in bytes. */
  readonly size: number;
  /** When the blob was first put (epoch ms). */
  readonly createdAt: number;
}

/** A blob's metadata and bytes. */
export interface StoredBlob {
  readonly info: BlobInfo;
  readonly data: Uint8Array;
}

/** One page of `BlobStore.list`. */
export interface BlobPage {
  /** Blobs ordered by ref. */
  readonly blobs: ReadonlyArray<BlobInfo>;
  /** Pass as `after` for the next page. Absent on the last page. */
  readonly next?: string;
}

export interface BlobStore {
  /**
   * Store bytes and return their info. Putting bytes the scope already
   * holds stores nothing and returns the existing info (its first media
   * type and `createdAt`).
   */
  put(params: { scope?: string; data: Uint8Array; mediaType: string }): Promise<BlobInfo>;
  /** The blob's info and bytes, or `null` when the scope has no such ref. */
  get(params: { scope?: string; ref: string }): Promise<StoredBlob | null>;
  /** The blob's info without its bytes, or `null`. */
  head(params: { scope?: string; ref: string }): Promise<BlobInfo | null>;
  /**
   * Remove a blob. Returns whether it existed. Refs are shared by every
   * holder of the same bytes in the scope, so delete only what nothing
   * else references.
   */
  delete(params: { scope?: string; ref: string }): Promise<boolean>;
  /**
   * A page of the scope's blobs ordered by ref, optionally only those put
   * before `createdBefore` (epoch ms): the input to retention sweeps.
   */
  list(params: {
    scope?: string;
    createdBefore?: number;
    after?: string;
    limit?: number;
  }): Promise<BlobPage>;
}

/** Default and maximum page size of `BlobStore.list`. */
export const DEFAULT_BLOB_LIST_LIMIT = 100;
export const MAX_BLOB_LIST_LIMIT = 1_000;

const REF = /^sha256-[0-9a-f]{64}$/;
const MEDIA_TYPE = /^[\w.+-]+\/[\w.+-]+$/;
const MAX_SCOPE_LENGTH = 256;

/** A ref that is not `sha256-<64 hex>`, a bad scope or a bad media type. */
export class InvalidBlobInputError extends Error {
  readonly _tag = "InvalidBlobInputError" as const;
  constructor(message: string) {
    super(message);
    this.name = "InvalidBlobInputError";
  }
}

/** Whether `value` is a well-formed blob ref. */
export function isBlobRef(value: string): boolean {
  return REF.test(value);
}

/** Throw {@link InvalidBlobInputError} unless `ref` is well formed. */
export function assertBlobRef(ref: string): void {
  if (!REF.test(ref)) throw new InvalidBlobInputError(`invalid blob ref: ${JSON.stringify(ref)}`);
}

/** The scope a call addresses: `""` when omitted. Throws when too long. */
export function blobScope(scope: string | undefined): string {
  const s = scope ?? "";
  if (s.length > MAX_SCOPE_LENGTH) {
    throw new InvalidBlobInputError(`blob scope longer than ${MAX_SCOPE_LENGTH} characters`);
  }
  return s;
}

/** Throw {@link InvalidBlobInputError} unless `mediaType` looks like `type/subtype`. */
export function assertBlobMediaType(mediaType: string): void {
  if (!MEDIA_TYPE.test(mediaType)) {
    throw new InvalidBlobInputError(`invalid media type: ${JSON.stringify(mediaType)}`);
  }
}

/** The ref of `data`: `sha256-` plus the hex SHA-256 digest. */
export async function computeBlobRef(data: Uint8Array): Promise<string> {
  const digest = await crypto.subtle.digest("SHA-256", data as Uint8Array<ArrayBuffer>);
  let hex = "";
  for (const byte of new Uint8Array(digest)) hex += byte.toString(16).padStart(2, "0");
  return `sha256-${hex}`;
}

/** `limit` clamped to `1..MAX_BLOB_LIST_LIMIT`, default `DEFAULT_BLOB_LIST_LIMIT`. */
export function blobListLimit(limit: number | undefined): number {
  if (limit === undefined) return DEFAULT_BLOB_LIST_LIMIT;
  return Math.max(1, Math.min(MAX_BLOB_LIST_LIMIT, Math.floor(limit)));
}

/** Validate a list call's `after` cursor (a ref) when given. */
export function assertBlobCursor(after: string | undefined): void {
  if (after !== undefined) assertBlobRef(after);
}
