// ---------------------------------------------------------------------------
// Blob API — upload and download the bytes behind `blob` media parts (chat
// attachments), over the server's `BlobStore` (`ZoryaServerConfig.blobs`).
//
//   POST /api/blobs?namespaceId=        — the raw body is the bytes, the
//                                         `Content-Type` their media type;
//                                         201 with the `BlobInfo`
//   GET  /api/blobs/:ref?namespaceId=   — the bytes
//   HEAD /api/blobs/:ref?namespaceId=   — the headers of the bytes
//
// A blob's scope is its namespace: a ref resolves only in the namespace it
// was put in (404 otherwise), the same scope a LocalAgent offloads a turn's
// inline media into. Uploading needs the right to send a chat turn in the
// namespace (`thread:send`), downloading the right to read a thread's
// messages (`thread:read`); with an `authorizeScope` hook the caller must
// also be allowed to act in the namespace.
//
// Downloads are served so a browser never runs them: `nosniff`, a sandboxing
// CSP, and `Content-Disposition: attachment` for anything but a raster
// image. Blobs are immutable, so the ETag is the ref and the response may be
// cached for a year.
//
// Without a store the routes are not mounted and answer 404.
// ---------------------------------------------------------------------------

import {
  InvalidBlobInputError,
  isBlobRef,
  type BlobInfo,
  type BlobStore,
  type NamespaceRegistry,
} from "@promin/workflow";
import { assertBlobMediaType, blobScope } from "@promin/workflow/storage-kit";
import { created, jsonError } from "../router.ts";
import { requireActiveNamespace } from "../namespace-guard.ts";
import type { ScopeAuthorizer } from "./agent-gateway-kit.ts";

export type { BlobInfo };

export interface BlobRouteDeps {
  readonly blobs: BlobStore;
  /** Binds the namespace a request names to its caller. See `ScopeAuthorizer`. */
  readonly authorizeScope?: ScopeAuthorizer;
  /**
   * When set, uploading needs a registered, active namespace (404
   * `namespace_not_found`, 409 `namespace_archived`). Downloads are not
   * checked, so an archived namespace's attachments stay readable.
   */
  readonly namespaces?: NamespaceRegistry;
}

/** Media types served inline: raster images a browser only ever displays. */
const INLINE_MEDIA_TYPES: ReadonlySet<string> = new Set([
  "image/png",
  "image/jpeg",
  "image/gif",
  "image/webp",
]);

/** `Cache-Control` of a download: blobs never change under their ref. */
const IMMUTABLE_CACHE = "private, max-age=31536000, immutable";

/** The media type of a `Content-Type` header: its `type/subtype`, lowercased, parameters dropped. */
function blobMediaType(header: string | null): string | undefined {
  if (header === null) return undefined;
  const mediaType = header.split(";")[0]!.trim().toLowerCase();
  return mediaType === "" ? undefined : mediaType;
}

/** Whether a blob of `mediaType` is served inline rather than as an attachment. */
function servesInline(mediaType: string): boolean {
  return INLINE_MEDIA_TYPES.has(mediaType.toLowerCase());
}

/**
 * The namespace a request names (`?namespaceId=`), after the scope check;
 * a response when it is missing or the caller may not act in it.
 */
async function requestNamespace(params: {
  readonly deps: BlobRouteDeps;
  readonly req: Request;
}): Promise<string | Response> {
  const { deps, req } = params;
  const namespaceId = new URL(req.url).searchParams.get("namespaceId");
  if (namespaceId === null || namespaceId.length === 0) {
    return jsonError(400, "missing_namespaceId");
  }
  const invalid = refusal({ check: () => blobScope(namespaceId), code: "invalid_namespaceId" });
  if (invalid) return invalid;
  if (deps.authorizeScope) {
    const allowed = await deps.authorizeScope({ req, scope: { namespaceId } });
    if (!allowed) return jsonError(403, "scope_forbidden");
  }
  return namespaceId;
}

/** `POST /api/blobs` — store the request body; 201 with its `BlobInfo`. */
export function uploadBlob(deps: BlobRouteDeps) {
  return async (req: Request): Promise<Response> => {
    const namespaceId = await requestNamespace({ deps, req });
    if (namespaceId instanceof Response) return namespaceId;
    const mediaType = blobMediaType(req.headers.get("content-type"));
    if (mediaType === undefined) {
      return jsonError(400, "missing_media_type", "Send the media type as Content-Type.");
    }
    const invalid = refusal({
      check: () => assertBlobMediaType(mediaType),
      code: "invalid_media_type",
    });
    if (invalid) return invalid;
    await requireActiveNamespace({ registry: deps.namespaces, namespace: namespaceId });
    const data = new Uint8Array(await req.arrayBuffer());
    if (data.byteLength === 0) return jsonError(400, "missing_body", "The body is empty.");
    const info = await deps.blobs.put({ scope: namespaceId, data, mediaType });
    return created(info);
  };
}

/** `GET` and `HEAD /api/blobs/:ref` — the blob's bytes (GET) or only their headers (HEAD). */
export function downloadBlob(deps: BlobRouteDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const ref = params.ref ?? "";
    if (!isBlobRef(ref)) return jsonError(400, "invalid_blob_ref", "Expected sha256-<64 hex>.");
    const namespaceId = await requestNamespace({ deps, req });
    if (namespaceId instanceof Response) return namespaceId;
    const etag = `"${ref}"`;
    if (req.method === "HEAD") {
      const info = await deps.blobs.head({ scope: namespaceId, ref });
      if (!info) return blobNotFound();
      return new Response(null, { status: 200, headers: blobHeaders({ info, etag }) });
    }
    // The ETag is the ref: a cached copy is current as long as the blob exists.
    if (matchesEtag({ header: req.headers.get("if-none-match"), etag })) {
      const info = await deps.blobs.head({ scope: namespaceId, ref });
      if (!info) return blobNotFound();
      return new Response(null, {
        status: 304,
        headers: { etag, "cache-control": IMMUTABLE_CACHE },
      });
    }
    const blob = await deps.blobs.get({ scope: namespaceId, ref });
    if (!blob) return blobNotFound();
    return new Response(ownBuffer(blob.data), {
      status: 200,
      headers: blobHeaders({ info: blob.info, etag }),
    });
  };
}

/** The bytes over a plain `ArrayBuffer` (a response body), copied only when shared memory backs them. */
function ownBuffer(data: Uint8Array): Uint8Array<ArrayBuffer> {
  const { buffer } = data;
  return buffer instanceof ArrayBuffer
    ? new Uint8Array(buffer, data.byteOffset, data.byteLength)
    : Uint8Array.from(data);
}

function blobNotFound(): Response {
  return jsonError(404, "blob_not_found");
}

/** A 400 with `code` when `check` throws `InvalidBlobInputError`, else null. */
function refusal(params: {
  readonly check: () => unknown;
  readonly code: string;
}): Response | null {
  try {
    params.check();
    return null;
  } catch (err) {
    if (err instanceof InvalidBlobInputError) return jsonError(400, params.code, err.message);
    throw err;
  }
}

function blobHeaders(params: { readonly info: BlobInfo; readonly etag: string }): Headers {
  const { info, etag } = params;
  return new Headers({
    "content-type": info.mediaType,
    "content-length": String(info.size),
    etag,
    "cache-control": IMMUTABLE_CACHE,
    "x-content-type-options": "nosniff",
    "content-security-policy": "sandbox; default-src 'none'",
    "content-disposition": servesInline(info.mediaType) ? "inline" : "attachment",
  });
}

/** Whether an `If-None-Match` header names `etag` (or `*`). */
function matchesEtag(params: { readonly header: string | null; readonly etag: string }): boolean {
  if (params.header === null) return false;
  return params.header
    .split(",")
    .map((tag) => tag.trim().replace(/^W\//, ""))
    .some((tag) => tag === "*" || tag === params.etag);
}
