// ---------------------------------------------------------------------------
// Message content in the chat: rendering a user message's text / image /
// file parts, and turning files the user attaches into parts.
//
// Attachments are uploaded to the server's blob store (`POST /api/blobs`)
// and sent as `blob` parts, so the turn's request and the thread's rows
// carry a ref instead of the bytes; a server without a blob store gets
// inline base64 parts. Blob parts are shown by fetching their bytes with
// the dashboard's credentials into an object URL: an `<img src>` cannot
// send the operator key the API wants.
// ---------------------------------------------------------------------------

import { createContext } from "preact";
import { useContext, useEffect, useState } from "preact/hooks";
import {
  contentText,
  filePart,
  imagePart,
  inlineMediaBytes,
  mediaParts,
  mediaPlaceholder,
  type BlobMediaSource,
  type MediaPart,
  type MessageContent,
} from "@promin/agent/browser";
import { api, ApiError } from "../../api/client.ts";

/**
 * Most bytes one message's attachments may carry (inline or uploaded):
 * the gateway's limit for a task's inline media
 * (`MAX_AGENT_TASK_MEDIA_BYTES`), so a model call stays a sane size.
 */
export const MAX_ATTACHMENT_BYTES = 10 * 1_048_576;

/** File types the composer offers: images and PDFs. */
export const ATTACHMENT_ACCEPT = "image/png,image/jpeg,image/gif,image/webp,application/pdf";

/**
 * The namespace the blob parts below the provider belong to: a blob ref
 * resolves only in the namespace it was stored in.
 */
export const BlobNamespace = createContext<string | undefined>(undefined);

/** Read a picked file into an inline image part (images) or file part (anything else). */
export async function readAttachment(file: File): Promise<MediaPart> {
  const bytes = new Uint8Array(await file.arrayBuffer());
  let binary = "";
  for (let i = 0; i < bytes.length; i += 0x8000) {
    binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  }
  const data = btoa(binary);
  const mediaType = attachmentMediaType(file);
  return mediaType.startsWith("image/")
    ? imagePart({ data, mediaType, alt: file.name })
    : filePart({ data, mediaType, filename: file.name });
}

/**
 * Upload a picked file to the namespace's blob store and return a blob
 * part for it. Falls back to an inline part ({@link readAttachment}) when
 * the server has no blob store.
 */
export async function uploadAttachment(params: {
  file: File;
  namespaceId: string;
}): Promise<MediaPart> {
  const { file, namespaceId } = params;
  const mediaType = attachmentMediaType(file);
  let blob: BlobMediaSource;
  try {
    const info = await api.uploadBlob({ namespaceId, data: file, mediaType });
    blob = { type: "blob", ref: info.ref, mediaType: info.mediaType, size: info.size };
  } catch (err) {
    // The route is not mounted: this server keeps attachments inline.
    if (err instanceof ApiError && err.status === 404 && err.code === "not_found") {
      return readAttachment(file);
    }
    throw err;
  }
  return mediaType.startsWith("image/")
    ? imagePart({ blob, alt: file.name })
    : filePart({ blob, filename: file.name });
}

function attachmentMediaType(file: File): string {
  return file.type || "application/octet-stream";
}

/** Total bytes of attachments, inline or uploaded, to check against {@link MAX_ATTACHMENT_BYTES}. */
export function attachmentBytes(parts: ReadonlyArray<MediaPart>): number {
  let blobBytes = 0;
  for (const part of parts) {
    if (part.source.type === "blob") blobBytes += part.source.size ?? 0;
  }
  return inlineMediaBytes(parts) + blobBytes;
}

/**
 * Media types shown from an object URL as they are. An object URL has the
 * dashboard's origin, so anything a browser could run when opened (SVG,
 * HTML, ...) is only offered as a download, retyped as opaque bytes.
 */
const DISPLAYABLE_MEDIA_TYPES: ReadonlySet<string> = new Set([
  "image/png",
  "image/jpeg",
  "image/gif",
  "image/webp",
]);

function displayable(mediaType: string): boolean {
  return DISPLAYABLE_MEDIA_TYPES.has(mediaType.toLowerCase());
}

/**
 * An object URL of a blob's bytes, fetched with the dashboard's
 * credentials; revoked on unmount. Bytes that are not a displayable image
 * get an `application/octet-stream` URL. `undefined` while loading, `null`
 * when the fetch failed (deleted blob, no access).
 */
function useBlobObjectUrl(params: {
  source: BlobMediaSource;
  namespaceId: string | undefined;
}): string | null | undefined {
  const { source, namespaceId } = params;
  const [url, setUrl] = useState<string | null | undefined>(undefined);
  useEffect(() => {
    if (namespaceId === undefined) {
      setUrl(null);
      return;
    }
    let cancelled = false;
    let created: string | undefined;
    setUrl(undefined);
    api
      .fetchBlob({ namespaceId, ref: source.ref })
      .then((blob) => {
        if (cancelled) return;
        const safe = displayable(blob.type)
          ? blob
          : new Blob([blob], { type: "application/octet-stream" });
        created = URL.createObjectURL(safe);
        setUrl(created);
      })
      .catch(() => {
        if (!cancelled) setUrl(null);
      });
    return () => {
      cancelled = true;
      if (created !== undefined) URL.revokeObjectURL(created);
    };
  }, [source.ref, namespaceId]);
  return url;
}

/** Where the browser can load an inline or `url` media part from. */
function directSrc(part: MediaPart): string | undefined {
  const { source } = part;
  if (source.type === "url") return source.url;
  if (source.type === "base64") return `data:${source.mediaType};base64,${source.data}`;
  return undefined;
}

/** A user message's content: its text, then its images (thumbnails) and files (chips). */
export function MessageContentView({ content }: { content: MessageContent }) {
  if (typeof content === "string") return <>{content}</>;
  const text = contentText(content);
  const media = mediaParts(content);
  return (
    <>
      {text}
      {media.length > 0 && (
        <span class={`flex flex-wrap gap-1 ${text ? "mt-1" : ""}`}>
          {media.map((part, i) => (
            <MediaChip key={i} part={part} />
          ))}
        </span>
      )}
    </>
  );
}

function MediaChip({ part }: { part: MediaPart }) {
  if (part.source.type === "blob") return <BlobChip part={part} source={part.source} />;
  return <MediaView part={part} src={directSrc(part)} />;
}

/** A blob part, shown from an object URL of its bytes. */
function BlobChip({ part, source }: { part: MediaPart; source: BlobMediaSource }) {
  const namespaceId = useContext(BlobNamespace);
  const url = useBlobObjectUrl({ source, namespaceId });
  if (url === undefined) {
    return (
      <span class="badge badge-ghost gap-1 font-mono text-[11px]" title="Loading attachment">
        {mediaPlaceholder(part)}
      </span>
    );
  }
  if (url === null) {
    return (
      <span
        class="badge badge-ghost gap-1 font-mono text-[11px] line-through opacity-60"
        title={`Attachment unavailable (${source.ref})`}
      >
        {mediaPlaceholder(part)}
      </span>
    );
  }
  if (part.type === "image" && displayable(source.mediaType)) {
    return <MediaView part={part} src={url} />;
  }
  return <MediaView part={part} src={url} downloadOnly />;
}

/**
 * An image thumbnail linking to the full image, or a file download chip.
 * `downloadOnly`: always a download chip that never opens a tab.
 */
function MediaView({
  part,
  src,
  downloadOnly = false,
}: {
  part: MediaPart;
  src: string | undefined;
  downloadOnly?: boolean;
}) {
  const label = mediaPlaceholder(part);
  if (part.type === "image" && !downloadOnly) {
    return (
      <a href={src} target="_blank" rel="noreferrer" title={label}>
        <img
          src={src}
          alt={part.alt ?? "image"}
          class="max-h-40 max-w-[16rem] rounded border border-base-content/10 bg-base-100"
        />
      </a>
    );
  }
  return (
    <a
      href={src}
      download={(part.type === "file" ? part.filename : part.alt) ?? part.type}
      {...(!downloadOnly && { target: "_blank", rel: "noreferrer" })}
      class="badge badge-ghost gap-1 font-mono text-[11px]"
      title={`Download ${part.source.mediaType ?? "file"}`}
    >
      ⤓ {label}
    </a>
  );
}

/** The composer's pending attachments, each removable before sending. */
export function AttachmentList({
  parts,
  onRemove,
}: {
  parts: ReadonlyArray<MediaPart>;
  onRemove: (index: number) => void;
}) {
  if (parts.length === 0) return null;
  return (
    <div class="flex flex-wrap gap-1 px-3 pt-2">
      {parts.map((part, i) => (
        <span key={i} class="badge badge-outline gap-1 text-[11px]">
          {mediaPlaceholder(part)}
          <button
            class="hover:text-error"
            onClick={() => onRemove(i)}
            title="Remove attachment"
            aria-label="Remove attachment"
          >
            ✕
          </button>
        </span>
      ))}
    </div>
  );
}
