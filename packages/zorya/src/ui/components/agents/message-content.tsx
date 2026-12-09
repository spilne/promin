// ---------------------------------------------------------------------------
// Message content in the chat: rendering a user message's text / image /
// file parts, and turning files the user attaches into parts.
// ---------------------------------------------------------------------------

import {
  contentText,
  filePart,
  imagePart,
  inlineMediaBytes,
  mediaParts,
  mediaPlaceholder,
  type MediaPart,
  type MessageContent,
} from "@promin/agent/browser";

/**
 * Most inline bytes one message's attachments may carry — the gateway's
 * limit for a task (`MAX_AGENT_TASK_MEDIA_BYTES`).
 */
export const MAX_ATTACHMENT_BYTES = 10 * 1_048_576;

/** File types the composer offers: images and PDFs. */
export const ATTACHMENT_ACCEPT = "image/png,image/jpeg,image/gif,image/webp,application/pdf";

/** Read a picked file into an image part (images) or a file part (anything else). */
export async function readAttachment(file: File): Promise<MediaPart> {
  const bytes = new Uint8Array(await file.arrayBuffer());
  let binary = "";
  for (let i = 0; i < bytes.length; i += 0x8000) {
    binary += String.fromCharCode(...bytes.subarray(i, i + 0x8000));
  }
  const data = btoa(binary);
  const mediaType = file.type || "application/octet-stream";
  return mediaType.startsWith("image/")
    ? imagePart({ data, mediaType, alt: file.name })
    : filePart({ data, mediaType, filename: file.name });
}

/** Total inline bytes of attachments, to check against {@link MAX_ATTACHMENT_BYTES}. */
export function attachmentBytes(parts: ReadonlyArray<MediaPart>): number {
  return inlineMediaBytes(parts);
}

/** Where the browser can load a media part from: its URL, or a `data:` URL of its bytes. */
function mediaSrc(part: MediaPart): string {
  const { source } = part;
  return source.type === "url" ? source.url : `data:${source.mediaType};base64,${source.data}`;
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
  const label = mediaPlaceholder(part);
  if (part.type === "image") {
    return (
      <a href={mediaSrc(part)} target="_blank" rel="noreferrer" title={label}>
        <img
          src={mediaSrc(part)}
          alt={part.alt ?? "image"}
          class="max-h-40 max-w-[16rem] rounded border border-base-content/10 bg-base-100"
        />
      </a>
    );
  }
  return (
    <a
      href={mediaSrc(part)}
      download={part.filename ?? "file"}
      target="_blank"
      rel="noreferrer"
      class="badge badge-ghost gap-1 font-mono text-[11px]"
      title={part.source.mediaType ?? "file"}
    >
      {label}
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
