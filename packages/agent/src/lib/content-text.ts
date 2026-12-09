// ---------------------------------------------------------------------------
// Helpers over message content (`content-part.ts`): constructors, text
// views with placeholders for images and files, equality and estimates.
// Pure and free of runtime dependencies, so browser bundles can use them
// (`@promin/agent/browser`) without pulling in the schemas.
// ---------------------------------------------------------------------------

import type {
  ContentPart,
  FilePart,
  ImagePart,
  MediaPart,
  MediaSource,
  MessageContent,
  TextPart,
} from "./content-part.ts";

/**
 * Rough prompt tokens for one image. Providers bill images by resolution
 * (roughly 1.6k tokens for a ~1 megapixel image); budgets use this flat
 * estimate because the engine never decodes the image.
 */
export const IMAGE_TOKEN_ESTIMATE = 1_600;

/** Rough prompt tokens for one file (a few PDF pages of text plus page images). */
export const FILE_TOKEN_ESTIMATE = 4_000;

/** A text part. */
export function textPart(text: string): TextPart {
  return { type: "text", text };
}

/** A blob a `BlobStore` returned: its ref, media type and size. */
export interface BlobPartSource {
  readonly ref: string;
  readonly mediaType: string;
  readonly size?: number;
}

/**
 * An image part, inline (`data` base64 + `mediaType`), by `url`, or by
 * `blob` (the `BlobInfo` a `BlobStore` returned).
 *
 * @example
 * ```ts
 * imagePart({ data: pngBase64, mediaType: "image/png", alt: "invoice scan" });
 * imagePart({ url: "https://example.com/chart.png" });
 * imagePart({ blob: await blobs.put({ data: pngBytes, mediaType: "image/png" }) });
 * ```
 */
export function imagePart(
  params:
    | { readonly data: string; readonly mediaType: string; readonly alt?: string }
    | { readonly url: string; readonly mediaType?: string; readonly alt?: string }
    | { readonly blob: BlobPartSource; readonly alt?: string },
): ImagePart {
  return {
    type: "image",
    source: mediaSource(params),
    ...(params.alt !== undefined && { alt: params.alt }),
  };
}

/**
 * A file part (e.g. a PDF), inline (`data` base64 + `mediaType`), by `url`,
 * or by `blob`.
 *
 * @example
 * ```ts
 * filePart({ data: pdfBase64, mediaType: "application/pdf", filename: "report.pdf" });
 * ```
 */
export function filePart(
  params:
    | { readonly data: string; readonly mediaType: string; readonly filename?: string }
    | { readonly url: string; readonly mediaType?: string; readonly filename?: string }
    | { readonly blob: BlobPartSource; readonly filename?: string },
): FilePart {
  return {
    type: "file",
    source: mediaSource(params),
    ...(params.filename !== undefined && { filename: params.filename }),
  };
}

function mediaSource(
  params:
    | { readonly data: string; readonly mediaType: string }
    | { readonly url: string; readonly mediaType?: string }
    | { readonly blob: BlobPartSource },
): MediaSource {
  if ("data" in params) return { type: "base64", mediaType: params.mediaType, data: params.data };
  if ("blob" in params) {
    const { ref, mediaType, size } = params.blob;
    return { type: "blob", ref, mediaType, ...(size !== undefined && { size }) };
  }
  return {
    type: "url",
    url: params.url,
    ...(params.mediaType !== undefined && { mediaType: params.mediaType }),
  };
}

/** The content's text: the string itself, or its text parts joined by newlines. */
export function contentText(content: MessageContent): string {
  if (typeof content === "string") return content;
  return content
    .filter((p): p is TextPart => p.type === "text")
    .map((p) => p.text)
    .join("\n");
}

/** A short text placeholder for an image or file part, e.g. `[image: invoice scan]`. */
export function mediaPlaceholder(part: MediaPart): string {
  const label = part.type === "image" ? part.alt : part.filename;
  return label ? `[${part.type}: ${label}]` : `[${part.type}]`;
}

/**
 * The content as text, with a placeholder for every image or file part —
 * for summaries, search indexes, logs and other text-only views.
 */
export function describeContent(content: MessageContent): string {
  if (typeof content === "string") return content;
  return content.map((p) => (p.type === "text" ? p.text : mediaPlaceholder(p))).join("\n");
}

/** The content's image and file parts. */
export function mediaParts(content: MessageContent): MediaPart[] {
  if (typeof content === "string") return [];
  return content.filter((p): p is MediaPart => p.type !== "text");
}

/** Whether the content carries any image or file part. */
export function hasMediaParts(content: MessageContent): boolean {
  return typeof content !== "string" && content.some((p) => p.type !== "text");
}

/** Prefix the content's text with `prefix` (and a space), keeping its media parts. */
export function prependText(params: { content: MessageContent; prefix: string }): MessageContent {
  const { content, prefix } = params;
  if (typeof content === "string") return `${prefix} ${content}`;
  return [textPart(prefix), ...content];
}

/**
 * Whether two contents are the same: same text, same parts in the same
 * order (key order inside a part does not matter).
 */
export function contentEquals(a: MessageContent, b: MessageContent): boolean {
  if (typeof a === "string" || typeof b === "string") return a === b;
  return contentKey(a) === contentKey(b);
}

/**
 * A stable string identifying a content, for digests and equality: the
 * string itself, or a marked canonical JSON form of the parts
 * (independent of key order, never equal to a string content's key).
 * Two contents are equal exactly when their keys are.
 */
export function contentKey(content: MessageContent): string {
  if (typeof content === "string") return content;
  return `\u0000parts:${JSON.stringify(content.map(canonicalPart))}`;
}

function canonicalPart(part: ContentPart): unknown[] {
  if (part.type === "text") return [part.type, part.text];
  const { source } = part;
  const src =
    source.type === "base64"
      ? [source.type, source.mediaType, source.data]
      : source.type === "blob"
        ? [source.type, source.ref, source.mediaType]
        : [source.type, source.url, source.mediaType ?? null];
  return [part.type, src, (part.type === "image" ? part.alt : part.filename) ?? null];
}

/**
 * Estimated prompt tokens for a content: ~4 characters per token for text,
 * plus a flat {@link IMAGE_TOKEN_ESTIMATE} / {@link FILE_TOKEN_ESTIMATE}
 * per image / file. Inline bytes are not counted as text.
 */
export function estimateContentTokens(content: MessageContent | null | undefined): number {
  if (content === null || content === undefined) return 0;
  if (typeof content === "string") return Math.ceil(content.length / 4);
  let tokens = 0;
  for (const part of content) {
    if (part.type === "text") tokens += Math.ceil(part.text.length / 4);
    else tokens += part.type === "image" ? IMAGE_TOKEN_ESTIMATE : FILE_TOKEN_ESTIMATE;
  }
  return tokens;
}

/** Inline bytes the content carries, as decoded byte counts (≈ base64 length × 3/4). */
export function inlineMediaBytes(content: MessageContent): number {
  let bytes = 0;
  for (const part of mediaParts(content)) {
    if (part.source.type === "base64") bytes += Math.floor((part.source.data.length * 3) / 4);
  }
  return bytes;
}
