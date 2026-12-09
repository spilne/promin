// ---------------------------------------------------------------------------
// Typed message content parts: text, images and files (e.g. PDFs).
//
// A user message's content is either a plain string (the common, cheap
// case) or a non-empty array of parts. Images and files carry their bytes
// inline (base64 + media type) or point at them by URL. Adapters map parts
// to each provider's native format and throw `UnsupportedContentError` for
// a part the provider cannot take, so content is never silently dropped.
//
// Helpers (text views, constructors, estimates) live in `content-text.ts`.
//
// Inline media is stored wherever the message is: the thread's message row,
// the turn's workflow input, and the input of every later turn whose loaded
// history still holds the message. A `blob` source instead names bytes in a
// `BlobStore` (`@promin/workflow`) by content ref, so those places hold only
// the ref; a `LocalAgent` given `blobs` moves inline media there itself and
// reads it back just before each model call (`blob-media.ts`).
// ---------------------------------------------------------------------------

import { z } from "zod";

const MEDIA_TYPE = /^[\w.+-]+\/[\w.+-]+$/;

/** Bytes given inline: base64 (no `data:` prefix) plus their IANA media type. */
export const Base64MediaSourceSchema = z
  .object({
    type: z.literal("base64"),
    mediaType: z.string().regex(MEDIA_TYPE, "expected a media type such as image/png"),
    data: z.base64().min(1),
  })
  .strict();

/** Bytes the provider fetches from an `http(s)` URL. */
export const UrlMediaSourceSchema = z
  .object({
    type: z.literal("url"),
    url: z.url({ protocol: /^https?$/ }),
    /** Media type, when known. Some providers need it for files. */
    mediaType: z.string().regex(MEDIA_TYPE).optional(),
  })
  .strict();

/**
 * Bytes held in a `BlobStore` under their content ref (`sha256-<hex>`), in
 * the scope of the run's namespace. Resolved to inline bytes before the
 * provider sees the message.
 */
export const BlobMediaSourceSchema = z
  .object({
    type: z.literal("blob"),
    ref: z.string().regex(/^sha256-[0-9a-f]{64}$/, "expected a blob ref (sha256-<64 hex>)"),
    mediaType: z.string().regex(MEDIA_TYPE, "expected a media type such as image/png"),
    /** Size in bytes, when known. */
    size: z.number().int().nonnegative().optional(),
  })
  .strict();

/** Where an image's or file's bytes come from. */
export const MediaSourceSchema = z.discriminatedUnion("type", [
  Base64MediaSourceSchema,
  UrlMediaSourceSchema,
  BlobMediaSourceSchema,
]);

export const TextPartSchema = z.object({ type: z.literal("text"), text: z.string() }).strict();

export const ImagePartSchema = z
  .object({
    type: z.literal("image"),
    source: MediaSourceSchema,
    /** Short description, used as the image's placeholder in text-only views and summaries. */
    alt: z.string().max(1_000).optional(),
  })
  .strict()
  .refine((p) => p.source.mediaType === undefined || p.source.mediaType.startsWith("image/"), {
    message: "an image part's media type must be image/*",
    path: ["source", "mediaType"],
  });

export const FilePartSchema = z
  .object({
    type: z.literal("file"),
    source: MediaSourceSchema,
    /** File name shown to the model where the provider supports it, and in placeholders. */
    filename: z.string().min(1).max(256).optional(),
  })
  .strict();

export const ContentPartSchema = z.union([TextPartSchema, ImagePartSchema, FilePartSchema]);

/** A user message's content: a plain string, or a non-empty list of parts. */
export const MessageContentSchema = z.union([
  z.string(),
  z.array(ContentPartSchema).min(1).readonly(),
]);

export type Base64MediaSource = z.infer<typeof Base64MediaSourceSchema>;
export type UrlMediaSource = z.infer<typeof UrlMediaSourceSchema>;
export type BlobMediaSource = z.infer<typeof BlobMediaSourceSchema>;
export type MediaSource = z.infer<typeof MediaSourceSchema>;
export type TextPart = z.infer<typeof TextPartSchema>;
export type ImagePart = z.infer<typeof ImagePartSchema>;
export type FilePart = z.infer<typeof FilePartSchema>;
export type ContentPart = z.infer<typeof ContentPartSchema>;
export type MessageContent = z.infer<typeof MessageContentSchema>;
export type MediaPart = ImagePart | FilePart;
