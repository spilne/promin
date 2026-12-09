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
// history still holds the message. Use `url` sources for large or reused
// media.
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

/** Where an image's or file's bytes come from. */
export const MediaSourceSchema = z.discriminatedUnion("type", [
  Base64MediaSourceSchema,
  UrlMediaSourceSchema,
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
export type MediaSource = z.infer<typeof MediaSourceSchema>;
export type TextPart = z.infer<typeof TextPartSchema>;
export type ImagePart = z.infer<typeof ImagePartSchema>;
export type FilePart = z.infer<typeof FilePartSchema>;
export type ContentPart = z.infer<typeof ContentPartSchema>;
export type MessageContent = z.infer<typeof MessageContentSchema>;
export type MediaPart = ImagePart | FilePart;
