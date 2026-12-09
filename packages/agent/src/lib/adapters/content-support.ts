// ---------------------------------------------------------------------------
// What image and file parts an adapter (or the server behind it) accepts,
// and the typed error an adapter throws for one it can't send. Adapters
// check every media part before the request leaves, so a part is never
// silently dropped and an unsupported one fails fast without a retry.
// ---------------------------------------------------------------------------

import type { Base64MediaSource, MediaPart, UrlMediaSource } from "../content-part.ts";

/** Which sources and media types one kind of part (image or file) may use. */
export interface MediaSupport {
  /** Inline base64 bytes are accepted. */
  readonly base64: boolean;
  /** `http(s)` URLs the provider fetches itself are accepted. */
  readonly url: boolean;
  /**
   * Accepted media types. A URL source without a media type passes (the
   * provider decides). Omitted: any media type.
   */
  readonly mediaTypes?: ReadonlyArray<string>;
}

/**
 * The image and file parts an adapter sends. A kind left out is refused
 * with {@link UnsupportedContentError}.
 */
export interface ContentSupport {
  readonly image?: MediaSupport;
  readonly file?: MediaSupport;
}

/** Image media types every vision-capable provider here accepts. */
export const COMMON_IMAGE_MEDIA_TYPES: ReadonlyArray<string> = [
  "image/png",
  "image/jpeg",
  "image/gif",
  "image/webp",
];

/**
 * A message part the adapter (or its model/server) cannot send: an image
 * to a provider without vision input, a file where only images are taken,
 * a URL where only inline bytes are, or an unsupported media type.
 * Raised before the request is made. `classifyLLMError` reports it as
 * `permanent`, so it is never retried.
 */
export class UnsupportedContentError extends Error {
  /** Adapter that refused the part, e.g. `"ollama"`. */
  readonly provider: string;
  /** The refused part's kind. */
  readonly partType: MediaPart["type"];
  /** How the refused part gives its bytes. */
  readonly sourceType: MediaPart["source"]["type"];
  /** The refused part's media type, when it has one. */
  readonly mediaType: string | undefined;

  constructor(args: { provider: string; part: MediaPart; reason: string }) {
    super(`${args.provider} cannot accept this ${args.part.type} part: ${args.reason}`);
    this.name = "UnsupportedContentError";
    this.provider = args.provider;
    this.partType = args.part.type;
    this.sourceType = args.part.source.type;
    this.mediaType = args.part.source.mediaType;
  }
}

/** Throw {@link UnsupportedContentError} unless `support` accepts `part`. */
export function assertMediaSupported(params: {
  provider: string;
  support: ContentSupport;
  part: MediaPart;
}): void {
  const { provider, support, part } = params;
  const kind = part.type === "image" ? support.image : support.file;
  const refuse = (reason: string): never => {
    throw new UnsupportedContentError({ provider, part, reason });
  };
  if (!kind) return refuse(`${part.type} input is not supported`);
  const { source } = part;
  if (source.type === "blob") {
    return refuse(
      "blob sources must be resolved to inline bytes first: give the LocalAgent `blobs`, or wrap the provider with blobResolvingLLM",
    );
  }
  if (source.type === "base64" && !kind.base64) {
    return refuse(`inline (base64) ${part.type}s are not supported; pass a URL`);
  }
  if (source.type === "url" && !kind.url) {
    return refuse(`${part.type} URLs are not supported; pass the bytes inline (base64)`);
  }
  if (
    kind.mediaTypes !== undefined &&
    source.mediaType !== undefined &&
    !kind.mediaTypes.includes(source.mediaType)
  ) {
    return refuse(
      `media type ${source.mediaType} is not supported (accepted: ${kind.mediaTypes.join(", ")})`,
    );
  }
}

/** A `data:` URL for inline bytes, as OpenAI-compatible APIs take them. */
export function dataUrl(source: Base64MediaSource): string {
  return `data:${source.mediaType};base64,${source.data}`;
}

/**
 * The part's source after {@link assertMediaSupported} accepted it: inline
 * bytes or a URL, never an unresolved blob.
 */
export function sendableSource(params: {
  provider: string;
  part: MediaPart;
}): Base64MediaSource | UrlMediaSource {
  const { source } = params.part;
  if (source.type === "blob") {
    throw new UnsupportedContentError({
      provider: params.provider,
      part: params.part,
      reason: "blob sources must be resolved to inline bytes first",
    });
  }
  return source;
}
