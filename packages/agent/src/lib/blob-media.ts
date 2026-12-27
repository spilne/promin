// ---------------------------------------------------------------------------
// Media parts held in a `BlobStore` instead of inline.
//
// - `offloadInlineMedia` moves a content's inline (base64) images and files
//   into the store and swaps them for `blob` sources, so the message row,
//   the turn's workflow input and every later turn's input hold a ref
//   instead of the bytes. Refs are content hashes, so offloading the same
//   content twice gives the same refs: a retried turn still matches the
//   input it started with.
// - `resolveBlobMedia` does the reverse for the messages of one model call:
//   each `blob` source becomes inline bytes again, read through a bounded
//   cache because the same history is sent on every step of a turn. A blob
//   that is gone becomes a text placeholder, so a deleted attachment does
//   not break every later turn of its thread.
// - `blobResolvingLLM` wraps an `LLMProvider` with `resolveBlobMedia`, for
//   callers that call a provider directly. `LocalAgent` (`blobs`) does both
//   steps itself.
// ---------------------------------------------------------------------------

import type { BlobStore } from "@promin/workflow";
import type { ContentPart, MediaPart, MessageContent } from "./content-part.ts";
import type { LLMChatParams, LLMProvider, LLMResponse, LLMStreamChunk } from "./llm-provider.ts";
import type { Message } from "./message.ts";

/**
 * Inline media smaller than this (decoded bytes) stays inline by default:
 * a small icon costs less in the row than a blob read per model call.
 */
export const DEFAULT_OFFLOAD_MIN_BYTES = 8 * 1024;

/** Default byte budget of a {@link BlobBytesCache}. */
export const DEFAULT_BLOB_CACHE_BYTES = 64 * 1024 * 1024;

/**
 * Move the content's inline images and files of at least `minBytes`
 * (default {@link DEFAULT_OFFLOAD_MIN_BYTES}) into `blobs` under `scope`,
 * replacing each with a `blob` source. Returns `content` itself when
 * nothing qualifies.
 */
export async function offloadInlineMedia(params: {
  content: MessageContent;
  blobs: BlobStore;
  scope?: string;
  minBytes?: number;
}): Promise<MessageContent> {
  const { content, blobs } = params;
  if (typeof content === "string") return content;
  const minBytes = params.minBytes ?? DEFAULT_OFFLOAD_MIN_BYTES;
  let changed = false;
  const parts: ContentPart[] = [];
  for (const part of content) {
    if (part.type === "text" || part.source.type !== "base64") {
      parts.push(part);
      continue;
    }
    const data = Buffer.from(part.source.data, "base64");
    if (data.byteLength < minBytes) {
      parts.push(part);
      continue;
    }
    const info = await blobs.put({
      ...(params.scope !== undefined && { scope: params.scope }),
      data,
      mediaType: part.source.mediaType,
    });
    changed = true;
    parts.push({
      ...part,
      source: { type: "blob", ref: info.ref, mediaType: part.source.mediaType, size: info.size },
    } as MediaPart);
  }
  return changed ? parts : content;
}

/** {@link offloadInlineMedia} over every user message in `messages`. */
export async function offloadMessagesMedia(params: {
  messages: ReadonlyArray<Message>;
  blobs: BlobStore;
  scope?: string;
  minBytes?: number;
}): Promise<ReadonlyArray<Message>> {
  let changed = false;
  const out: Message[] = [];
  for (const message of params.messages) {
    if (message.role !== "user") {
      out.push(message);
      continue;
    }
    const content = await offloadInlineMedia({ ...params, content: message.content });
    if (content !== message.content) changed = true;
    out.push(content === message.content ? message : { ...message, content });
  }
  return changed ? out : params.messages;
}

/**
 * Base64 of recently read blobs, bounded by total size and evicted least
 * recently used first. Blobs are immutable, so a cached entry never goes
 * stale; a deleted blob may be served from the cache until evicted.
 */
export class BlobBytesCache {
  private readonly maxBytes: number;
  private readonly entries = new Map<string, string>();
  private bytes = 0;

  constructor(config: { maxBytes?: number } = {}) {
    this.maxBytes = config.maxBytes ?? DEFAULT_BLOB_CACHE_BYTES;
  }

  get(key: string): string | undefined {
    const value = this.entries.get(key);
    if (value === undefined) return undefined;
    // Re-insert to mark as most recently used.
    this.entries.delete(key);
    this.entries.set(key, value);
    return value;
  }

  set(params: { key: string; base64: string }): void {
    const { key, base64 } = params;
    if (base64.length > this.maxBytes) return;
    const prior = this.entries.get(key);
    if (prior !== undefined) {
      this.bytes -= prior.length;
      this.entries.delete(key);
    }
    this.entries.set(key, base64);
    this.bytes += base64.length;
    for (const [k, v] of this.entries) {
      if (this.bytes <= this.maxBytes) break;
      this.entries.delete(k);
      this.bytes -= v.length;
    }
  }
}

/**
 * Replace every `blob` source in user messages and tool results with inline bytes read
 * from `blobs` under `scope`. A blob the store no longer has becomes a text
 * placeholder such as `[image unavailable: chart]`. Returns `messages`
 * itself when no message holds a blob.
 */
export async function resolveBlobMedia(params: {
  messages: Message[];
  blobs: BlobStore;
  scope?: string;
  cache?: BlobBytesCache;
}): Promise<Message[]> {
  const { messages } = params;
  if (!messages.some(holdsBlob)) return messages;
  const out: Message[] = [];
  for (const message of messages) {
    if (!holdsBlob(message)) {
      out.push(message);
      continue;
    }
    const parts: ContentPart[] = [];
    for (const part of mediaOf(message)) parts.push(await resolvePart({ ...params, part }));
    if (message.role !== "tool") {
      out.push({ ...message, content: parts } as Message);
      continue;
    }
    // What is gone is told in the text of the result.
    const gone = parts.flatMap((part) => (part.type === "text" ? [part.text] : []));
    const media = parts.filter((part) => part.type !== "text");
    out.push({ ...message, content: [message.content, ...gone].join("\n"), media });
  }
  return out;
}

async function resolvePart(params: {
  part: ContentPart;
  blobs: BlobStore;
  scope?: string;
  cache?: BlobBytesCache;
}): Promise<ContentPart> {
  const { part, blobs, cache } = params;
  if (part.type === "text" || part.source.type !== "blob") return part;
  const scope = params.scope ?? "";
  const key = `${scope}\u0000${part.source.ref}`;
  let data = cache?.get(key);
  if (data === undefined) {
    const blob = await blobs.get({ scope, ref: part.source.ref });
    if (!blob) {
      const label = part.type === "image" ? part.alt : part.filename;
      return {
        type: "text",
        text: label ? `[${part.type} unavailable: ${label}]` : `[${part.type} unavailable]`,
      };
    }
    data = Buffer.from(blob.data).toString("base64");
    cache?.set({ key, base64: data });
  }
  return {
    ...part,
    source: { type: "base64", mediaType: part.source.mediaType, data },
  } as MediaPart;
}

function holdsBlob(message: Message): boolean {
  return mediaOf(message).some((p) => p.type !== "text" && p.source.type === "blob");
}

/** The parts of a person's message, or the media of a tool result. */
function mediaOf(message: Message): ReadonlyArray<ContentPart> {
  if (message.role === "tool") return message.media ?? [];
  return message.role === "user" && typeof message.content !== "string" ? message.content : [];
}

/**
 * `llm` with every `blob` source in its messages resolved to inline bytes
 * (`resolveBlobMedia`) before the call. `scope` is the namespace the blobs
 * were put in.
 */
export function blobResolvingLLM(params: {
  llm: LLMProvider;
  blobs: BlobStore;
  scope?: string;
  cache?: BlobBytesCache;
}): LLMProvider {
  const { llm, blobs, scope } = params;
  const cache = params.cache ?? new BlobBytesCache();
  const resolve = async (chat: LLMChatParams): Promise<LLMChatParams> => {
    const messages = await resolveBlobMedia({
      messages: chat.messages,
      blobs,
      ...(scope !== undefined && { scope }),
      cache,
    });
    return messages === chat.messages ? chat : { ...chat, messages };
  };
  const chat = async (chatParams: LLMChatParams): Promise<LLMResponse> =>
    llm.chat(await resolve(chatParams));
  if (!llm.chatStream) return { chat };
  const inner = llm.chatStream.bind(llm);
  return {
    chat,
    async *chatStream(chatParams: LLMChatParams): AsyncIterable<LLMStreamChunk> {
      yield* inner(await resolve(chatParams));
    },
  };
}
