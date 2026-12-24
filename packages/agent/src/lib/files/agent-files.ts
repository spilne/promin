import type { BlobStore } from "@promin/workflow";
import type { AgentFile, AgentFileStore, FileThread } from "./types.ts";

/** Size of the pieces a file is stored and moved in. */
export const DEFAULT_FILE_CHUNK_BYTES = 8 * 1024 * 1024;
const DEFAULT_MAX_FILE_BYTES = 5 * 1024 * 1024 * 1024;
const CHUNK_MEDIA_TYPE = "application/octet-stream";

export type FileContent = AsyncIterable<Uint8Array> | Iterable<Uint8Array>;

export interface AgentFilesConfig {
  readonly store: AgentFileStore;
  readonly blobs: BlobStore;
  /** A larger file is refused. Default 5 GiB. */
  readonly maxFileBytes?: number;
  readonly chunkBytes?: number;
}

export class FileTooLargeError extends Error {
  override readonly name = "FileTooLargeError";
  constructor(params: { readonly name: string; readonly maxBytes: number }) {
    super(`${params.name} is larger than the limit of ${formatBytes(params.maxBytes)}.`);
  }
}

/**
 * Files people attach and the agent makes, per thread. Content is read and
 * written as a stream, holding one piece at a time, on any `BlobStore`.
 */
export class AgentFiles {
  private readonly config: AgentFilesConfig;

  constructor(config: AgentFilesConfig) {
    this.config = config;
  }

  /** The file appears once all of it is stored. The same name replaces the file before. */
  async save(params: {
    readonly thread: FileThread;
    readonly name: string;
    readonly content: FileContent;
    readonly mediaType?: string;
    /** Keep a file that has the name already, and number this one: `data-2.csv`. */
    readonly keepExisting?: boolean;
    readonly signal?: AbortSignal;
  }): Promise<AgentFile> {
    const { thread, content, signal, keepExisting } = params;
    const { store, blobs, maxFileBytes = DEFAULT_MAX_FILE_BYTES } = this.config;
    const wanted = safeFileName(params.name);
    const chunks: string[] = [];
    let size = 0;
    for await (const data of this.pieces(content)) {
      signal?.throwIfAborted();
      size += data.byteLength;
      if (size > maxFileBytes)
        throw new FileTooLargeError({ name: wanted, maxBytes: maxFileBytes });
      const scope = thread.namespaceId;
      chunks.push((await blobs.put({ scope, data, mediaType: CHUNK_MEDIA_TYPE })).ref);
    }
    const name = keepExisting ? await this.freeName({ thread, wanted }) : wanted;
    const mediaType = params.mediaType ?? mediaTypeOf(name);
    const file: AgentFile = { name, mediaType, size, chunks };
    await store.put({ thread, file });
    return file;
  }

  get(params: { readonly thread: FileThread; readonly name: string }): Promise<AgentFile | null> {
    return this.config.store.get(params);
  }

  list(params: { readonly thread: FileThread }): Promise<ReadonlyArray<AgentFile>> {
    return this.config.store.list(params);
  }

  /** The bytes, piece by piece. */
  async *read(params: {
    readonly namespaceId: string;
    readonly file: AgentFile;
  }): AsyncGenerator<Uint8Array> {
    const { namespaceId, file } = params;
    for (const ref of file.chunks) {
      const blob = await this.config.blobs.get({ scope: namespaceId, ref });
      if (!blob) throw new Error(`A piece of ${file.name} is gone from the blob store (${ref}).`);
      yield blob.data;
    }
  }

  private async freeName(params: { thread: FileThread; wanted: string }): Promise<string> {
    const { thread, wanted } = params;
    const dot = wanted.lastIndexOf(".");
    const [stem, ending] = dot > 0 ? [wanted.slice(0, dot), wanted.slice(dot)] : [wanted, ""];
    let name = wanted;
    for (let n = 2; (await this.config.store.get({ thread, name })) !== null; n++) {
      name = `${stem}-${n}${ending}`;
    }
    return name;
  }

  /** `content` cut and joined to pieces of one size, so that equal files share blobs. */
  private async *pieces(content: FileContent): AsyncGenerator<Uint8Array> {
    const { chunkBytes = DEFAULT_FILE_CHUNK_BYTES } = this.config;
    let buffer = new Uint8Array(chunkBytes);
    let filled = 0;
    for await (let data of content) {
      while (data.byteLength > 0) {
        const taken = data.subarray(0, chunkBytes - filled);
        buffer.set(taken, filled);
        filled += taken.byteLength;
        data = data.subarray(taken.byteLength);
        if (filled < chunkBytes) continue;
        yield buffer;
        buffer = new Uint8Array(chunkBytes);
        filled = 0;
      }
    }
    if (filled > 0) yield buffer.slice(0, filled);
  }
}

/** The last part of a path, without characters that shells, URLs or people trip over. */
export function safeFileName(name: string): string {
  const last = name.split(/[/\\]/).findLast((part) => part !== "") ?? "";
  const safe = last
    .normalize("NFC")
    .replace(/[^\p{L}\p{N}._ ()-]+/gu, "_")
    .replace(/^[.\- ]+/, "")
    .trim();
  const dot = safe.lastIndexOf(".");
  const ending = dot > 0 && safe.length - dot <= 16 ? safe.slice(dot) : "";
  const stem = safe.slice(0, safe.length - ending.length).slice(0, 120 - ending.length);
  return `${stem}${ending}` || "file";
}

/** Guessed from the ending of the name. */
export function mediaTypeOf(name: string): string {
  return MEDIA_TYPES[name.slice(name.lastIndexOf(".") + 1).toLowerCase()] ?? CHUNK_MEDIA_TYPE;
}

export function formatBytes(bytes: number): string {
  const units = ["bytes", "KB", "MB", "GB"];
  let value = bytes;
  let unit = 0;
  while (value >= 1000 && unit < units.length - 1) {
    value /= 1000;
    unit++;
  }
  return `${unit === 0 ? value : value.toFixed(1)} ${units[unit]}`;
}

const MEDIA_TYPES: Readonly<Record<string, string>> = {
  txt: "text/plain",
  log: "text/plain",
  md: "text/markdown",
  csv: "text/csv",
  html: "text/html",
  json: "application/json",
  pdf: "application/pdf",
  zip: "application/zip",
  xlsx: "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
  docx: "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
  pptx: "application/vnd.openxmlformats-officedocument.presentationml.presentation",
  png: "image/png",
  jpg: "image/jpeg",
  jpeg: "image/jpeg",
  gif: "image/gif",
  webp: "image/webp",
  svg: "image/svg+xml",
  mp3: "audio/mpeg",
  wav: "audio/wav",
  m4a: "audio/mp4",
  mp4: "video/mp4",
  mov: "video/quicktime",
  webm: "video/webm",
  srt: "application/x-subrip",
};
