// ---------------------------------------------------------------------------
// ZoryaChatClient — a typed client for one agent's threads, for chat UIs and
// services, in browsers and in Node / Bun.
//
// Every call is scoped like the server expects: `namespaceId` plus the end
// user (`resourceId`, or `ownerId` for a per-owner agent instance) go in the
// body of writes and the query of reads. A streamed turn is an async
// iterable of typed events read over `fetch`; when the connection drops
// before the turn's last event, the client reconnects to the turn's stream
// with `Last-Event-ID` and continues after the last event it received (a
// drop before the first event re-sends the turn under the same turn key,
// which attaches to it instead of starting it twice). Leaving the iteration
// only detaches: the turn runs on; `cancelTurn` stops it.
//
// Attachments: `uploadBlob` puts bytes into the server's blob store (in the
// client's namespace) and returns their `BlobInfo`; send them as a `blob`
// image or file part (`imagePart({ blob })`). `fetchBlob` reads a blob back
// with the client's headers; `blobUrl` is its address, for `<img src>` when
// the browser authenticates by cookie.
//
// Browser-safe: `fetch`, `ReadableStream` and `TextDecoder` only, and type
// imports from `@promin/agent/browser` and `@promin/workflow`.
// ---------------------------------------------------------------------------

import type { MessageContent } from "@promin/agent/browser";
import type { BlobInfo, WallClock } from "@promin/workflow";
import { chatErrorFromResponse, ZoryaChatError } from "./chat-errors.ts";
import {
  TERMINAL_CHAT_EVENTS,
  type ChatApproval,
  type ChatMessagePage,
  type ChatThread,
  type ChatThreadPage,
  type ChatTurnEvent,
  type ChatTurnResult,
  type ChatUsage,
  type CreatedChatThread,
} from "./chat-types.ts";
import { readSseMessages, type SseMessage } from "./sse.ts";

/** Headers sent with every request, or a function giving them per request (e.g. a fresh token). */
export type ChatHeaders =
  | Record<string, string>
  | (() => Record<string, string> | Promise<Record<string, string>>);

/** The `fetch` the client calls; the global `fetch` is one. */
export type ChatFetch = (input: string, init?: RequestInit) => Promise<Response>;

/** How a dropped turn stream is resumed. */
export interface ChatReconnectPolicy {
  /** Failed reconnects in a row before giving up with an `error` event `connection_lost`. Default: 5. */
  readonly maxAttempts?: number;
  /** Delay before the first reconnect, doubled after each failure. Default: 500 ms. */
  readonly initialDelayMs?: number;
  /** Longest delay between reconnects. Default: 10 s. */
  readonly maxDelayMs?: number;
}

export interface ZoryaChatClientConfig {
  /** The Zorya server's base URL, e.g. `https://zorya.example.com`. */
  readonly url: string;
  /** The agent whose threads this client works with. */
  readonly agentId: string;
  /** The tenant namespace every call acts in. */
  readonly namespaceId: string;
  /**
   * The end user the threads belong to. Give `resourceId` (a raw scope
   * key) or `ownerId` (resolved to a per-owner agent instance), not both.
   * Omit both when the server derives the user from the caller's
   * credentials.
   */
  readonly resourceId?: string;
  readonly ownerId?: string;
  /** Extra headers, e.g. `Authorization: Bearer …`. */
  readonly headers?: ChatHeaders;
  /** `fetch` credentials mode (e.g. `include` for a cookie session in a browser). */
  readonly credentials?: "include" | "omit" | "same-origin";
  /** The `fetch` to use. Default: the global one. */
  readonly fetch?: ChatFetch;
  readonly reconnect?: ChatReconnectPolicy;
  /** Timer for reconnect backoff. Default: the global timers. Tests pass a `FakeWallClock`. */
  readonly clock?: Pick<WallClock, "setTimeout">;
}

/** A streamed turn: iterate its events. Leaving the loop detaches (the turn runs on). */
export interface ChatTurnStream extends AsyncIterable<ChatTurnEvent> {
  /** The turn's id, once the server named it. */
  readonly turnId: string | undefined;
  /** The id of the last event received; resume after it with `resumeTurn`. */
  readonly lastEventId: string | undefined;
  /** Stop reading. The turn runs on. */
  close(): void;
}

/** The global timers, as the one clock the browser entry can use without loading `@promin/workflow`. */
const GLOBAL_TIMERS: Pick<WallClock, "setTimeout"> = {
  setTimeout: (fn, ms) => {
    const id = globalThis.setTimeout(fn, ms);
    return { clear: () => globalThis.clearTimeout(id) };
  },
};

/** How a stream (re)connects: the request that starts it, and where it resumes. */
interface StreamTarget {
  readonly start: { readonly path: string; readonly body: Record<string, unknown> };
  /**
   * Whether a drop before the first event may send `start` again: true
   * only when the start is idempotent (a turn key names the turn).
   */
  readonly restartable: boolean;
  /** Thread whose stream route resumes it. */
  readonly threadId: string;
}

export class ZoryaChatClient {
  readonly agentId: string;
  readonly namespaceId: string;
  private readonly baseUrl: string;
  private readonly identity: { readonly resourceId?: string; readonly ownerId?: string };
  private readonly headers: ChatHeaders | undefined;
  private readonly credentials: "include" | "omit" | "same-origin" | undefined;
  private readonly fetchImpl: ChatFetch;
  private readonly reconnect: Required<ChatReconnectPolicy>;
  private readonly clock: Pick<WallClock, "setTimeout">;

  constructor(config: ZoryaChatClientConfig) {
    if (config.resourceId !== undefined && config.ownerId !== undefined) {
      throw new TypeError("ZoryaChatClient: give resourceId or ownerId, not both");
    }
    this.baseUrl = config.url.replace(/\/+$/, "");
    this.agentId = config.agentId;
    this.namespaceId = config.namespaceId;
    this.identity = {
      ...(config.resourceId !== undefined && { resourceId: config.resourceId }),
      ...(config.ownerId !== undefined && { ownerId: config.ownerId }),
    };
    this.headers = config.headers;
    this.credentials = config.credentials;
    this.fetchImpl = config.fetch ?? ((input, init) => globalThis.fetch(input, init));
    this.reconnect = {
      maxAttempts: config.reconnect?.maxAttempts ?? 5,
      initialDelayMs: config.reconnect?.initialDelayMs ?? 500,
      maxDelayMs: config.reconnect?.maxDelayMs ?? 10_000,
    };
    this.clock = config.clock ?? GLOBAL_TIMERS;
  }

  // -------------------------------------------------------------------------
  // Threads
  // -------------------------------------------------------------------------

  /** Create a thread before its first message. A thread is also created by its first message. */
  async createThread(
    params: { readonly threadId?: string; readonly title?: string } = {},
  ): Promise<CreatedChatThread> {
    return this.json<CreatedChatThread>({
      method: "POST",
      path: this.agentPath("threads"),
      body: this.scoped({
        ...(params.threadId !== undefined && { threadId: params.threadId }),
        ...(params.title !== undefined && { title: params.title }),
      }),
    });
  }

  /** The caller's threads of this agent, most recently active first unless `order` says otherwise. */
  async listThreads(
    params: {
      readonly limit?: number;
      readonly cursor?: string;
      /** Case-insensitive substring of the thread id. */
      readonly q?: string;
      readonly order?: "lastActiveDesc" | "createdAsc" | "createdDesc";
      /** Default: active threads only; `true`: archived only; `"all"`: both. */
      readonly archived?: boolean | "all";
      /** Only threads whose metadata has these values. */
      readonly metadata?: Readonly<Record<string, unknown>>;
    } = {},
  ): Promise<ChatThreadPage> {
    return this.json<ChatThreadPage>({
      method: "GET",
      path: this.agentPath("threads"),
      query: {
        ...(params.limit !== undefined && { limit: String(params.limit) }),
        ...(params.cursor !== undefined && { cursor: params.cursor }),
        ...(params.q !== undefined && { q: params.q }),
        ...(params.order !== undefined && { order: params.order }),
        ...(params.archived !== undefined && { archived: String(params.archived) }),
        ...(params.metadata !== undefined && { metadata: JSON.stringify(params.metadata) }),
      },
    });
  }

  /** One thread: title, metadata and the approvals its turns wait for. */
  async getThread(params: { readonly threadId: string }): Promise<ChatThread> {
    return this.json<ChatThread>({ method: "GET", path: this.threadPath(params.threadId) });
  }

  /** Set (or with null, clear) a thread's title. */
  async renameThread(params: {
    readonly threadId: string;
    readonly title: string | null;
  }): Promise<void> {
    await this.json<unknown>({
      method: "PATCH",
      path: this.threadPath(params.threadId),
      body: this.scoped({ title: params.title }),
    });
  }

  /**
   * A page of a thread's messages, oldest first: forward from `fromSeq`
   * (messages are numbered 1, 2, 3, … per thread), else the newest
   * `limit` (up to `toSeq`). Default `limit`: 500. The server accepts at
   * most 1,000 messages per page; larger values are clamped to that limit.
   */
  async listMessages(params: {
    readonly threadId: string;
    readonly limit?: number;
    readonly fromSeq?: number;
    readonly toSeq?: number;
  }): Promise<ChatMessagePage> {
    const limit = Math.min(1_000, Math.max(1, Math.trunc(params.limit ?? 500)));
    const page = await this.json<{ threadId: string; messages: ChatMessagePage["messages"] }>({
      method: "GET",
      path: this.threadPath(params.threadId, "messages"),
      query: {
        limit: String(limit),
        ...(params.fromSeq !== undefined && { fromSeq: String(params.fromSeq) }),
        ...(params.toSeq !== undefined && { toSeq: String(params.toSeq) }),
      },
    });
    const full = page.messages.length === limit;
    return {
      threadId: page.threadId,
      messages: page.messages,
      ...(params.fromSeq !== undefined &&
        full && { nextFromSeq: params.fromSeq + page.messages.length }),
    };
  }

  /** Every message of a thread, oldest first, a page (default 100) at a time. */
  async *pageMessages(params: {
    readonly threadId: string;
    readonly pageSize?: number;
  }): AsyncGenerator<ChatMessagePage, void, undefined> {
    const limit = params.pageSize ?? 100;
    let fromSeq: number | undefined = 1;
    while (fromSeq !== undefined) {
      const page = await this.listMessages({ threadId: params.threadId, limit, fromSeq });
      if (page.messages.length > 0) yield page;
      fromSeq = page.nextFromSeq;
    }
  }

  // -------------------------------------------------------------------------
  // Turns
  // -------------------------------------------------------------------------

  /**
   * Send a message and wait for the turn: its answer, or the approvals it
   * suspended on. `content` is a string or text / image / file parts.
   * A `turnKey` makes a retry the same turn.
   */
  async sendMessage(params: {
    readonly threadId: string;
    readonly content: MessageContent;
    /**
     * What your UI is showing (a route, record ids, filters): any JSON
     * value. The agent's host resolves it into context for this turn.
     */
    readonly clientContext?: unknown;
    readonly turnKey?: string;
    readonly signal?: AbortSignal;
  }): Promise<ChatTurnResult> {
    const res = await this.request({
      method: "POST",
      path: this.threadPath(params.threadId),
      body: this.scoped({
        task: params.content,
        ...(params.clientContext !== undefined && { clientContext: params.clientContext }),
        ...(params.turnKey !== undefined && { turnKey: params.turnKey }),
      }),
      ...(params.signal !== undefined && { signal: params.signal }),
    });
    const body = (await res.json()) as Record<string, unknown>;
    if (res.status === 202) {
      return {
        kind: "suspended",
        threadId: String(body.threadId),
        approvals: (body.approvals as ChatApproval[] | undefined) ?? [],
        ...(typeof body.instanceId === "string" && { instanceId: body.instanceId }),
      };
    }
    return {
      kind: "completed",
      threadId: String(body.threadId),
      isNew: body.isNew === true,
      text: String(body.text ?? ""),
      finishReason: String(body.finishReason ?? ""),
      usage: usageOf(body.usage),
      ...(typeof body.instanceId === "string" && { instanceId: body.instanceId }),
    };
  }

  /**
   * Send a message and stream the turn. The turn key (default: a new one)
   * names the turn, so the client can re-send it after a drop without
   * running it twice. Non-2xx answers reject the first `next()` with a
   * `ZoryaChatError`.
   */
  streamMessage(params: {
    readonly threadId: string;
    readonly content: MessageContent;
    /**
     * What your UI is showing (a route, record ids, filters): any JSON
     * value. The agent's host resolves it into context for this turn.
     */
    readonly clientContext?: unknown;
    readonly turnKey?: string;
    readonly signal?: AbortSignal;
  }): ChatTurnStream {
    return this.openStream({
      target: {
        start: {
          path: this.threadPath(params.threadId, "stream"),
          body: this.scoped({
            task: params.content,
            ...(params.clientContext !== undefined && { clientContext: params.clientContext }),
            turnKey: params.turnKey ?? randomKey(),
          }),
        },
        restartable: true,
        threadId: params.threadId,
      },
      ...(params.signal !== undefined && { signal: params.signal }),
    });
  }

  /**
   * Reattach to a turn's stream: after `lastEventId` (a `ChatTurnEvent.eventId`),
   * else the start of `turnId`, else the thread's latest turn. Answers 404
   * `turn_stream_not_found` once the turn is no longer kept: read the
   * thread's messages instead.
   */
  resumeTurn(params: {
    readonly threadId: string;
    readonly lastEventId?: string;
    readonly turnId?: string;
    readonly signal?: AbortSignal;
  }): ChatTurnStream {
    return this.openStream({
      target: {
        start: { path: "", body: {} },
        restartable: false,
        threadId: params.threadId,
      },
      resume: {
        ...(params.lastEventId !== undefined && { lastEventId: params.lastEventId }),
        ...(params.turnId !== undefined && { turnId: params.turnId }),
      },
      ...(params.signal !== undefined && { signal: params.signal }),
    });
  }

  /** The approvals the thread's turns wait for. */
  async listApprovals(params: { readonly threadId: string }): Promise<ReadonlyArray<ChatApproval>> {
    const body = await this.json<{ approvals: ChatApproval[] }>({
      method: "GET",
      path: this.threadPath(params.threadId, "approvals"),
    });
    return body.approvals;
  }

  /**
   * Create a lazy stream that approves or rejects a pending tool call and
   * reads the resumed turn (the same turn: its event ids continue). The
   * POST is sent when iteration begins. If you do not need the stream, use
   * `await approve(...)` to submit immediately without consuming events.
   */
  decideApproval(params: {
    readonly threadId: string;
    readonly toolCallId: string;
    readonly approved: boolean;
    readonly reason?: string;
    readonly signal?: AbortSignal;
  }): ChatTurnStream {
    return this.openStream({
      target: {
        start: {
          path: this.threadPath(params.threadId, "approve"),
          body: this.scoped({
            toolCallId: params.toolCallId,
            approved: params.approved,
            ...(params.reason !== undefined && { reason: params.reason }),
          }),
        },
        restartable: false,
        threadId: params.threadId,
      },
      ...(params.signal !== undefined && { signal: params.signal }),
    });
  }

  /**
   * Decide a pending tool call and wait until the server has resumed the
   * turn (its stream started), without reading the stream.
   */
  async approve(params: {
    readonly threadId: string;
    readonly toolCallId: string;
    readonly approved: boolean;
    readonly reason?: string;
  }): Promise<{ readonly turnId: string | undefined }> {
    const res = await this.request({
      method: "POST",
      path: this.threadPath(params.threadId, "approve"),
      body: this.scoped({
        toolCallId: params.toolCallId,
        approved: params.approved,
        ...(params.reason !== undefined && { reason: params.reason }),
      }),
      accept: "text/event-stream",
    });
    const turnId = res.headers.get("x-turn-id") ?? undefined;
    await res.body?.cancel().catch(() => {});
    return { turnId };
  }

  /**
   * Cancel a running turn of the thread (default: its latest). `stopped`
   * is false when another instance runs it and had not let go in time.
   */
  async cancelTurn(params: { readonly threadId: string; readonly turnId?: string }): Promise<{
    readonly turnId: string;
    readonly cancelled: boolean;
    readonly stopped?: boolean;
  }> {
    return this.json({
      method: "POST",
      path: this.threadPath(params.threadId, "cancel"),
      body: this.scoped({ ...(params.turnId !== undefined && { turnId: params.turnId }) }),
    });
  }

  // -------------------------------------------------------------------------
  // Blobs
  // -------------------------------------------------------------------------

  /**
   * Store bytes in the server's blob store, in this client's namespace
   * (`POST /api/blobs`), and return their info. The same bytes give the
   * same ref. Send the result as a part: `imagePart({ blob: info })`.
   * Refused with `ZoryaChatError` 404 when the server has no blob store,
   * 413 `payload_too_large` over its upload cap.
   */
  async uploadBlob(params: {
    readonly data: Blob | Uint8Array | ArrayBuffer;
    readonly mediaType: string;
    readonly signal?: AbortSignal;
  }): Promise<BlobInfo> {
    const res = await this.request({
      method: "POST",
      path: "/api/blobs",
      raw: { data: params.data, mediaType: params.mediaType },
      ...(params.signal !== undefined && { signal: params.signal }),
    });
    return (await res.json()) as BlobInfo;
  }

  /**
   * A blob of this client's namespace (`GET /api/blobs/:ref`), read with
   * the client's headers. Its `type` is the blob's media type. Use
   * `URL.createObjectURL` on it to show an image the browser cannot fetch
   * itself (the server wants an `Authorization` header).
   */
  async fetchBlob(params: { readonly ref: string; readonly signal?: AbortSignal }): Promise<Blob> {
    const res = await this.request({
      method: "GET",
      path: `/api/blobs/${encodeURIComponent(params.ref)}`,
      namespaceOnly: true,
      accept: "*/*",
      ...(params.signal !== undefined && { signal: params.signal }),
    });
    return await res.blob();
  }

  /**
   * The address of a blob of this client's namespace. A browser loads it
   * directly (`<img src>`) only when it authenticates by cookie; with an
   * `Authorization` header use `fetchBlob`.
   */
  blobUrl(ref: string): string {
    const url = new URL(`${this.baseUrl}/api/blobs/${encodeURIComponent(ref)}`);
    url.searchParams.set("namespaceId", this.namespaceId);
    return url.toString();
  }

  /** The `useChat` endpoint of this agent: `POST /api/agents/:id/chat`. */
  get chatUrl(): string {
    return `${this.baseUrl}${this.agentPath("chat")}`;
  }

  /** The body fields the chat endpoint needs besides the AI SDK's own (pass as the transport's `body`). */
  get chatBody(): Readonly<Record<string, string>> {
    return { namespaceId: this.namespaceId, ...this.identity };
  }

  // -------------------------------------------------------------------------
  // Plumbing
  // -------------------------------------------------------------------------

  private agentPath(suffix: string): string {
    return `/api/agents/${encodeURIComponent(this.agentId)}/${suffix}`;
  }

  private threadPath(threadId: string, suffix?: string): string {
    const base = this.agentPath(`threads/${encodeURIComponent(threadId)}`);
    return suffix === undefined ? base : `${base}/${suffix}`;
  }

  private scoped(fields: Record<string, unknown>): Record<string, unknown> {
    return { ...fields, namespaceId: this.namespaceId, ...this.identity };
  }

  private async request(params: {
    readonly method: string;
    readonly path: string;
    readonly query?: Record<string, string>;
    readonly body?: Record<string, unknown>;
    /** Raw bytes as the body, scoped by the namespace in the query. */
    readonly raw?: {
      readonly data: Blob | Uint8Array | ArrayBuffer;
      readonly mediaType: string;
    };
    /** Scope the query by namespace alone (namespace-wide routes). */
    readonly namespaceOnly?: boolean;
    readonly headers?: Record<string, string>;
    readonly accept?: string;
    readonly signal?: AbortSignal;
  }): Promise<Response> {
    const url = new URL(`${this.baseUrl}${params.path}`);
    if (params.body === undefined) {
      url.searchParams.set("namespaceId", this.namespaceId);
      if (params.raw === undefined && params.namespaceOnly !== true) {
        if (this.identity.resourceId !== undefined)
          url.searchParams.set("resourceId", this.identity.resourceId);
        if (this.identity.ownerId !== undefined)
          url.searchParams.set("ownerId", this.identity.ownerId);
      }
    }
    for (const [key, value] of Object.entries(params.query ?? {})) url.searchParams.set(key, value);
    const extra = typeof this.headers === "function" ? await this.headers() : (this.headers ?? {});
    const headers: Record<string, string> = {
      accept: params.accept ?? "application/json",
      ...extra,
      ...params.headers,
    };
    if (params.body !== undefined) headers["content-type"] = "application/json";
    if (params.raw !== undefined) headers["content-type"] = params.raw.mediaType;
    const body =
      params.body !== undefined
        ? JSON.stringify(params.body)
        : params.raw !== undefined
          ? rawBody(params.raw.data)
          : undefined;
    const res = await this.fetchImpl(url.toString(), {
      method: params.method,
      headers,
      ...(body !== undefined && { body }),
      ...(this.credentials !== undefined && { credentials: this.credentials }),
      ...(params.signal !== undefined && { signal: params.signal }),
    });
    if (!res.ok) throw await chatErrorFromResponse(res);
    return res;
  }

  private async json<T>(params: {
    readonly method: string;
    readonly path: string;
    readonly query?: Record<string, string>;
    readonly body?: Record<string, unknown>;
  }): Promise<T> {
    const res = await this.request(params);
    return (await res.json()) as T;
  }

  private openStream(params: {
    readonly target: StreamTarget;
    readonly resume?: { readonly lastEventId?: string; readonly turnId?: string };
    readonly signal?: AbortSignal;
  }): ChatTurnStream {
    const abort = new AbortController();
    if (params.signal) {
      if (params.signal.aborted) abort.abort();
      else params.signal.addEventListener("abort", () => abort.abort(), { once: true });
    }
    const state: { turnId: string | undefined; lastEventId: string | undefined } = {
      turnId: params.resume?.turnId,
      lastEventId: params.resume?.lastEventId,
    };
    const events = this.streamEvents({ ...params, state, signal: abort.signal });
    return {
      get turnId() {
        return state.turnId;
      },
      get lastEventId() {
        return state.lastEventId;
      },
      close: () => abort.abort(),
      [Symbol.asyncIterator]: () => events,
    };
  }

  private async *streamEvents(params: {
    readonly target: StreamTarget;
    readonly resume?: { readonly lastEventId?: string; readonly turnId?: string };
    readonly state: { turnId: string | undefined; lastEventId: string | undefined };
    readonly signal: AbortSignal;
  }): AsyncGenerator<ChatTurnEvent, void, undefined> {
    const { target, state, signal } = params;
    let failures = 0;
    let delay = this.reconnect.initialDelayMs;
    let received = false;
    // Approvals asked for in this stream: the `suspended` event lists them all.
    const asked = new Map<string, { toolCallId: string; toolName: string }>();
    for (let attempt = 0; ; attempt++) {
      try {
        const res = await this.connect({ target, state, resume: params.resume, signal });
        state.turnId = res.headers.get("x-turn-id") ?? state.turnId;
        for await (const message of readSseMessages(res.body!)) {
          if (signal.aborted) return;
          if (message.id !== null) state.lastEventId = message.id;
          received = true;
          failures = 0;
          for (const raw of chatEventsOf(message)) {
            let event = raw;
            if (event.type === "turn-start" && event.turnId !== undefined)
              state.turnId = event.turnId;
            if (event.type === "approval-required") {
              asked.set(event.toolCallId, {
                toolCallId: event.toolCallId,
                toolName: event.toolName,
              });
            }
            if (event.type === "suspended" && asked.size > 0) {
              event = { ...event, approvals: [...asked.values()] };
            }
            yield event;
            if (TERMINAL_CHAT_EVENTS.has(event.type)) return;
          }
        }
      } catch (err) {
        if (signal.aborted) return;
        // The first answer's refusal is the caller's to handle.
        if (err instanceof ZoryaChatError) {
          if (attempt === 0 || err.status === 401 || err.status === 403) throw err;
        } else if (
          attempt === 0 &&
          !received &&
          !target.restartable &&
          state.lastEventId === undefined
        ) {
          throw err;
        }
      }
      if (signal.aborted) return;
      // Ended without a last event: reconnect after the last one received,
      // or re-send an idempotent start that delivered nothing.
      if (state.lastEventId === undefined && !target.restartable) {
        yield { type: "error", error: "connection_lost" };
        return;
      }
      if (++failures > this.reconnect.maxAttempts) {
        yield { type: "error", error: "connection_lost" };
        return;
      }
      await new Promise<void>((resolve) => this.clock.setTimeout(resolve, delay));
      delay = Math.min(this.reconnect.maxDelayMs, delay * 2);
    }
  }

  /** Open (or reopen) the stream: the start request, or the reattach route after the last event. */
  private async connect(params: {
    readonly target: StreamTarget;
    readonly state: { turnId: string | undefined; lastEventId: string | undefined };
    readonly resume: { readonly lastEventId?: string; readonly turnId?: string } | undefined;
    readonly signal: AbortSignal;
  }): Promise<Response> {
    const { target, state, signal } = params;
    const reattach = params.resume !== undefined || state.lastEventId !== undefined;
    if (!reattach) {
      return this.request({
        method: "POST",
        path: target.start.path,
        body: target.start.body,
        accept: "text/event-stream",
        signal,
      });
    }
    return this.request({
      method: "GET",
      path: this.threadPath(target.threadId, "stream"),
      query:
        state.lastEventId === undefined && state.turnId !== undefined
          ? { turnId: state.turnId }
          : {},
      headers: state.lastEventId !== undefined ? { "last-event-id": state.lastEventId } : {},
      accept: "text/event-stream",
      signal,
    });
  }
}

/** Bytes as a `fetch` body: a `Uint8Array` copied onto its own `ArrayBuffer`, the others as is. */
function rawBody(data: Blob | Uint8Array | ArrayBuffer): Blob | ArrayBuffer {
  if (data instanceof Uint8Array) {
    const copy = new Uint8Array(data.byteLength);
    copy.set(data);
    return copy.buffer;
  }
  return data;
}

function randomKey(): string {
  return globalThis.crypto.randomUUID();
}

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function usageOf(value: unknown): ChatUsage {
  const usage = record(value);
  return {
    inputTokens: typeof usage.inputTokens === "number" ? usage.inputTokens : 0,
    outputTokens: typeof usage.outputTokens === "number" ? usage.outputTokens : 0,
    ...(typeof usage.cacheReadTokens === "number" && { cacheReadTokens: usage.cacheReadTokens }),
    ...(typeof usage.cacheWriteTokens === "number" && { cacheWriteTokens: usage.cacheWriteTokens }),
  };
}

/** The typed events of one turn frame (unknown frames give none). */
export function chatEventsOf(message: SseMessage): ChatTurnEvent[] {
  let parsed: unknown;
  try {
    parsed = JSON.parse(message.data) as unknown;
  } catch {
    return [];
  }
  const data = record(parsed);
  const base = message.id !== null ? { eventId: message.id } : {};
  const str = (key: string): string | undefined =>
    typeof data[key] === "string" ? (data[key] as string) : undefined;
  switch (message.event) {
    case null: {
      const delta = str("delta");
      if (delta === undefined) return [];
      const seq =
        message.id !== null ? Number(message.id.slice(message.id.lastIndexOf(":") + 1)) : NaN;
      return [{ ...base, type: "text-delta", delta, ...(Number.isSafeInteger(seq) && { seq }) }];
    }
    case "thread": {
      const turnId = str("turnId");
      const instanceId = str("instanceId");
      return [
        {
          ...base,
          type: "turn-start",
          threadId: str("threadId") ?? "",
          ...(turnId !== undefined && { turnId }),
          ...(typeof data.isNew === "boolean" && { isNew: data.isNew }),
          ...(instanceId !== undefined && { instanceId }),
        },
      ];
    }
    case "reset":
      return typeof data.fromSeq === "number"
        ? [{ ...base, type: "reset", fromSeq: data.fromSeq }]
        : [];
    case "tool-call": {
      const toolCallId = str("toolCallId");
      const toolName = str("toolName");
      if (toolCallId === undefined || toolName === undefined) return [];
      return [{ ...base, type: "tool-call", toolCallId, toolName, input: data.input }];
    }
    case "tool-result": {
      const toolCallId = str("toolCallId");
      const toolName = str("toolName");
      const content = str("content");
      if (toolCallId === undefined || toolName === undefined || content === undefined) return [];
      const affects = Array.isArray(data.affects)
        ? data.affects.filter((name): name is string => typeof name === "string")
        : [];
      const effects = Array.isArray(data.effects)
        ? data.effects.filter(
            (effect): effect is { readonly type: string } & Readonly<Record<string, unknown>> =>
              typeof effect === "object" &&
              effect !== null &&
              typeof (effect as { type?: unknown }).type === "string",
          )
        : [];
      return [
        {
          ...base,
          type: "tool-result",
          toolCallId,
          toolName,
          content,
          failed: data.failed === true,
          ...(affects.length > 0 && { affects }),
          ...(effects.length > 0 && { effects }),
        },
      ];
    }
    case "approval-requested": {
      const toolCallId = str("toolCallId");
      const toolName = str("toolName");
      if (toolCallId === undefined || toolName === undefined) return [];
      return [{ ...base, type: "approval-required", toolCallId, toolName, input: data.input }];
    }
    case "retriever-failed": {
      const bindingId = str("bindingId");
      if (bindingId === undefined) return [];
      return [{ ...base, type: "retriever-failed", bindingId, timedOut: data.timedOut === true }];
    }
    case "suspended": {
      const toolCallId = str("toolCallId");
      const toolName = str("toolName");
      return [
        {
          ...base,
          type: "suspended",
          approvals:
            toolCallId !== undefined && toolName !== undefined ? [{ toolCallId, toolName }] : [],
        },
      ];
    }
    case "finish": {
      const usage = usageOf(data.usage);
      return [
        { ...base, type: "usage", usage },
        {
          ...base,
          type: "done",
          text: str("text") ?? "",
          finishReason: str("finishReason") ?? "stop",
          usage,
        },
      ];
    }
    case "error": {
      const message_ = str("message");
      const requestId = str("requestId");
      return [
        {
          ...base,
          type: "error",
          error: str("error") ?? "stream_failed",
          ...(message_ !== undefined && { message: message_ }),
          ...(requestId !== undefined && { requestId }),
        },
      ];
    }
    default:
      return [];
  }
}
