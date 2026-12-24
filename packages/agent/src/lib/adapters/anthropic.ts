import type {
  LLMProvider,
  LLMChatParams,
  LLMResponse,
  LLMStreamChunk,
  LLMFinishReason,
  LLMToolChoice,
  RateLimitHint,
} from "../llm-provider.ts";
import type { Message, SystemMessage, ToolCall, ThinkingBlock } from "../message.ts";
import type { MediaPart, MessageContent } from "../content-part.ts";
import {
  assertMediaSupported,
  sendableSource,
  COMMON_IMAGE_MEDIA_TYPES,
  type ContentSupport,
} from "./content-support.ts";
import { withSendableMedia } from "./tool-media.ts";
import {
  LLMHttpError,
  LLMStreamInterruptedError,
  httpErrorFromResponse,
  parseToolArguments,
  resolveHttpOptions,
  startLLMRequest,
  type LLMHttpOptions,
} from "./llm-http.ts";

interface AnthropicContentBlock {
  type: string;
  text?: string;
  thinking?: string;
  signature?: string;
  id?: string;
  tool_use_id?: string;
  name?: string;
  input?: unknown;
  content?: string | AnthropicContentBlock[];
  is_error?: boolean;
  cache_control?: { type: "ephemeral" };
  /** `image` / `document` blocks. */
  source?: AnthropicMediaSource;
  /** `document` blocks: the file name. */
  title?: string;
}

type AnthropicMediaSource =
  | { type: "base64"; media_type: string; data: string }
  | { type: "url"; url: string };

interface AnthropicResponse {
  content: AnthropicContentBlock[];
  stop_reason: string;
  usage: {
    input_tokens: number;
    output_tokens: number;
    cache_read_input_tokens?: number;
    cache_creation_input_tokens?: number;
  };
}

interface AnthropicMessage {
  role: "user" | "assistant";
  content: string | AnthropicContentBlock[];
}

// SSE event types for streaming
interface SSEMessageStart {
  type: "message_start";
  message: {
    usage: {
      input_tokens: number;
      cache_read_input_tokens?: number;
      cache_creation_input_tokens?: number;
    };
  };
}
interface SSEContentBlockStart {
  type: "content_block_start";
  index: number;
  content_block:
    | { type: "text" }
    | { type: "thinking" }
    | { type: "tool_use"; id: string; name: string };
}
interface SSEContentBlockDelta {
  type: "content_block_delta";
  index: number;
  delta:
    | { type: "text_delta"; text: string }
    | { type: "thinking_delta"; thinking: string }
    | { type: "signature_delta"; signature: string }
    | { type: "input_json_delta"; partial_json: string };
}
interface SSEMessageDelta {
  type: "message_delta";
  delta: { stop_reason: string };
  usage: { output_tokens: number };
}
interface SSEError {
  type: "error";
  error: { type: string; message: string };
}
type SSEEvent =
  | SSEError
  | SSEMessageStart
  | SSEContentBlockStart
  | SSEContentBlockDelta
  | SSEMessageDelta
  | { type: string };

export interface AnthropicOptions extends LLMHttpOptions {
  apiKey?: string;
  baseUrl?: string;
  /**
   * The most tokens one reply may have. A call can ask for less, not for more: a
   * turn budget asks for all it has left, which can be over the model's limit.
   * Without it, a call that asks for nothing gets 4096, expanded for large
   * uncapped thinking requests. Extended thinking is fitted under this output
   * cap and disabled when it cannot meet Anthropic's minimum thinking budget.
   */
  maxTokens?: number;
  defaultHeaders?: Record<string, string>;
}

const PROVIDER = "anthropic";
const DEFAULT_MAX_TOKENS = 4096;
const MIN_THINKING_BUDGET_TOKENS = 1024;

/**
 * Parts the Messages API takes: images (base64 or URL) as `image` blocks,
 * PDFs (base64 or URL) as `document` blocks.
 */
const ANTHROPIC_CONTENT_SUPPORT: ContentSupport = {
  image: { base64: true, url: true, mediaTypes: COMMON_IMAGE_MEDIA_TYPES },
  file: { base64: true, url: true, mediaTypes: ["application/pdf"] },
};

/**
 * Status Anthropic sends for each error type — streamed `error` events
 * carry only the type, so map it back for classification.
 */
const ERROR_TYPE_STATUS: Record<string, number> = {
  invalid_request_error: 400,
  authentication_error: 401,
  permission_error: 403,
  not_found_error: 404,
  request_too_large: 413,
  rate_limit_error: 429,
  api_error: 500,
  overloaded_error: 529,
};

/**
 * Create an `LLMProvider` backed by the Anthropic Messages API.
 *
 * Supports both `chat` (single request/response) and `chatStream` (SSE token stream).
 * Automatically enables prompt caching (`anthropic-beta: prompt-caching-2024-07-31`) —
 * the last system block and the last tool definition are marked `cache_control: ephemeral`
 * so the combined system + tools prefix is cached across turns. With tools, the last message
 * is marked too, so each call of a tool loop reads the conversation so far from the cache.
 * Extended thinking is enabled when `params.thinkingBudgetTokens` is set.
 * User image parts become `image` blocks and PDF file parts `document`
 * blocks, inline or by URL; any other part throws `UnsupportedContentError`
 * before the request is made.
 *
 * Failures throw `LLMHttpError` (HTTP errors and streamed `error` events),
 * `LLMTimeoutError` (after `timeoutMs`) or `LLMStreamInterruptedError`
 * (stream ended before `message_stop`).
 *
 * @example
 * ```ts
 * const llm = anthropic("claude-sonnet-4-6", { apiKey: process.env.ANTHROPIC_API_KEY });
 * const { content } = await llm.chat({ messages: [{ role: "user", content: "Hello" }] });
 * ```
 */
export function anthropic(model: string, options: AnthropicOptions = {}): LLMProvider {
  const apiKey = options.apiKey ?? process.env["ANTHROPIC_API_KEY"];
  const baseUrl = options.baseUrl ?? "https://api.anthropic.com";
  const http = resolveHttpOptions(options);

  function buildBody(params: LLMChatParams, stream?: boolean): Record<string, unknown> {
    const { system, conversation } = splitSystemPrompt(params.messages);
    const systemBlocks = toSystemBlocks(system);
    const hasTools = params.tools !== undefined && params.tools.length > 0;
    const caps = [params.maxTokens, options.maxTokens].filter((cap) => cap !== undefined);
    const requested = caps.length > 0 ? Math.min(...caps) : undefined;
    const thinkingTokens = params.thinkingBudgetTokens ?? 0;
    const maxTokens =
      requested ??
      (thinkingTokens >= DEFAULT_MAX_TOKENS
        ? thinkingTokens + DEFAULT_MAX_TOKENS
        : DEFAULT_MAX_TOKENS);
    // max_tokens is the caller's output cap. Thinking consumes part of that
    // budget, so fit it beneath the cap; if the remaining budget cannot meet
    // Anthropic's minimum thinking size, omit thinking for this request.
    const thinkingBudget = Math.min(thinkingTokens, maxTokens - 1);
    const thinking =
      thinkingBudget >= MIN_THINKING_BUDGET_TOKENS
        ? { type: "enabled", budget_tokens: thinkingBudget }
        : undefined;
    return {
      model,
      max_tokens: maxTokens,
      messages: withCachedConversation({
        messages: withoutForbiddenPrefill({
          messages: toAnthropicMessages(conversation),
          forbidden: thinking !== undefined || isForcedToolChoice(params.toolChoice),
        }),
        // Only a tool loop sends the same conversation again right away; for a
        // one-off call the cache write would cost more and never be read.
        enabled: hasTools,
      }),
      // The last block gets cache_control so the entire system prefix is
      // cached as one unit.
      ...(systemBlocks.length > 0 ? { system: systemBlocks } : {}),
      // Extended thinking requires temperature=1.
      temperature: thinking ? 1 : (params.temperature ?? undefined),
      ...(params.tools && params.tools.length > 0
        ? {
            tools: params.tools.map((t, i) => ({
              name: t.name,
              description: t.description,
              input_schema: t.parameters,
              // Cache after the last tool so the entire system+tools prefix is cached.
              ...(i === (params.tools?.length ?? 0) - 1
                ? { cache_control: { type: "ephemeral" } }
                : {}),
            })),
            ...(params.toolChoice !== undefined && {
              tool_choice: toAnthropicToolChoice(params.toolChoice),
            }),
          }
        : {}),
      ...(thinking ? { thinking } : {}),
      ...(stream ? { stream: true } : {}),
    };
  }

  function headers(params?: LLMChatParams): Record<string, string> {
    const betaFeatures = ["prompt-caching-2024-07-31"];
    if (params?.thinkingBudgetTokens) betaFeatures.push("interleaved-thinking-2025-05-14");
    return {
      "content-type": "application/json",
      "x-api-key": apiKey ?? "",
      "anthropic-version": "2023-06-01",
      "anthropic-beta": betaFeatures.join(","),
      ...options.defaultHeaders,
    };
  }

  /**
   * Earlier thinking is only valid behind the exact history it was produced
   * with. When the API refuses it (memory or a per-call hint changed that
   * history), go on without it: the turn loses some reasoning, not its work.
   */
  async function send(call: {
    params: LLMChatParams;
    stream: boolean;
    signal: AbortSignal;
  }): Promise<Response> {
    const { params, stream, signal } = call;
    const resp = await http.fetch(`${baseUrl}/v1/messages`, {
      method: "POST",
      headers: headers(params),
      body: JSON.stringify(buildBody(params, stream)),
      signal,
    });
    if (resp.ok) return resp;
    const error = await httpErrorFromResponse({
      provider: PROVIDER,
      response: resp,
      clock: http.clock,
    });
    const messages = isRejectedThinking(error) ? withoutThinking(params.messages) : undefined;
    if (messages === undefined) throw error;
    return send({ params: { ...params, messages }, stream, signal });
  }

  return {
    async chat(params: LLMChatParams): Promise<LLMResponse> {
      const request = startLLMRequest({
        provider: PROVIDER,
        signal: params.signal,
        timeoutMs: http.timeoutMs,
        clock: http.clock,
      });
      try {
        const resp = await send({ params, stream: false, signal: request.signal });
        const data = (await resp.json()) as AnthropicResponse;
        const parsed = parseAnthropicResponse(data);
        const rateLimitHint = parseRateLimitHeaders(resp.headers);
        return rateLimitHint ? { ...parsed, rateLimitHint } : parsed;
      } catch (err) {
        throw request.mapError(err);
      } finally {
        request.dispose();
      }
    },

    async *chatStream(params: LLMChatParams): AsyncIterable<LLMStreamChunk> {
      const request = startLLMRequest({
        provider: PROVIDER,
        signal: params.signal,
        timeoutMs: http.timeoutMs,
        clock: http.clock,
      });
      try {
        yield* streamMessages(params, request.signal);
      } catch (err) {
        throw request.mapError(err);
      } finally {
        request.dispose();
      }
    },
  };

  async function* streamMessages(
    params: LLMChatParams,
    signal: AbortSignal,
  ): AsyncIterable<LLMStreamChunk> {
    const resp = await send({ params, stream: true, signal });

    // Stream headers arrive on the response itself, before the first
    // SSE event. Capture once so the final chunk can carry the hint.
    const rateLimitHint = parseRateLimitHeaders(resp.headers);

    // Accumulate per-block state keyed by block index
    const textBlocks = new Map<number, string>();
    const toolBlocks = new Map<number, { id: string; name: string; inputJson: string }>();
    const thinkingBlocks = new Map<number, { thinking: string; signature: string }>();
    let inputTokens = 0;
    let outputTokens = 0;
    let cacheReadTokens = 0;
    let cacheWriteTokens = 0;
    let finishReason: LLMFinishReason = "stop";
    let stopped = false;

    for await (const event of parseSSE(resp.body!)) {
      if (event.type === "error") {
        // A failure after the 200 (e.g. overloaded mid-stream) — surface
        // it with the status the same failure gets as an HTTP response.
        const { error } = event as SSEError;
        throw new LLMHttpError({
          status: ERROR_TYPE_STATUS[error.type] ?? 500,
          provider: PROVIDER,
          body: JSON.stringify(event),
        });
      } else if (event.type === "message_stop") {
        stopped = true;
      } else if (event.type === "message_start") {
        const u = (event as SSEMessageStart).message.usage;
        inputTokens = u.input_tokens;
        cacheReadTokens = u.cache_read_input_tokens ?? 0;
        cacheWriteTokens = u.cache_creation_input_tokens ?? 0;
      } else if (event.type === "content_block_start") {
        const e = event as SSEContentBlockStart;
        if (e.content_block.type === "text") {
          textBlocks.set(e.index, "");
        } else if (e.content_block.type === "thinking") {
          thinkingBlocks.set(e.index, { thinking: "", signature: "" });
        } else if (e.content_block.type === "tool_use") {
          toolBlocks.set(e.index, {
            id: e.content_block.id,
            name: e.content_block.name,
            inputJson: "",
          });
        }
      } else if (event.type === "content_block_delta") {
        const e = event as SSEContentBlockDelta;
        if (e.delta.type === "text_delta") {
          textBlocks.set(e.index, (textBlocks.get(e.index) ?? "") + e.delta.text);
          yield { delta: e.delta.text };
        } else if (e.delta.type === "thinking_delta") {
          const block = thinkingBlocks.get(e.index);
          if (block) block.thinking += e.delta.thinking;
          yield { delta: "", thinkingDelta: e.delta.thinking };
        } else if (e.delta.type === "signature_delta") {
          const block = thinkingBlocks.get(e.index);
          if (block) block.signature = e.delta.signature;
        } else if (e.delta.type === "input_json_delta") {
          const block = toolBlocks.get(e.index);
          if (block) block.inputJson += e.delta.partial_json;
        }
      } else if (event.type === "message_delta") {
        const e = event as SSEMessageDelta;
        outputTokens = e.usage.output_tokens;
        finishReason = mapStopReason(e.delta.stop_reason);
      }
    }

    if (!stopped) {
      throw new LLMStreamInterruptedError({
        provider: PROVIDER,
        detail: "the stream ended before message_stop",
      });
    }

    // Unparseable arguments (max_tokens hit mid-JSON) reach the model as
    // a tool error instead of running the tool with made-up input.
    const toolCalls: ToolCall[] = [...toolBlocks.values()].map(({ id, name, inputJson }) => ({
      id,
      name,
      ...parseToolArguments({ json: inputJson, truncated: finishReason === "length" }),
    }));

    const completedThinkingBlocks: ThinkingBlock[] = [...thinkingBlocks.values()].filter(
      (b) => b.signature,
    );

    yield {
      delta: "",
      finishReason,
      toolCalls: toolCalls.length > 0 ? toolCalls : undefined,
      thinkingBlocks: completedThinkingBlocks.length > 0 ? completedThinkingBlocks : undefined,
      usage: { inputTokens, outputTokens, cacheReadTokens, cacheWriteTokens },
      ...(rateLimitHint ? { rateLimitHint } : {}),
    };
  }
}

/**
 * A request ending on an assistant turn is a prefill, which Anthropic
 * rejects with extended thinking on or a forced tool choice. In those
 * cases close the conversation with a user turn instead of failing.
 */
function withoutForbiddenPrefill(params: {
  messages: AnthropicMessage[];
  forbidden: boolean;
}): AnthropicMessage[] {
  const { messages, forbidden } = params;
  if (!forbidden || messages[messages.length - 1]?.role !== "assistant") return messages;
  return [...messages, { role: "user", content: "Continue." }];
}

function isForcedToolChoice(choice: LLMToolChoice | undefined): boolean {
  return choice !== undefined && choice !== "auto" && choice !== "none";
}

function toAnthropicToolChoice(choice: LLMToolChoice): Record<string, string> {
  if (choice === "auto") return { type: "auto" };
  if (choice === "required") return { type: "any" };
  if (choice === "none") return { type: "none" };
  return { type: "tool", name: choice.name };
}

function mapStopReason(reason: string | undefined): LLMFinishReason {
  if (reason === "tool_use") return "tool_calls";
  if (reason === "max_tokens") return "length";
  return "stop";
}

/**
 * Read Anthropic's rate-limit headers off a Response and project them onto
 * the protocol-level `RateLimitHint`. Returns `undefined` when no headers
 * are present (e.g. test fakes, gateways that strip them) so consumers
 * fall back to round-robin / blind retry without spurious zero hints.
 *
 * Header names per Anthropic's public API docs:
 *   - x-ratelimit-remaining-tokens     — input-token budget remaining
 *   - x-ratelimit-remaining-requests   — request budget remaining
 *   - x-ratelimit-reset-tokens         — ISO-8601 reset timestamp (token bucket)
 *
 * The token reset is the most operationally useful timestamp. Falls back
 * to the requests reset header when the token reset is missing.
 */
function parseRateLimitHeaders(headers: Headers): RateLimitHint | undefined {
  const remainingTokens = parseIntHeader(headers.get("x-ratelimit-remaining-tokens"));
  const remainingRequests = parseIntHeader(headers.get("x-ratelimit-remaining-requests"));
  const resetsAt = parseDateHeader(
    headers.get("x-ratelimit-reset-tokens") ?? headers.get("x-ratelimit-reset-requests"),
  );
  if (remainingTokens === undefined && remainingRequests === undefined && resetsAt === undefined) {
    return undefined;
  }
  return {
    ...(remainingTokens !== undefined && { remainingTokens }),
    ...(remainingRequests !== undefined && { remainingRequests }),
    ...(resetsAt !== undefined && { resetsAt }),
  };
}

function parseIntHeader(value: string | null): number | undefined {
  if (!value) return undefined;
  const n = Number.parseInt(value, 10);
  return Number.isFinite(n) ? n : undefined;
}

function parseDateHeader(value: string | null): number | undefined {
  if (!value) return undefined;
  const t = Date.parse(value);
  return Number.isFinite(t) ? t : undefined;
}

async function* parseSSE(body: ReadableStream<Uint8Array>): AsyncIterable<SSEEvent> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      buffer += decoder.decode(value, { stream: true });
      const parts = buffer.split("\n\n");
      buffer = parts.pop() ?? "";
      for (const part of parts) {
        for (const line of part.split("\n")) {
          if (line.startsWith("data: ")) {
            const data = line.slice(6);
            if (data === "[DONE]") return;
            try {
              yield JSON.parse(data) as SSEEvent;
            } catch {}
          }
        }
      }
    }
  } finally {
    reader.releaseLock();
  }
}

/**
 * Turn the system prompt into Anthropic system blocks.
 *
 * Caching strategy: place a `cache_control` breakpoint on BOTH the first
 * and the last system block (when there are multiple). With two markers,
 * Anthropic caches two prefixes — one ending at the first block (typically
 * the always-stable agent persona) and one ending at the last block
 * (the full prefix including volatile cascade content). When the cascade
 * changes mid-conversation, we still hit cache on the persona prefix
 * instead of paying full token price.
 *
 * One block? Just mark it once. Anthropic's 4-breakpoint limit easily
 * accommodates persona + cascade + optional namespace/resource splits.
 *
 * Previously this used `.find()` which silently dropped all system
 * messages after the first one — fixed; now all blocks survive.
 */
function toSystemBlocks(systemMessages: SystemMessage[]): AnthropicContentBlock[] {
  if (systemMessages.length === 0) return [];
  const last = systemMessages.length - 1;

  return systemMessages.map((m, i) => {
    const cacheBoundary =
      i === last || (systemMessages.length > 1 && i === 0)
        ? { cache_control: { type: "ephemeral" as const } }
        : {};
    return {
      type: "text" as const,
      text: m.content,
      ...cacheBoundary,
    };
  });
}

/**
 * The system prompt is the system messages before the conversation starts.
 *
 * Instructions the engine adds during a turn stay where they are, as user
 * messages: moving them into the system prompt would change what comes before
 * every earlier reply. That loses the prompt cache, and models that tie their
 * thinking to the conversation reject the request.
 */
function splitSystemPrompt(messages: Message[]): {
  system: SystemMessage[];
  conversation: Message[];
} {
  const system: SystemMessage[] = [];
  const conversation: Message[] = [];
  for (const message of messages) {
    if (message.role !== "system") conversation.push(message);
    else if (conversation.length === 0) system.push(message);
    else conversation.push({ role: "user", content: message.content });
  }
  return { system, conversation };
}

/** Mark the last message, so the next call of the loop reads all of it from the cache. */
function withCachedConversation(params: {
  messages: AnthropicMessage[];
  enabled: boolean;
}): AnthropicMessage[] {
  const last = params.messages.at(-1);
  if (!params.enabled || last === undefined || last.role !== "user") return params.messages;
  const blocks: AnthropicContentBlock[] =
    typeof last.content === "string" ? [{ type: "text", text: last.content }] : last.content;
  const final = blocks.at(-1);
  if (final === undefined || final.text === "") return params.messages;
  return [
    ...params.messages.slice(0, -1),
    {
      ...last,
      content: [...blocks.slice(0, -1), { ...final, cache_control: { type: "ephemeral" } }],
    },
  ];
}

/** Whether the API refused earlier thinking because something before it changed. */
function isRejectedThinking(error: LLMHttpError): boolean {
  return (
    error.status === 400 && error.body.includes("The block is bound to a different conversation")
  );
}

/** The messages without any thinking, or undefined when they hold none. */
function withoutThinking(messages: Message[]): Message[] | undefined {
  const holds = (m: Message) => m.role === "assistant" && !!m.thinkingBlocks?.length;
  if (!messages.some(holds)) return undefined;
  return messages.map((m) => {
    if (m.role !== "assistant" || !holds(m)) return m;
    const { thinkingBlocks: _, ...rest } = m;
    return rest;
  });
}

function toAnthropicMessages(messages: Message[]): AnthropicMessage[] {
  const result: AnthropicMessage[] = [];

  for (const msg of messages) {
    if (msg.role === "system") continue;

    if (msg.role === "user") {
      result.push({ role: "user", content: toAnthropicUserContent(msg.content) });
      continue;
    }

    if (msg.role === "assistant") {
      // Anthropic rejects an assistant turn without text or tool use (an
      // aborted or empty reply); leave it out of the request.
      const text = msg.content?.trim() ? msg.content : undefined;
      if (text === undefined && !msg.toolCalls?.length) continue;
      const content: AnthropicContentBlock[] = [];
      // Thinking blocks must precede text/tool blocks and be replayed verbatim.
      // Blocks another provider produced (a `format`) are left out.
      for (const tb of msg.thinkingBlocks ?? []) {
        if (tb.format !== undefined) continue;
        content.push({ type: "thinking", thinking: tb.thinking, signature: tb.signature });
      }
      if (text !== undefined) content.push({ type: "text", text });
      for (const tc of msg.toolCalls ?? []) {
        content.push({ type: "tool_use", id: tc.id, name: tc.name, input: tc.input });
      }
      result.push({ role: "assistant", content });
      continue;
    }

    if (msg.role === "tool") {
      const last = result[result.length - 1];
      const { content, media } = withSendableMedia({
        message: msg,
        provider: PROVIDER,
        support: ANTHROPIC_CONTENT_SUPPORT,
      });
      const toolResult: AnthropicContentBlock = {
        type: "tool_result",
        tool_use_id: msg.toolCallId,
        content:
          media.length === 0
            ? content
            : [{ type: "text", text: content }, ...media.map(toAnthropicMedia)],
        ...(msg.isError === true && { is_error: true }),
      };

      // Results of one assistant turn share a user message; a user
      // message with its own content parts is never merged into.
      if (
        last?.role === "user" &&
        Array.isArray(last.content) &&
        last.content.every((b) => b.type === "tool_result")
      ) {
        last.content.push(toolResult);
      } else {
        result.push({ role: "user", content: [toolResult] });
      }
    }
  }

  return result;
}

/** A user message's content as Anthropic content: the string itself, or one block per part. */
function toAnthropicUserContent(content: MessageContent): string | AnthropicContentBlock[] {
  if (typeof content === "string") return content;
  return content.map((part): AnthropicContentBlock => {
    if (part.type === "text") return { type: "text", text: part.text };
    assertMediaSupported({ provider: PROVIDER, support: ANTHROPIC_CONTENT_SUPPORT, part });
    return toAnthropicMedia(part);
  });
}

function toAnthropicMedia(part: MediaPart): AnthropicContentBlock {
  if (part.type === "image") return { type: "image", source: toAnthropicSource(part) };
  return {
    type: "document",
    source: toAnthropicSource(part),
    ...(part.filename !== undefined && { title: part.filename }),
  };
}

function toAnthropicSource(part: MediaPart): AnthropicMediaSource {
  const source = sendableSource({ provider: PROVIDER, part });
  if (source.type === "url") return { type: "url", url: source.url };
  return { type: "base64", media_type: source.mediaType, data: source.data };
}

function parseAnthropicResponse(data: AnthropicResponse): LLMResponse {
  let text = "";
  const toolCalls: ToolCall[] = [];
  const thinkingBlocks: ThinkingBlock[] = [];

  for (const block of data.content) {
    if (block.type === "thinking" && block.signature) {
      // The text is empty when the model omits it; the signature still has to be sent back.
      thinkingBlocks.push({ thinking: block.thinking ?? "", signature: block.signature });
    } else if (block.type === "text" && block.text) {
      // A reply can split its text across several blocks (e.g. around
      // citations or tool use) — keep all of it.
      text += block.text;
    } else if (block.type === "tool_use" && block.id && block.name) {
      toolCalls.push({ id: block.id, name: block.name, input: block.input });
    }
  }

  return {
    content: text === "" ? null : text,
    toolCalls: toolCalls.length > 0 ? toolCalls : undefined,
    thinkingBlocks: thinkingBlocks.length > 0 ? thinkingBlocks : undefined,
    finishReason: mapStopReason(data.stop_reason),
    usage: {
      inputTokens: data.usage.input_tokens,
      outputTokens: data.usage.output_tokens,
      cacheReadTokens: data.usage.cache_read_input_tokens ?? 0,
      cacheWriteTokens: data.usage.cache_creation_input_tokens ?? 0,
    },
  };
}
