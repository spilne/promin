// ---------------------------------------------------------------------------
// OpenAI Responses API adapter (`POST /v1/responses`).
//
// Stateless by design: every request sets `store: false` and sends the
// whole transcript, and asks for `include: ["reasoning.encrypted_content"]`
// so reasoning models return their reasoning items in encrypted form. The
// adapter keeps each item as a `ThinkingBlock` (`format: "openai-responses"`,
// the encrypted content as `signature`, the item id in `data`) on the
// assistant message, and sends it back in front of the function calls it
// led to. A durable turn that is replayed, resumed on another replica or
// retried therefore needs nothing from OpenAI's servers: chaining with
// `previous_response_id` would make every later call depend on a response
// OpenAI keeps for a limited time (and not at all under zero data
// retention), and a replay after that window would fail.
// ---------------------------------------------------------------------------

import type {
  LLMChatParams,
  LLMFinishReason,
  LLMProvider,
  LLMResponse,
  LLMStreamChunk,
  LLMToolChoice,
  LLMUsage,
} from "../llm-provider.ts";
import type { Message, ThinkingBlock, ToolCall } from "../message.ts";
import type { MessageContent } from "../content-part.ts";
import {
  assertMediaSupported,
  sendableSource,
  COMMON_IMAGE_MEDIA_TYPES,
  dataUrl,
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
import { rateLimitHintFromHeaders } from "./rate-limit-headers.ts";

/** `ThinkingBlock.format` of the reasoning items this adapter keeps and replays. */
export const OPENAI_RESPONSES_FORMAT = "openai-responses";

export type OpenAIReasoningEffort = "none" | "minimal" | "low" | "medium" | "high" | "xhigh";

export interface OpenAIResponsesOptions extends LLMHttpOptions {
  apiKey?: string;
  /**
   * API root including the version segment; requests go to
   * `${baseUrl}/responses`. Default: `https://api.openai.com/v1`.
   */
  baseUrl?: string;
  defaultHeaders?: Record<string, string>;
  /** Provider name on errors and metrics. Default: `"openai"`. */
  providerName?: string;
  /**
   * Image and file parts the server accepts. Default:
   * {@link OPENAI_RESPONSES_CONTENT_SUPPORT}.
   */
  contentSupport?: ContentSupport;
  /**
   * Reasoning settings for reasoning models. `effort` defaults to the
   * model's own default, or is derived from `thinkingBudgetTokens` when a
   * call sets it (up to 2k tokens: low, up to 8k: medium, above: high).
   * `summary` asks for readable reasoning summaries, which arrive as
   * thinking text. Leave unset for models without reasoning.
   */
  reasoning?: {
    effort?: OpenAIReasoningEffort;
    summary?: "auto" | "concise" | "detailed";
  };
}

/**
 * What the Responses API accepts: images inline or by URL (`input_image`)
 * and PDFs inline or by URL (`input_file`).
 */
export const OPENAI_RESPONSES_CONTENT_SUPPORT: ContentSupport = {
  image: { base64: true, url: true, mediaTypes: COMMON_IMAGE_MEDIA_TYPES },
  file: { base64: true, url: true, mediaTypes: ["application/pdf"] },
};

// -- Wire types --------------------------------------------------------------

type InputContentPart =
  | { type: "input_text"; text: string }
  | { type: "input_image"; image_url: string; detail: "auto" }
  | { type: "input_file"; filename: string; file_data: string }
  | { type: "input_file"; file_url: string; filename?: string };

type InputItem =
  | { role: "system" | "user" | "assistant"; content: string | InputContentPart[] }
  | {
      type: "reasoning";
      id: string;
      summary: Array<{ type: "summary_text"; text: string }>;
      encrypted_content: string;
    }
  | { type: "function_call"; call_id: string; name: string; arguments: string }
  | { type: "function_call_output"; call_id: string; output: string | InputContentPart[] };

interface ReasoningItem {
  type: "reasoning";
  id: string;
  summary?: Array<{ type: string; text: string }>;
  encrypted_content?: string | null;
}

interface MessageItem {
  type: "message";
  id?: string;
  role: "assistant";
  content?: Array<{ type: "output_text"; text: string } | { type: "refusal"; refusal: string }>;
}

interface FunctionCallItem {
  type: "function_call";
  id?: string;
  call_id: string;
  name: string;
  arguments: string;
}

type OutputItem = ReasoningItem | MessageItem | FunctionCallItem | { type: string };

interface ResponsesUsage {
  input_tokens?: number;
  output_tokens?: number;
  input_tokens_details?: { cached_tokens?: number };
  output_tokens_details?: { reasoning_tokens?: number };
}

interface ResponseObject {
  id?: string;
  status?: "completed" | "incomplete" | "failed" | "in_progress" | "cancelled" | "queued";
  output?: OutputItem[];
  usage?: ResponsesUsage | null;
  incomplete_details?: { reason?: string } | null;
  error?: { code?: string; message?: string } | null;
}

/**
 * Create an `LLMProvider` for the OpenAI Responses API (`/v1/responses`).
 *
 * Function tools map to `function` tools, tool calls come back as
 * `ToolCall`s (by `call_id`) and tool results go out as
 * `function_call_output` items. Reasoning items are kept on the assistant
 * message and replayed statelessly (see the file header). Usage reports
 * cached input as `cacheReadTokens` (excluded from `inputTokens`) and
 * reasoning tokens as `reasoningTokens`. Image parts become `input_image`,
 * file parts `input_file`.
 *
 * Failures throw `LLMHttpError` (HTTP errors, `error` events and failed
 * responses, mapped to the status the error stands for), `LLMTimeoutError`
 * or `LLMStreamInterruptedError` (the stream ended before the response
 * finished), so `classifyLLMError` and the failover wrappers treat it like
 * every other adapter.
 */
export function openaiResponses(model: string, options: OpenAIResponsesOptions = {}): LLMProvider {
  const apiKey = options.apiKey ?? process.env["OPENAI_API_KEY"];
  const baseUrl = (options.baseUrl ?? "https://api.openai.com/v1").replace(/\/$/, "");
  const provider = options.providerName ?? "openai";
  const contentSupport = options.contentSupport ?? OPENAI_RESPONSES_CONTENT_SUPPORT;
  const http = resolveHttpOptions(options);

  function buildBody(params: LLMChatParams, stream: boolean): Record<string, unknown> {
    const reasoning = reasoningSettings({ options, params });
    return {
      model,
      input: toInputItems({ messages: params.messages, provider, contentSupport }),
      store: false,
      include: ["reasoning.encrypted_content"],
      ...(params.temperature !== undefined && { temperature: params.temperature }),
      ...(params.maxTokens !== undefined && { max_output_tokens: params.maxTokens }),
      ...(reasoning && { reasoning }),
      ...(params.tools &&
        params.tools.length > 0 && {
          tools: params.tools.map((t) => ({
            type: "function",
            name: t.name,
            description: t.description,
            parameters: t.parameters,
            strict: false,
          })),
          tool_choice: toToolChoice(params.toolChoice ?? "auto"),
        }),
      ...(stream && { stream: true }),
    };
  }

  async function post(params: {
    chat: LLMChatParams;
    stream: boolean;
    signal: AbortSignal;
  }): Promise<Response> {
    const resp = await http.fetch(`${baseUrl}/responses`, {
      method: "POST",
      headers: {
        "content-type": "application/json",
        authorization: `Bearer ${apiKey ?? ""}`,
        ...options.defaultHeaders,
      },
      body: JSON.stringify(buildBody(params.chat, params.stream)),
      signal: params.signal,
    });
    if (!resp.ok) {
      throw await httpErrorFromResponse({ provider, response: resp, clock: http.clock });
    }
    return resp;
  }

  return {
    async chat(params: LLMChatParams): Promise<LLMResponse> {
      const request = startLLMRequest({
        provider,
        signal: params.signal,
        timeoutMs: http.timeoutMs,
        clock: http.clock,
      });
      try {
        const resp = await post({ chat: params, stream: false, signal: request.signal });
        const data = (await resp.json()) as ResponseObject;
        const rateLimitHint = rateLimitHintFromHeaders({
          headers: resp.headers,
          nowMs: http.clock.currentTimeMs(),
        });
        return {
          ...parseResponse({ data, provider }),
          ...(rateLimitHint && { rateLimitHint }),
        };
      } catch (err) {
        throw request.mapError(err);
      } finally {
        request.dispose();
      }
    },

    async *chatStream(params: LLMChatParams): AsyncIterable<LLMStreamChunk> {
      const request = startLLMRequest({
        provider,
        signal: params.signal,
        timeoutMs: http.timeoutMs,
        clock: http.clock,
      });
      try {
        const resp = await post({ chat: params, stream: true, signal: request.signal });
        const rateLimitHint = rateLimitHintFromHeaders({
          headers: resp.headers,
          nowMs: http.clock.currentTimeMs(),
        });
        for await (const chunk of streamResponse({ body: resp.body!, provider })) {
          yield chunk.finishReason && rateLimitHint ? { ...chunk, rateLimitHint } : chunk;
        }
      } catch (err) {
        throw request.mapError(err);
      } finally {
        request.dispose();
      }
    },
  };
}

function reasoningSettings(params: {
  options: OpenAIResponsesOptions;
  params: LLMChatParams;
}): { effort?: OpenAIReasoningEffort; summary?: string } | undefined {
  const configured = params.options.reasoning;
  const budget = params.params.thinkingBudgetTokens;
  const effort =
    configured?.effort ??
    (budget === undefined
      ? undefined
      : budget <= 2_048
        ? "low"
        : budget <= 8_192
          ? "medium"
          : "high");
  if (effort === undefined && configured?.summary === undefined) return undefined;
  return {
    ...(effort !== undefined && { effort }),
    ...(configured?.summary !== undefined && { summary: configured.summary }),
  };
}

function toToolChoice(choice: LLMToolChoice): unknown {
  if (typeof choice === "string") return choice;
  return { type: "function", name: choice.name };
}

// -- Request mapping ---------------------------------------------------------

function toUserContent(params: {
  content: MessageContent;
  provider: string;
  contentSupport: ContentSupport;
}): string | InputContentPart[] {
  const { content, provider, contentSupport } = params;
  if (typeof content === "string") return content;
  return content.map((part): InputContentPart => {
    if (part.type === "text") return { type: "input_text", text: part.text };
    assertMediaSupported({ provider, support: contentSupport, part });
    const source = sendableSource({ provider, part });
    if (part.type === "image") {
      return {
        type: "input_image",
        image_url: source.type === "url" ? source.url : dataUrl(source),
        detail: "auto",
      };
    }
    if (source.type === "url") {
      return {
        type: "input_file",
        file_url: source.url,
        ...(part.filename !== undefined && { filename: part.filename }),
      };
    }
    return { type: "input_file", filename: part.filename ?? "file", file_data: dataUrl(source) };
  });
}

/** Reasoning items this adapter can send back: its own format, with encrypted content. */
function replayableReasoning(blocks: ThinkingBlock[] | undefined): InputItem[] {
  const items: InputItem[] = [];
  for (const block of blocks ?? []) {
    const id = block.data?.["id"];
    if (block.format !== OPENAI_RESPONSES_FORMAT || typeof id !== "string" || !block.signature) {
      continue;
    }
    items.push({
      type: "reasoning",
      id,
      summary: block.thinking ? [{ type: "summary_text", text: block.thinking }] : [],
      encrypted_content: block.signature,
    });
  }
  return items;
}

function toInputItems(params: {
  messages: Message[];
  provider: string;
  contentSupport: ContentSupport;
}): InputItem[] {
  const { messages, provider, contentSupport } = params;
  const items: InputItem[] = [];
  for (const msg of messages) {
    if (msg.role === "system") {
      items.push({ role: "system", content: msg.content });
    } else if (msg.role === "user") {
      items.push({
        role: "user",
        content: toUserContent({ content: msg.content, provider, contentSupport }),
      });
    } else if (msg.role === "tool") {
      const result = withSendableMedia({ message: msg, provider, support: contentSupport });
      const { content: text, media } = result;
      const content: MessageContent = media.length > 0 ? [{ type: "text", text }, ...media] : text;
      const output = toUserContent({ content, provider, contentSupport });
      items.push({ type: "function_call_output", call_id: msg.toolCallId, output });
    } else {
      items.push(...replayableReasoning(msg.thinkingBlocks));
      if (msg.content?.trim()) items.push({ role: "assistant", content: msg.content });
      for (const tc of msg.toolCalls ?? []) {
        items.push({
          type: "function_call",
          call_id: tc.id,
          name: tc.name,
          arguments: JSON.stringify(tc.input),
        });
      }
    }
  }
  return items;
}

// -- Response mapping --------------------------------------------------------

/** The HTTP status an error code in a failed response or `error` event stands for. */
function statusForErrorCode(code: string | undefined): number {
  switch (code) {
    case "rate_limit_exceeded":
    case "insufficient_quota":
      return 429;
    case "context_length_exceeded":
    case "invalid_prompt":
    case "invalid_request_error":
    case "invalid_image":
    case "invalid_image_format":
    case "invalid_base64_image":
    case "invalid_image_url":
    case "image_too_large":
    case "image_too_small":
    case "image_parse_error":
    case "image_content_policy_violation":
    case "invalid_image_mode":
    case "image_file_too_large":
    case "unsupported_image_media_type":
    case "empty_image_file":
    case "failed_to_download_image":
    case "image_file_not_found":
      return 400;
    case "server_overloaded":
    case "slow_down":
      return 503;
    default:
      // An unknown failure after the request was accepted: treat as a server error.
      return 500;
  }
}

function failedResponseError(params: { data: ResponseObject; provider: string }): LLMHttpError {
  return new LLMHttpError({
    status: statusForErrorCode(params.data.error?.code),
    provider: params.provider,
    body: JSON.stringify(params.data.error ?? { status: params.data.status }),
  });
}

function toUsage(usage: ResponsesUsage | null | undefined): LLMUsage | undefined {
  if (!usage) return undefined;
  const cached = usage.input_tokens_details?.cached_tokens ?? 0;
  const reasoning = usage.output_tokens_details?.reasoning_tokens ?? 0;
  return {
    inputTokens: Math.max(0, (usage.input_tokens ?? 0) - cached),
    outputTokens: usage.output_tokens ?? 0,
    ...(cached > 0 && { cacheReadTokens: cached }),
    ...(reasoning > 0 && { reasoningTokens: reasoning }),
  };
}

function toThinkingBlock(item: ReasoningItem): ThinkingBlock {
  return {
    thinking: (item.summary ?? []).map((s) => s.text).join("\n\n"),
    signature: item.encrypted_content ?? "",
    format: OPENAI_RESPONSES_FORMAT,
    data: { id: item.id },
  };
}

function isReasoning(item: OutputItem): item is ReasoningItem {
  return item.type === "reasoning";
}
function isMessage(item: OutputItem): item is MessageItem {
  return item.type === "message";
}
function isFunctionCall(item: OutputItem): item is FunctionCallItem {
  return item.type === "function_call";
}

function messageText(item: MessageItem): string {
  return (item.content ?? [])
    .map((part) => (part.type === "output_text" ? part.text : part.refusal))
    .join("");
}

function parseResponse(args: { data: ResponseObject; provider: string }): LLMResponse {
  const { data, provider } = args;
  if (data.status === "failed") throw failedResponseError({ data, provider });

  const output = data.output ?? [];
  const truncated =
    data.status === "incomplete" && data.incomplete_details?.reason === "max_output_tokens";
  const text = output.filter(isMessage).map(messageText).join("");
  const toolCalls: ToolCall[] = output.filter(isFunctionCall).map((item) => ({
    id: item.call_id,
    name: item.name,
    ...parseToolArguments({ json: item.arguments, truncated }),
  }));
  const thinkingBlocks = output.filter(isReasoning).map(toThinkingBlock);
  const finishReason: LLMFinishReason = truncated
    ? "length"
    : data.status === "incomplete"
      ? "error"
      : toolCalls.length > 0
        ? "tool_calls"
        : "stop";
  const usage = toUsage(data.usage);

  return {
    content: text === "" ? null : text,
    finishReason,
    ...(toolCalls.length > 0 && { toolCalls }),
    ...(thinkingBlocks.length > 0 && { thinkingBlocks }),
    ...(usage && { usage }),
  };
}

// -- Streaming ---------------------------------------------------------------

interface StreamEvent {
  type?: string;
  delta?: string;
  output_index?: number;
  item?: OutputItem;
  response?: ResponseObject;
  code?: string;
  message?: string;
}

/**
 * Turn the Responses event stream into promin chunks: text and reasoning
 * summary deltas as they arrive, then one final chunk built from the
 * completed output items (the terminal event's response when it carries
 * them, else the `output_item.done` items).
 */
async function* streamResponse(args: {
  body: ReadableStream<Uint8Array>;
  provider: string;
}): AsyncIterable<LLMStreamChunk> {
  const { body, provider } = args;
  const doneItems = new Map<number, OutputItem>();

  for await (const event of parseSSE(body)) {
    switch (event.type) {
      case "response.output_text.delta":
      case "response.refusal.delta":
        if (event.delta) yield { delta: event.delta };
        break;
      case "response.reasoning_summary_text.delta":
        if (event.delta) yield { delta: "", thinkingDelta: event.delta };
        break;
      case "response.output_item.done":
        if (event.item && event.output_index !== undefined) {
          doneItems.set(event.output_index, event.item);
        }
        break;
      case "error":
        throw new LLMHttpError({
          status: statusForErrorCode(event.code),
          provider,
          body: JSON.stringify(event),
        });
      case "response.failed":
        throw failedResponseError({ data: event.response ?? { status: "failed" }, provider });
      case "response.completed":
      case "response.incomplete": {
        const response = event.response ?? {};
        const output =
          response.output && response.output.length > 0
            ? response.output
            : [...doneItems.entries()].sort(([a], [b]) => a - b).map(([, item]) => item);
        const parsed = parseResponse({ data: { ...response, output }, provider });
        yield {
          delta: "",
          finishReason: parsed.finishReason,
          ...(parsed.toolCalls && { toolCalls: parsed.toolCalls }),
          ...(parsed.thinkingBlocks && { thinkingBlocks: parsed.thinkingBlocks }),
          ...(parsed.usage && { usage: parsed.usage }),
        };
        return;
      }
      default:
        break;
    }
  }
  throw new LLMStreamInterruptedError({
    provider,
    detail: "the stream ended before response.completed",
  });
}

async function* parseSSE(body: ReadableStream<Uint8Array>): AsyncIterable<StreamEvent> {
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
        const data = part
          .split("\n")
          .filter((line) => line.startsWith("data:"))
          .map((line) => line.slice(5).trimStart())
          .join("\n");
        if (data === "" || data === "[DONE]") continue;
        try {
          yield JSON.parse(data) as StreamEvent;
        } catch {
          // Not JSON (a keep-alive comment): skip.
        }
      }
    }
  } finally {
    reader.releaseLock();
  }
}
