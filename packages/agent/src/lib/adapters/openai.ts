import type {
  LLMProvider,
  LLMChatParams,
  LLMResponse,
  LLMStreamChunk,
  LLMFinishReason,
  LLMToolChoice,
  LLMUsage,
} from "../llm-provider.ts";
import type { Message, ToolCall } from "../message.ts";
import type { MessageContent } from "../content-part.ts";
import {
  assertMediaSupported,
  sendableSource,
  COMMON_IMAGE_MEDIA_TYPES,
  dataUrl,
  UnsupportedContentError,
  type ContentSupport,
} from "./content-support.ts";
import { mediaAfterToolResults } from "./tool-media.ts";
import {
  LLMHttpError,
  LLMStreamInterruptedError,
  httpErrorFromResponse,
  parseToolArguments,
  resolveHttpOptions,
  startLLMRequest,
  type LLMHttpOptions,
} from "./llm-http.ts";

interface OpenAIMessage {
  role: "system" | "user" | "assistant" | "tool";
  content?: string | null | OpenAIContentPart[];
  tool_calls?: OpenAIToolCall[];
  tool_call_id?: string;
}

type OpenAIContentPart =
  | { type: "text"; text: string }
  | { type: "image_url"; image_url: { url: string } }
  | { type: "file"; file: { filename: string; file_data: string } };

interface OpenAIToolCall {
  id: string;
  type: "function";
  function: { name: string; arguments: string };
}

interface OpenAIResponse {
  choices: Array<{
    message: {
      content: string | null;
      tool_calls?: OpenAIToolCall[];
    };
    finish_reason: string;
  }>;
  usage: OpenAIUsage;
}

export interface OpenAIOptions extends LLMHttpOptions {
  apiKey?: string;
  /**
   * API root including the version segment; requests go to
   * `${baseUrl}/chat/completions`. Default: `https://api.openai.com/v1`.
   */
  baseUrl?: string;
  defaultHeaders?: Record<string, string>;
  /** Provider name on errors and metrics. Default: `"openai"`. */
  providerName?: string;
  /**
   * Image and file parts the server accepts. Default:
   * {@link OPENAI_CONTENT_SUPPORT} (OpenAI's own API). Set it for a
   * compatible server with other limits; `{}` refuses every media part.
   */
  contentSupport?: ContentSupport;
}

/**
 * What OpenAI Chat Completions accepts: images inline or by URL
 * (`image_url` parts) and PDFs inline (`file` parts). File URLs are not
 * accepted by the API.
 */
export const OPENAI_CONTENT_SUPPORT: ContentSupport = {
  image: { base64: true, url: true, mediaTypes: COMMON_IMAGE_MEDIA_TYPES },
  file: { base64: true, url: false, mediaTypes: ["application/pdf"] },
};

/**
 * Create an `LLMProvider` for the OpenAI Chat Completions API, or any
 * server compatible with it (`baseUrl`).
 *
 * User image parts become `image_url` parts (a `data:` URL for inline
 * bytes) and file parts `file` parts; a part outside `contentSupport`
 * throws `UnsupportedContentError` before the request is made.
 *
 * Failures throw `LLMHttpError` (HTTP errors and streamed error chunks),
 * `LLMTimeoutError` (after `timeoutMs`) or `LLMStreamInterruptedError`
 * (stream ended without a finish reason). Tool arguments that are not
 * valid JSON become a `ToolCall.inputError` the model sees as the tool
 * result.
 */
export function openai(model: string, options: OpenAIOptions = {}): LLMProvider {
  const apiKey = options.apiKey ?? process.env["OPENAI_API_KEY"];
  const baseUrl = (options.baseUrl ?? "https://api.openai.com/v1").replace(/\/$/, "");
  const provider = options.providerName ?? "openai";
  const contentSupport = options.contentSupport ?? OPENAI_CONTENT_SUPPORT;
  const http = resolveHttpOptions(options);

  function buildBody(params: LLMChatParams, stream?: boolean): Record<string, unknown> {
    return {
      model,
      messages: toOpenAIMessages({ messages: params.messages, provider, contentSupport }),
      ...(params.temperature !== undefined ? { temperature: params.temperature } : {}),
      ...(params.maxTokens !== undefined ? { max_tokens: params.maxTokens } : {}),
      ...(params.tools && params.tools.length > 0
        ? {
            tools: params.tools.map((t) => ({
              type: "function",
              function: { name: t.name, description: t.description, parameters: t.parameters },
            })),
            tool_choice: toOpenAIToolChoice(params.toolChoice ?? "auto"),
          }
        : {}),
      ...(stream ? { stream: true, stream_options: { include_usage: true } } : {}),
    };
  }

  function headers(): Record<string, string> {
    return {
      "content-type": "application/json",
      authorization: `Bearer ${apiKey ?? ""}`,
      ...options.defaultHeaders,
    };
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
        const resp = await http.fetch(`${baseUrl}/chat/completions`, {
          method: "POST",
          headers: headers(),
          body: JSON.stringify(buildBody(params)),
          signal: request.signal,
        });
        if (!resp.ok) {
          throw await httpErrorFromResponse({ provider, response: resp, clock: http.clock });
        }
        const data = (await resp.json()) as OpenAIResponse;
        return parseOpenAIResponse({ data, provider });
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
        yield* streamCompletions(params, request.signal);
      } catch (err) {
        throw request.mapError(err);
      } finally {
        request.dispose();
      }
    },
  };

  async function* streamCompletions(
    params: LLMChatParams,
    signal: AbortSignal,
  ): AsyncIterable<LLMStreamChunk> {
    const resp = await http.fetch(`${baseUrl}/chat/completions`, {
      method: "POST",
      headers: headers(),
      body: JSON.stringify(buildBody(params, true)),
      signal,
    });

    if (!resp.ok) {
      throw await httpErrorFromResponse({ provider, response: resp, clock: http.clock });
    }

    // Accumulate tool call deltas keyed by index
    const toolAcc = new Map<number, { id: string; name: string; argsJson: string }>();
    let finishReason: LLMFinishReason | undefined;
    let streamedUsage: LLMUsage = { inputTokens: 0, outputTokens: 0 };

    for await (const chunk of parseSSE(resp.body!)) {
      if (chunk.error) {
        // Compatible servers report a failure after the 200 as an error chunk.
        throw new LLMHttpError({
          status: streamErrorStatus(chunk.error),
          provider,
          body: JSON.stringify(chunk),
        });
      }
      const choice = (
        chunk.choices as Array<{
          delta: {
            content?: string | null;
            tool_calls?: Array<{
              index: number;
              id?: string;
              function?: { name?: string; arguments?: string };
            }>;
          };
          finish_reason?: string | null;
        }>
      )?.[0];

      if (!choice) {
        // usage-only chunk (stream_options: include_usage)
        const usage = chunk.usage as OpenAIUsage | undefined;
        if (usage) streamedUsage = toLLMUsage(usage);
        continue;
      }

      if (choice.finish_reason) finishReason = mapFinishReason(choice.finish_reason);

      const { delta } = choice;

      if (delta.content) {
        yield { delta: delta.content };
      }

      for (const tc of delta.tool_calls ?? []) {
        const acc = toolAcc.get(tc.index);
        if (!acc) {
          toolAcc.set(tc.index, {
            id: tc.id ?? "",
            name: tc.function?.name ?? "",
            argsJson: tc.function?.arguments ?? "",
          });
        } else {
          // Some OpenAI-compatible servers send the id or name on a later
          // delta than the first one of the call.
          if (!acc.id && tc.id) acc.id = tc.id;
          if (!acc.name && tc.function?.name) acc.name = tc.function.name;
          acc.argsJson += tc.function?.arguments ?? "";
        }
      }
    }

    if (finishReason === undefined) {
      throw new LLMStreamInterruptedError({
        provider,
        detail: "the stream ended without a finish_reason",
      });
    }

    const truncated = finishReason === "length";
    const toolCalls: ToolCall[] = [...toolAcc.values()].map(({ id, name, argsJson }) => ({
      id,
      name,
      ...parseToolArguments({ json: argsJson, truncated }),
    }));

    yield {
      delta: "",
      finishReason,
      toolCalls: toolCalls.length > 0 ? toolCalls : undefined,
      usage: streamedUsage,
    };
  }
}

function toOpenAIToolChoice(choice: LLMToolChoice): unknown {
  if (typeof choice === "string") return choice;
  return { type: "function", function: { name: choice.name } };
}

function mapFinishReason(reason: string): LLMFinishReason {
  if (reason === "tool_calls") return "tool_calls";
  if (reason === "length") return "length";
  return "stop";
}

/** HTTP status for a streamed error chunk: its numeric `code`, else 500. */
function streamErrorStatus(error: unknown): number {
  const code = (error as { code?: unknown } | null)?.code;
  const n = typeof code === "number" ? code : Number(code);
  return Number.isInteger(n) && n >= 400 && n < 600 ? n : 500;
}

async function* parseSSE(body: ReadableStream<Uint8Array>): AsyncIterable<Record<string, unknown>> {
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
              yield JSON.parse(data) as Record<string, unknown>;
            } catch {}
          }
        }
      }
    }
  } finally {
    reader.releaseLock();
  }
}

/** A user message's content as OpenAI content: the string itself, or one part per part. */
function toOpenAIUserContent(params: {
  content: MessageContent;
  provider: string;
  contentSupport: ContentSupport;
}): string | OpenAIContentPart[] {
  const { content, provider, contentSupport } = params;
  if (typeof content === "string") return content;
  return content.map((part): OpenAIContentPart => {
    if (part.type === "text") return { type: "text", text: part.text };
    assertMediaSupported({ provider, support: contentSupport, part });
    const source = sendableSource({ provider, part });
    if (part.type === "image") {
      return {
        type: "image_url",
        image_url: { url: source.type === "url" ? source.url : dataUrl(source) },
      };
    }
    if (source.type === "url") {
      // Chat Completions has no file-URL part, whatever `contentSupport` says.
      throw new UnsupportedContentError({
        provider,
        part,
        reason: "file URLs are not supported; pass the bytes inline (base64)",
      });
    }
    return {
      type: "file",
      file: { filename: part.filename ?? "file", file_data: dataUrl(source) },
    };
  });
}

function toOpenAIMessages(params: {
  messages: Message[];
  provider: string;
  contentSupport: ContentSupport;
}): OpenAIMessage[] {
  const { provider, contentSupport } = params;
  const messages = mediaAfterToolResults({ ...params, support: contentSupport });
  const result: OpenAIMessage[] = [];
  for (const msg of messages) {
    if (msg.role === "system") {
      result.push({ role: "system", content: msg.content });
    } else if (msg.role === "user") {
      result.push({
        role: "user",
        content: toOpenAIUserContent({ content: msg.content, provider, contentSupport }),
      });
    } else if (msg.role === "tool") {
      result.push({ role: "tool", tool_call_id: msg.toolCallId, content: msg.content });
    } else {
      // An assistant turn without text or tool calls (an aborted or empty
      // reply) is rejected by the API; leave it out of the request.
      const text = msg.content?.trim() ? msg.content : null;
      if (text === null && !msg.toolCalls?.length) continue;
      const openaiMsg: OpenAIMessage = { role: "assistant", content: text };
      if (msg.toolCalls && msg.toolCalls.length > 0) {
        openaiMsg.tool_calls = msg.toolCalls.map((tc) => ({
          id: tc.id,
          type: "function",
          function: { name: tc.name, arguments: JSON.stringify(tc.input) },
        }));
      }
      result.push(openaiMsg);
    }
  }
  return result;
}

function parseOpenAIResponse(args: { data: OpenAIResponse; provider: string }): LLMResponse {
  const { data, provider } = args;
  const choice = data.choices[0];
  if (!choice) throw new Error(`${provider} returned no choices`);

  const finishReason = mapFinishReason(choice.finish_reason);
  const toolCalls: ToolCall[] = (choice.message.tool_calls ?? []).map((tc) => ({
    id: tc.id,
    name: tc.function.name,
    ...parseToolArguments({ json: tc.function.arguments, truncated: finishReason === "length" }),
  }));

  return {
    content: choice.message.content,
    toolCalls: toolCalls.length > 0 ? toolCalls : undefined,
    finishReason,
    usage: toLLMUsage(data.usage),
  };
}

interface OpenAIUsage {
  prompt_tokens?: number;
  completion_tokens?: number;
  prompt_tokens_details?: { cached_tokens?: number };
  completion_tokens_details?: { reasoning_tokens?: number };
}

/** OpenAI's prompt count includes cached tokens; `LLMUsage.inputTokens` does not. */
function toLLMUsage(usage: OpenAIUsage): LLMUsage {
  const cached = usage.prompt_tokens_details?.cached_tokens ?? 0;
  const reasoning = usage.completion_tokens_details?.reasoning_tokens ?? 0;
  return {
    inputTokens: Math.max(0, (usage.prompt_tokens ?? 0) - cached),
    outputTokens: usage.completion_tokens ?? 0,
    ...(cached > 0 && { cacheReadTokens: cached }),
    ...(reasoning > 0 && { reasoningTokens: reasoning }),
  };
}
