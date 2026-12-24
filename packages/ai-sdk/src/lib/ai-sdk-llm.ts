// ---------------------------------------------------------------------------
// aiSdkLLM — a promin `LLMProvider` over any AI SDK language model
// provider (the `@ai-sdk/provider` LanguageModelV4 specification), so an
// agent can use every `@ai-sdk/*` provider package without promin
// hand-writing an adapter for it.
//
// The bridge talks to the model's `doGenerate` / `doStream` directly, not
// through `generateText`: promin's agent loop owns tool execution,
// retries and failover, so the AI SDK's own loop and retries stay out of
// the way.
// ---------------------------------------------------------------------------

import type {
  JSONObject,
  LanguageModelV4,
  LanguageModelV4CallOptions,
  LanguageModelV4Content,
  LanguageModelV4FilePart,
  LanguageModelV4FinishReason,
  LanguageModelV4FunctionTool,
  LanguageModelV4Message,
  LanguageModelV4StreamPart,
  LanguageModelV4TextPart,
  LanguageModelV4ToolResultPart,
  LanguageModelV4Usage,
  SharedV4Headers,
  SharedV4ProviderMetadata,
  SharedV4ProviderOptions,
} from "@ai-sdk/provider";
import {
  assertMediaSupported,
  sendableSource,
  LLMStreamInterruptedError,
  parseToolArguments,
  rateLimitHintFromHeaders,
  UnsupportedContentError,
  type ContentSupport,
  type LLMChatParams,
  type LLMFinishReason,
  type LLMProvider,
  type LLMResponse,
  type LLMStreamChunk,
  type LLMToolChoice,
  type LLMUsage,
  type MediaPart,
  type MessageContent,
  type Message,
  type RateLimitHint,
  type ThinkingBlock,
  type ToolCall,
  mediaAfterToolResults,
} from "@promin/agent";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import { mapAiSdkError } from "./ai-sdk-errors.ts";

export type AiSdkReasoningEffort = NonNullable<LanguageModelV4CallOptions["reasoning"]>;

export interface AiSdkLLMOptions {
  /**
   * Provider-specific options sent on every call (the AI SDK's
   * `providerOptions`, keyed by provider, e.g. `{ openai: { ... } }`).
   */
  providerOptions?: SharedV4ProviderOptions;
  /** Extra HTTP headers sent on every call. */
  headers?: Record<string, string>;
  /**
   * Image and file parts the model accepts. Default: any image or file,
   * inline or by URL; a URL the model does not fetch itself (outside its
   * `supportedUrls`) is refused with `UnsupportedContentError` before the
   * call. Set it to refuse parts the model cannot read (`{}` for a
   * text-only model).
   */
  contentSupport?: ContentSupport;
  /**
   * Reasoning effort for reasoning models. When unset, a call's
   * `thinkingBudgetTokens` picks one (up to 2k tokens: low, up to 8k:
   * medium, above: high); otherwise the provider's default applies.
   */
  reasoning?: AiSdkReasoningEffort;
  /** Name on errors and metrics. Default: the model's `provider`. */
  providerName?: string;
  /** Time source for rate-limit resets and Retry-After dates. Default: `SystemWallClock`. */
  clock?: WallClock;
}

const ANY_MEDIA: ContentSupport = {
  image: { base64: true, url: true },
  file: { base64: true, url: true },
};

/**
 * Wrap an AI SDK language model as a promin `LLMProvider`.
 *
 * - Tools: promin tool definitions become `function` tools (their JSON
 *   schema as `inputSchema`); tool calls come back as `ToolCall`s, tool
 *   results go out as `tool-result` parts (`error-text` for failures).
 *   Provider-executed tools are not surfaced as calls.
 * - Content: image and file parts become spec `file` parts (base64 data
 *   or URL), checked against `contentSupport` and the model's
 *   `supportedUrls` first.
 * - Reasoning: reasoning parts are kept as `ThinkingBlock`s (format
 *   `ai-sdk:<provider>`, provider metadata in `data`) and sent back as
 *   reasoning parts on later calls to the same provider, which carries
 *   signatures and encrypted reasoning through tool-calling turns.
 * - Usage and finish reasons map to `LLMUsage` (cached input split out,
 *   reasoning tokens reported) and `LLMFinishReason`; rate-limit headers
 *   on the response become a `rateLimitHint`.
 * - Errors map to promin's typed errors (`mapAiSdkError`), so
 *   `resilientLLM`, `routerLLM` and `rotatingLLM` classify them.
 *
 * @example
 * ```ts
 * import { openai } from "@ai-sdk/openai";
 * import { aiSdkLLM } from "@promin/ai-sdk";
 *
 * const llm = aiSdkLLM(openai("gpt-5-mini"));
 * ```
 */
export function aiSdkLLM(model: LanguageModelV4, options: AiSdkLLMOptions = {}): LLMProvider {
  const provider = options.providerName ?? model.provider;
  const format = `ai-sdk:${model.provider}`;
  const contentSupport = options.contentSupport ?? ANY_MEDIA;
  const clock = options.clock ?? SystemWallClock;

  async function callOptions(params: LLMChatParams): Promise<LanguageModelV4CallOptions> {
    const supportedUrls = await model.supportedUrls;
    const reasoning = options.reasoning ?? effortForBudget(params.thinkingBudgetTokens);
    return {
      prompt: toPrompt({
        messages: params.messages,
        provider,
        format,
        contentSupport,
        supportedUrls,
      }),
      ...(params.maxTokens !== undefined && { maxOutputTokens: params.maxTokens }),
      ...(params.temperature !== undefined && { temperature: params.temperature }),
      ...(params.tools &&
        params.tools.length > 0 && {
          tools: params.tools.map(
            (t): LanguageModelV4FunctionTool => ({
              type: "function",
              name: t.name,
              description: t.description,
              // promin tool parameters are JSON Schema objects (`tool-json-schema.ts`).
              inputSchema: t.parameters as LanguageModelV4FunctionTool["inputSchema"],
            }),
          ),
          toolChoice: toToolChoice(params.toolChoice ?? "auto"),
        }),
      ...(reasoning !== undefined && { reasoning }),
      ...(params.signal && { abortSignal: params.signal }),
      ...(options.headers && { headers: options.headers }),
      ...(options.providerOptions && { providerOptions: options.providerOptions }),
    };
  }

  function hint(headers: SharedV4Headers | undefined): RateLimitHint | undefined {
    return headers
      ? rateLimitHintFromHeaders({ headers, nowMs: clock.currentTimeMs() })
      : undefined;
  }

  function mapError(error: unknown): unknown {
    return mapAiSdkError({ error, provider, nowMs: clock.currentTimeMs() });
  }

  return {
    async chat(params: LLMChatParams): Promise<LLMResponse> {
      const call = await callOptions(params);
      let result: Awaited<ReturnType<LanguageModelV4["doGenerate"]>>;
      try {
        result = await model.doGenerate(call);
      } catch (err) {
        throw mapError(err);
      }
      const content = result.content;
      const toolCalls = toToolCalls({ content, finishReason: result.finishReason });
      const thinkingBlocks = content
        .filter((c) => c.type === "reasoning")
        .map((c) => toThinkingBlock({ text: c.text, metadata: c.providerMetadata, format }));
      const text = content
        .filter((c) => c.type === "text")
        .map((c) => c.text)
        .join("");
      const finishReason = toFinishReason({
        reason: result.finishReason,
        hasToolCalls: toolCalls.length > 0,
        provider,
      });
      const rateLimitHint = hint(result.response?.headers);
      return {
        content: text === "" ? null : text,
        finishReason,
        ...(toolCalls.length > 0 && { toolCalls }),
        ...(thinkingBlocks.length > 0 && { thinkingBlocks }),
        usage: toUsage(result.usage),
        ...(rateLimitHint && { rateLimitHint }),
      };
    },

    async *chatStream(params: LLMChatParams): AsyncIterable<LLMStreamChunk> {
      const call = await callOptions(params);
      let result: Awaited<ReturnType<LanguageModelV4["doStream"]>>;
      try {
        result = await model.doStream(call);
      } catch (err) {
        throw mapError(err);
      }

      const reasoning = new Map<string, { text: string; metadata?: SharedV4ProviderMetadata }>();
      const calls: LanguageModelV4Content[] = [];
      let finish: Extract<LanguageModelV4StreamPart, { type: "finish" }> | undefined;
      const reader = result.stream.getReader();
      let done = false;
      try {
        while (true) {
          let read: Awaited<ReturnType<typeof reader.read>>;
          try {
            read = await reader.read();
          } catch (err) {
            throw mapError(err);
          }
          if (read.done) {
            done = true;
            break;
          }
          const part = read.value;
          switch (part.type) {
            case "text-delta":
              if (part.delta) yield { delta: part.delta };
              break;
            case "reasoning-start":
              reasoning.set(part.id, {
                text: "",
                ...(part.providerMetadata && { metadata: part.providerMetadata }),
              });
              break;
            case "reasoning-delta": {
              const block = reasoning.get(part.id) ?? { text: "" };
              block.text += part.delta;
              block.metadata = mergeMetadata(block.metadata, part.providerMetadata);
              reasoning.set(part.id, block);
              if (part.delta) yield { delta: "", thinkingDelta: part.delta };
              break;
            }
            case "reasoning-end": {
              const block = reasoning.get(part.id) ?? { text: "" };
              block.metadata = mergeMetadata(block.metadata, part.providerMetadata);
              reasoning.set(part.id, block);
              break;
            }
            case "tool-call":
              calls.push(part);
              break;
            case "finish":
              finish = part;
              break;
            case "error":
              throw mapError(part.error);
            default:
              break;
          }
        }
      } finally {
        if (!done) await reader.cancel().catch(() => {});
        reader.releaseLock();
      }

      if (!finish) {
        throw new LLMStreamInterruptedError({
          provider,
          detail: "the stream ended without a finish part",
        });
      }
      const toolCalls = toToolCalls({ content: calls, finishReason: finish.finishReason });
      const thinkingBlocks = [...reasoning.values()].map((b) =>
        toThinkingBlock({ text: b.text, metadata: b.metadata, format }),
      );
      const rateLimitHint = hint(result.response?.headers);
      yield {
        delta: "",
        finishReason: toFinishReason({
          reason: finish.finishReason,
          hasToolCalls: toolCalls.length > 0,
          provider,
        }),
        ...(toolCalls.length > 0 && { toolCalls }),
        ...(thinkingBlocks.length > 0 && { thinkingBlocks }),
        usage: toUsage(finish.usage),
        ...(rateLimitHint && { rateLimitHint }),
      };
    },
  };
}

function effortForBudget(budget: number | undefined): AiSdkReasoningEffort | undefined {
  if (budget === undefined) return undefined;
  if (budget <= 2_048) return "low";
  if (budget <= 8_192) return "medium";
  return "high";
}

function toToolChoice(choice: LLMToolChoice): LanguageModelV4CallOptions["toolChoice"] {
  if (typeof choice === "object") return { type: "tool", toolName: choice.name };
  return { type: choice };
}

// -- Prompt mapping ----------------------------------------------------------

function toPrompt(params: {
  messages: Message[];
  provider: string;
  format: string;
  contentSupport: ContentSupport;
  supportedUrls: Record<string, RegExp[]>;
}): LanguageModelV4Message[] {
  const prompt: LanguageModelV4Message[] = [];
  // Tool results name their tool in the spec; promin's carry only the call id.
  const toolNames = new Map<string, string>();
  const { provider, contentSupport: support } = params;
  for (const msg of mediaAfterToolResults({ messages: params.messages, provider, support })) {
    if (msg.role === "system") {
      prompt.push({ role: "system", content: msg.content });
    } else if (msg.role === "user") {
      prompt.push({ role: "user", content: toUserParts({ ...params, content: msg.content }) });
    } else if (msg.role === "assistant") {
      const content: Extract<LanguageModelV4Message, { role: "assistant" }>["content"] = [];
      for (const block of msg.thinkingBlocks ?? []) {
        if (block.format !== params.format) continue;
        const providerOptions = providerMetadataOf(block);
        content.push({
          type: "reasoning",
          text: block.thinking,
          ...(providerOptions && { providerOptions }),
        });
      }
      if (msg.content?.trim()) content.push({ type: "text", text: msg.content });
      for (const tc of msg.toolCalls ?? []) {
        toolNames.set(tc.id, tc.name);
        content.push({ type: "tool-call", toolCallId: tc.id, toolName: tc.name, input: tc.input });
      }
      if (content.length > 0) prompt.push({ role: "assistant", content });
    } else {
      const part: LanguageModelV4ToolResultPart = {
        type: "tool-result",
        toolCallId: msg.toolCallId,
        toolName: toolNames.get(msg.toolCallId) ?? "",
        output: msg.isError
          ? { type: "error-text", value: msg.content }
          : { type: "text", value: msg.content },
      };
      // Results of one assistant turn go out together in one tool message.
      const last = prompt.at(-1);
      if (last?.role === "tool") last.content.push(part);
      else prompt.push({ role: "tool", content: [part] });
    }
  }
  return prompt;
}

function toUserParts(params: {
  content: MessageContent;
  provider: string;
  contentSupport: ContentSupport;
  supportedUrls: Record<string, RegExp[]>;
}): Array<LanguageModelV4TextPart | LanguageModelV4FilePart> {
  const { content } = params;
  if (typeof content === "string") return [{ type: "text", text: content }];
  return content.map((part): LanguageModelV4TextPart | LanguageModelV4FilePart => {
    if (part.type === "text") return { type: "text", text: part.text };
    assertMediaSupported({ provider: params.provider, support: params.contentSupport, part });
    const source = sendableSource({ provider: params.provider, part });
    const mediaType =
      source.mediaType ?? (part.type === "image" ? "image" : "application/octet-stream");
    const filename = part.type === "file" ? part.filename : undefined;
    if (source.type === "url") {
      assertUrlFetched({ ...params, part, url: source.url, mediaType });
      return {
        type: "file",
        mediaType,
        data: { type: "url", url: new URL(source.url) },
        ...(filename !== undefined && { filename }),
      };
    }
    return {
      type: "file",
      mediaType,
      data: { type: "data", data: source.data },
      ...(filename !== undefined && { filename }),
    };
  });
}

/**
 * Refuse a URL the model will not fetch itself. The AI SDK's own
 * `generateText` would download it; the bridge does not fetch on the
 * model's behalf, so it fails fast instead of sending a part the provider
 * rejects.
 */
function assertUrlFetched(params: {
  provider: string;
  supportedUrls: Record<string, RegExp[]>;
  part: MediaPart;
  url: string;
  mediaType: string;
}): void {
  const url = params.url.toLowerCase();
  const topLevel = params.mediaType.split("/")[0]!;
  for (const [pattern, regexes] of Object.entries(params.supportedUrls)) {
    const key = pattern.toLowerCase();
    const matches =
      key === "*/*" ||
      key === params.mediaType.toLowerCase() ||
      key === `${topLevel}/*` ||
      key === topLevel;
    if (matches && regexes.some((r) => r.test(url))) return;
  }
  throw new UnsupportedContentError({
    provider: params.provider,
    part: params.part,
    reason: "the model does not fetch this URL; pass the bytes inline (base64)",
  });
}

// -- Result mapping ----------------------------------------------------------

function toToolCalls(params: {
  content: LanguageModelV4Content[];
  finishReason: LanguageModelV4FinishReason;
}): ToolCall[] {
  const truncated = params.finishReason.unified === "length";
  const calls: ToolCall[] = [];
  for (const c of params.content) {
    if (c.type !== "tool-call" || c.providerExecuted) continue;
    calls.push({
      id: c.toolCallId,
      name: c.toolName,
      ...parseToolArguments({ json: c.input, truncated }),
    });
  }
  return calls;
}

function toFinishReason(params: {
  reason: LanguageModelV4FinishReason;
  hasToolCalls: boolean;
  provider: string;
}): LLMFinishReason {
  const { unified } = params.reason;
  if (unified === "interrupted") {
    // The provider's stream stopped before it finished: retryable.
    throw new LLMStreamInterruptedError({
      provider: params.provider,
      detail: `the response was interrupted (${params.reason.raw ?? "no reason given"})`,
    });
  }
  if (unified === "length") return "length";
  if (unified === "error") return "error";
  if (params.hasToolCalls) return "tool_calls";
  return "stop";
}

/** Spec usage → `LLMUsage`, whose `inputTokens` excludes cached input. */
function toUsage(usage: LanguageModelV4Usage): LLMUsage {
  const cacheRead = usage.inputTokens.cacheRead ?? 0;
  const cacheWrite = usage.inputTokens.cacheWrite ?? 0;
  const inputTokens =
    usage.inputTokens.noCache ??
    Math.max(0, (usage.inputTokens.total ?? 0) - cacheRead - cacheWrite);
  const reasoning = usage.outputTokens.reasoning ?? 0;
  const outputTokens = usage.outputTokens.total ?? (usage.outputTokens.text ?? 0) + reasoning;
  return {
    inputTokens,
    outputTokens,
    ...(cacheRead > 0 && { cacheReadTokens: cacheRead }),
    ...(cacheWrite > 0 && { cacheWriteTokens: cacheWrite }),
    ...(reasoning > 0 && { reasoningTokens: reasoning }),
  };
}

function toThinkingBlock(params: {
  text: string;
  metadata: SharedV4ProviderMetadata | undefined;
  format: string;
}): ThinkingBlock {
  return {
    thinking: params.text,
    signature: "",
    format: params.format,
    ...(params.metadata && { data: { providerMetadata: params.metadata } }),
  };
}

function mergeMetadata(
  current: SharedV4ProviderMetadata | undefined,
  next: SharedV4ProviderMetadata | undefined,
): SharedV4ProviderMetadata | undefined {
  if (!next) return current;
  if (!current) return next;
  const merged: SharedV4ProviderMetadata = { ...current };
  for (const [key, value] of Object.entries(next)) {
    merged[key] = { ...current[key], ...value };
  }
  return merged;
}

/** A stored block's provider metadata, back in the shape the spec takes as options. */
function providerMetadataOf(block: ThinkingBlock): SharedV4ProviderOptions | undefined {
  const value = block.data?.["providerMetadata"];
  if (!isRecord(value)) return undefined;
  const out: Record<string, JSONObject> = {};
  for (const [key, entry] of Object.entries(value)) {
    if (isJsonObject(entry)) out[key] = entry;
  }
  return Object.keys(out).length > 0 ? out : undefined;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}

function isJsonObject(value: unknown): value is JSONObject {
  return isRecord(value) && Object.values(value).every(isJsonValue);
}

function isJsonValue(value: unknown): boolean {
  if (value === null || ["string", "number", "boolean"].includes(typeof value)) return true;
  if (Array.isArray(value)) return value.every(isJsonValue);
  return isJsonObject(value);
}
