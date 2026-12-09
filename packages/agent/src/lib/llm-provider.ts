import type { Message, ToolCall, ThinkingBlock } from "./message.ts";

export interface LLMToolDefinition {
  name: string;
  description: string;
  parameters: Record<string, unknown>;
}

/**
 * Which tool the model may or must call:
 * - `"auto"` (default) — the model decides.
 * - `"required"` — the model must call some tool.
 * - `"none"` — the model must answer in text. `tools` are still sent, so a
 *   transcript that holds earlier tool calls stays valid.
 * - `{ name }` — the model must call that tool.
 *
 * Anthropic rejects a forced choice (`"required"` / `{ name }`) while
 * extended thinking is on; the agent engine turns thinking off for the
 * rounds it forces. Ollama has no tool_choice: the adapter sends only the
 * named tool for `{ name }` and no tools for `"none"`.
 */
export type LLMToolChoice = "auto" | "required" | "none" | { readonly name: string };

export interface LLMChatParams {
  messages: Message[];
  tools?: LLMToolDefinition[];
  /** Tool-use constraint for this call. Ignored when `tools` is empty. Default `"auto"`. */
  toolChoice?: LLMToolChoice;
  temperature?: number;
  maxTokens?: number;
  signal?: AbortSignal;
  /**
   * When set, enables extended thinking. The value is the token budget for the
   * thinking phase. Requires a model that supports extended thinking (Claude 3.7+).
   * Forces temperature=1 in the Anthropic adapter.
   */
  thinkingBudgetTokens?: number;
}

/**
 * Tokens one call used. `inputTokens` excludes cached input: the prompt's
 * total is `inputTokens + cacheReadTokens + cacheWriteTokens`. Adapters
 * for providers that report a cache-inclusive input count (OpenAI)
 * subtract the cached part.
 */
export interface LLMUsage {
  inputTokens: number;
  /** Output tokens, reasoning included. */
  outputTokens: number;
  cacheReadTokens?: number;
  cacheWriteTokens?: number;
  /** Reasoning tokens, when the provider reports them. Already counted in `outputTokens`. */
  reasoningTokens?: number;
}

/**
 * Provider-supplied rate-limit budget remaining after this call. Populated
 * by adapters that read headers from the API (e.g. Anthropic's
 * `x-ratelimit-remaining-tokens` / `-reset-tokens`). Optional everywhere —
 * adapters that don't expose it omit the field and consumers fall back to
 * round-robin / blind retry. Surfaces on `LLMResponse` and on the final
 * `LLMStreamChunk` (the one carrying `finishReason`).
 *
 * Used by `rotatingLLM` to pick the slot with the most headroom and to
 * mark a slot exhausted before the next 429 fires.
 */
export interface RateLimitHint {
  /** Remaining input tokens in the current rate-limit window. */
  remainingTokens?: number;
  /** Remaining requests in the current rate-limit window. */
  remainingRequests?: number;
  /** Unix-ms timestamp when the current window resets. */
  resetsAt?: number;
}

export type LLMFinishReason = "stop" | "tool_calls" | "length" | "error";

export interface LLMResponse {
  content: string | null;
  toolCalls?: ToolCall[];
  finishReason: LLMFinishReason;
  usage?: LLMUsage;
  /** Thinking blocks produced by extended thinking, if enabled. */
  thinkingBlocks?: ThinkingBlock[];
  /** Optional provider-reported rate-limit budget after this call. */
  rateLimitHint?: RateLimitHint;
}

export interface LLMStreamChunk {
  /** Partial text delta. Empty on the final chunk or when the step is a pure tool call. */
  delta: string;
  /** Partial thinking delta. Only present on chunks that carry extended-thinking text. */
  thinkingDelta?: string;
  /** Assembled tool calls. Only present on the final chunk. */
  toolCalls?: ToolCall[];
  /** Complete thinking blocks. Only present on the final chunk when extended thinking was used. */
  thinkingBlocks?: ThinkingBlock[];
  /** Set on the final chunk. */
  finishReason?: LLMFinishReason;
  usage?: LLMUsage;
  /**
   * Provider-reported rate-limit budget. Set on the final chunk when the
   * adapter has access to response headers (Anthropic, OpenAI, etc.).
   */
  rateLimitHint?: RateLimitHint;
}

export interface LLMProvider {
  chat(params: LLMChatParams): Promise<LLMResponse>;
  /**
   * Optional streaming variant. When present, a streamed turn uses it to push
   * token deltas to the caller in real time. Falls back to chat() when absent.
   * Yields text deltas followed by a final chunk carrying finishReason + toolCalls.
   */
  chatStream?(params: LLMChatParams): AsyncIterable<LLMStreamChunk>;
}
