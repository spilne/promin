// ---------------------------------------------------------------------------
// aiSdkLLM against the AI SDK's MockLanguageModelV4 — no network: prompt
// mapping (messages, tools, tool results, content parts, reasoning
// replay), result mapping (text, tool calls, reasoning, usage, finish
// reasons, rate-limit hints), streaming, aborts and error classification.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { APICallError } from "@ai-sdk/provider";
import type {
  LanguageModelV4GenerateResult,
  LanguageModelV4StreamPart,
  LanguageModelV4Usage,
} from "@ai-sdk/provider";
import { convertArrayToReadableStream, MockLanguageModelV4 } from "ai/test";
import {
  classifyLLMError,
  LLMConnectionError,
  LLMHttpError,
  LLMStreamInterruptedError,
  resilientLLM,
  rotatingLLM,
  UnsupportedContentError,
  type LLMErrorClass,
  type LLMStreamChunk,
  type Message,
} from "@promin/agent";
import { FakeWallClock } from "@promin/workflow";
import { aiSdkLLM } from "../ai-sdk-llm.ts";

const USER: Message = { role: "user", content: "Weather in Paris?" };

const USAGE: LanguageModelV4Usage = {
  inputTokens: { total: 120, noCache: 20, cacheRead: 100, cacheWrite: undefined },
  outputTokens: { total: 30, text: 18, reasoning: 12 },
};

function generated(
  overrides: Partial<LanguageModelV4GenerateResult> = {},
): LanguageModelV4GenerateResult {
  return {
    content: [{ type: "text", text: "Sunny." }],
    finishReason: { unified: "stop", raw: "stop" },
    usage: USAGE,
    warnings: [],
    ...overrides,
  };
}

function apiError(params: {
  statusCode?: number;
  headers?: Record<string, string>;
  body?: string;
  isRetryable?: boolean;
}): APICallError {
  return new APICallError({
    message: "provider call failed",
    url: "https://api.example.com/v1/chat",
    requestBodyValues: {},
    ...(params.statusCode !== undefined && { statusCode: params.statusCode }),
    ...(params.headers && { responseHeaders: params.headers }),
    ...(params.body !== undefined && { responseBody: params.body }),
    ...(params.isRetryable !== undefined && { isRetryable: params.isRetryable }),
  });
}

async function collect<T>(iter: AsyncIterable<T>): Promise<T[]> {
  const out: T[] = [];
  for await (const x of iter) out.push(x);
  return out;
}

describe("aiSdkLLM — prompt", () => {
  it("maps messages, tools, tool choice and call settings", async () => {
    const model = new MockLanguageModelV4({ doGenerate: generated() });
    const controller = new AbortController();
    await aiSdkLLM(model, { providerOptions: { openai: { user: "u-1" } } }).chat({
      messages: [
        { role: "system", content: "Be brief." },
        USER,
        {
          role: "assistant",
          content: "Checking.",
          toolCalls: [
            { id: "call_1", name: "get_weather", input: { city: "Paris" } },
            { id: "call_2", name: "get_time", input: {} },
          ],
        },
        { role: "tool", toolCallId: "call_1", content: "sunny" },
        { role: "tool", toolCallId: "call_2", content: "timeout", isError: true },
      ],
      tools: [
        {
          name: "get_weather",
          description: "Weather for a city",
          parameters: { type: "object", properties: { city: { type: "string" } } },
        },
      ],
      toolChoice: { name: "get_weather" },
      maxTokens: 256,
      temperature: 0.3,
      signal: controller.signal,
    });

    const call = model.doGenerateCalls[0]!;
    expect(call.prompt).toEqual([
      { role: "system", content: "Be brief." },
      { role: "user", content: [{ type: "text", text: "Weather in Paris?" }] },
      {
        role: "assistant",
        content: [
          { type: "text", text: "Checking." },
          {
            type: "tool-call",
            toolCallId: "call_1",
            toolName: "get_weather",
            input: { city: "Paris" },
          },
          { type: "tool-call", toolCallId: "call_2", toolName: "get_time", input: {} },
        ],
      },
      {
        role: "tool",
        content: [
          {
            type: "tool-result",
            toolCallId: "call_1",
            toolName: "get_weather",
            output: { type: "text", value: "sunny" },
          },
          {
            type: "tool-result",
            toolCallId: "call_2",
            toolName: "get_time",
            output: { type: "error-text", value: "timeout" },
          },
        ],
      },
    ]);
    expect(call.tools).toEqual([
      {
        type: "function",
        name: "get_weather",
        description: "Weather for a city",
        inputSchema: { type: "object", properties: { city: { type: "string" } } },
      },
    ]);
    expect(call.toolChoice).toEqual({ type: "tool", toolName: "get_weather" });
    expect(call.maxOutputTokens).toBe(256);
    expect(call.temperature).toBe(0.3);
    expect(call.abortSignal).toBe(controller.signal);
    expect(call.providerOptions).toEqual({ openai: { user: "u-1" } });
  });

  it("maps image and file parts to spec file parts", async () => {
    const model = new MockLanguageModelV4({
      doGenerate: generated(),
      supportedUrls: { "image/*": [/^https:\/\/cdn\.example\.com\//] },
    });
    await aiSdkLLM(model).chat({
      messages: [
        {
          role: "user",
          content: [
            { type: "text", text: "Describe" },
            { type: "image", source: { type: "base64", mediaType: "image/png", data: "iVBORw==" } },
            { type: "image", source: { type: "url", url: "https://cdn.example.com/a.jpg" } },
            {
              type: "file",
              filename: "report.pdf",
              source: { type: "base64", mediaType: "application/pdf", data: "JVBERi0=" },
            },
          ],
        },
      ],
    });
    expect(model.doGenerateCalls[0]!.prompt[0]).toEqual({
      role: "user",
      content: [
        { type: "text", text: "Describe" },
        { type: "file", mediaType: "image/png", data: { type: "data", data: "iVBORw==" } },
        {
          type: "file",
          mediaType: "image",
          data: { type: "url", url: new URL("https://cdn.example.com/a.jpg") },
        },
        {
          type: "file",
          mediaType: "application/pdf",
          filename: "report.pdf",
          data: { type: "data", data: "JVBERi0=" },
        },
      ],
    });
  });

  it("refuses a URL the model does not fetch, and parts outside contentSupport", async () => {
    const model = new MockLanguageModelV4({ doGenerate: generated(), supportedUrls: {} });
    const byUrl = aiSdkLLM(model).chat({
      messages: [
        {
          role: "user",
          content: [{ type: "image", source: { type: "url", url: "https://example.com/a.png" } }],
        },
      ],
    });
    await expect(byUrl).rejects.toBeInstanceOf(UnsupportedContentError);

    const textOnly = aiSdkLLM(model, { contentSupport: {} }).chat({
      messages: [
        {
          role: "user",
          content: [
            { type: "image", source: { type: "base64", mediaType: "image/png", data: "iVBORw==" } },
          ],
        },
      ],
    });
    const err = await textOnly.catch((e: unknown) => e);
    expect(err).toBeInstanceOf(UnsupportedContentError);
    expect(classifyLLMError(err)).toBe("permanent");
    expect(model.doGenerateCalls).toHaveLength(0);
  });

  it("replays reasoning of the same provider with its metadata, and drops others'", async () => {
    const model = new MockLanguageModelV4({ provider: "anthropic", doGenerate: generated() });
    await aiSdkLLM(model).chat({
      messages: [
        USER,
        {
          role: "assistant",
          content: null,
          toolCalls: [{ id: "call_1", name: "get_weather", input: {} }],
          thinkingBlocks: [
            {
              thinking: "Use the tool.",
              signature: "",
              format: "ai-sdk:anthropic",
              data: { providerMetadata: { anthropic: { signature: "sig-1" } } },
            },
            { thinking: "native block", signature: "sig" },
            { thinking: "other", signature: "", format: "ai-sdk:openai" },
          ],
        },
        { role: "tool", toolCallId: "call_1", content: "sunny" },
      ],
    });
    const assistant = model.doGenerateCalls[0]!.prompt[1]!;
    expect(assistant).toEqual({
      role: "assistant",
      content: [
        {
          type: "reasoning",
          text: "Use the tool.",
          providerOptions: { anthropic: { signature: "sig-1" } },
        },
        { type: "tool-call", toolCallId: "call_1", toolName: "get_weather", input: {} },
      ],
    });
  });

  it("derives a reasoning effort from the thinking budget", async () => {
    const model = new MockLanguageModelV4({ doGenerate: generated() });
    await aiSdkLLM(model).chat({ messages: [USER], thinkingBudgetTokens: 16_000 });
    expect(model.doGenerateCalls[0]!.reasoning).toBe("high");
  });
});

describe("aiSdkLLM — result", () => {
  it("maps text, usage (cached input split out) and rate-limit headers", async () => {
    const clock = FakeWallClock.create(1_000_000);
    const model = new MockLanguageModelV4({
      doGenerate: generated({
        response: {
          headers: { "x-ratelimit-remaining-tokens": "900", "x-ratelimit-reset-tokens": "30s" },
        },
      }),
    });
    const res = await aiSdkLLM(model, { clock }).chat({ messages: [USER] });
    expect(res).toEqual({
      content: "Sunny.",
      finishReason: "stop",
      usage: { inputTokens: 20, outputTokens: 30, cacheReadTokens: 100, reasoningTokens: 12 },
      rateLimitHint: { remainingTokens: 900, resetsAt: 1_030_000 },
    });
  });

  it("maps tool calls, skipping provider-executed ones, and keeps reasoning", async () => {
    const model = new MockLanguageModelV4({
      provider: "openai",
      doGenerate: generated({
        content: [
          {
            type: "reasoning",
            text: "Need weather.",
            providerMetadata: { openai: { itemId: "rs_1", reasoningEncryptedContent: "enc" } },
          },
          {
            type: "tool-call",
            toolCallId: "call_1",
            toolName: "get_weather",
            input: '{"city":"Paris"}',
          },
          {
            type: "tool-call",
            toolCallId: "ws_1",
            toolName: "web_search",
            input: "{}",
            providerExecuted: true,
          },
        ],
        finishReason: { unified: "tool-calls", raw: "tool_calls" },
      }),
    });
    const res = await aiSdkLLM(model).chat({ messages: [USER] });
    expect(res.finishReason).toBe("tool_calls");
    expect(res.content).toBeNull();
    expect(res.toolCalls).toEqual([
      { id: "call_1", name: "get_weather", input: { city: "Paris" } },
    ]);
    expect(res.thinkingBlocks).toEqual([
      {
        thinking: "Need weather.",
        signature: "",
        format: "ai-sdk:openai",
        data: {
          providerMetadata: { openai: { itemId: "rs_1", reasoningEncryptedContent: "enc" } },
        },
      },
    ]);
  });

  it("reports truncated tool arguments and length finishes", async () => {
    const model = new MockLanguageModelV4({
      doGenerate: generated({
        content: [{ type: "tool-call", toolCallId: "c", toolName: "t", input: '{"a":' }],
        finishReason: { unified: "length", raw: "max_tokens" },
      }),
    });
    const res = await aiSdkLLM(model).chat({ messages: [USER] });
    expect(res.finishReason).toBe("length");
    expect(res.toolCalls?.[0]?.inputError).toContain("output token limit");

    const plain = new MockLanguageModelV4({
      doGenerate: generated({ finishReason: { unified: "length", raw: "max_tokens" } }),
    });
    expect((await aiSdkLLM(plain).chat({ messages: [USER] })).finishReason).toBe("length");
  });

  it("derives input tokens from the total when the provider gives no uncached count", async () => {
    const model = new MockLanguageModelV4({
      doGenerate: generated({
        usage: {
          inputTokens: { total: 50, noCache: undefined, cacheRead: 10, cacheWrite: 5 },
          outputTokens: { total: undefined, text: 7, reasoning: undefined },
        },
      }),
    });
    const res = await aiSdkLLM(model).chat({ messages: [USER] });
    expect(res.usage).toEqual({
      inputTokens: 35,
      outputTokens: 7,
      cacheReadTokens: 10,
      cacheWriteTokens: 5,
    });
  });
});

describe("aiSdkLLM — streaming", () => {
  function streamOf(parts: LanguageModelV4StreamPart[]) {
    return { stream: convertArrayToReadableStream(parts) };
  }

  it("streams text and reasoning deltas, then a final chunk with calls and usage", async () => {
    const model = new MockLanguageModelV4({
      provider: "anthropic",
      doStream: streamOf([
        { type: "stream-start", warnings: [] },
        { type: "reasoning-start", id: "r1" },
        { type: "reasoning-delta", id: "r1", delta: "Think" },
        { type: "reasoning-delta", id: "r1", delta: "ing." },
        {
          type: "reasoning-end",
          id: "r1",
          providerMetadata: { anthropic: { signature: "sig-1" } },
        },
        { type: "text-start", id: "t1" },
        { type: "text-delta", id: "t1", delta: "Let me " },
        { type: "text-delta", id: "t1", delta: "check." },
        { type: "text-end", id: "t1" },
        { type: "tool-input-start", id: "call_1", toolName: "get_weather" },
        { type: "tool-input-delta", id: "call_1", delta: '{"city":"Paris"}' },
        { type: "tool-input-end", id: "call_1" },
        {
          type: "tool-call",
          toolCallId: "call_1",
          toolName: "get_weather",
          input: '{"city":"Paris"}',
        },
        { type: "finish", usage: USAGE, finishReason: { unified: "tool-calls", raw: "tool_use" } },
      ]),
    });
    const chunks: LLMStreamChunk[] = await collect(
      aiSdkLLM(model).chatStream!({ messages: [USER] }),
    );
    expect(chunks.filter((c) => c.thinkingDelta).map((c) => c.thinkingDelta)).toEqual([
      "Think",
      "ing.",
    ]);
    expect(chunks.map((c) => c.delta).join("")).toBe("Let me check.");
    expect(chunks.at(-1)).toEqual({
      delta: "",
      finishReason: "tool_calls",
      toolCalls: [{ id: "call_1", name: "get_weather", input: { city: "Paris" } }],
      thinkingBlocks: [
        {
          thinking: "Thinking.",
          signature: "",
          format: "ai-sdk:anthropic",
          data: { providerMetadata: { anthropic: { signature: "sig-1" } } },
        },
      ],
      usage: { inputTokens: 20, outputTokens: 30, cacheReadTokens: 100, reasoningTokens: 12 },
    });
  });

  it("throws an interrupted error when the stream ends without a finish part", async () => {
    const model = new MockLanguageModelV4({
      doStream: streamOf([{ type: "text-delta", id: "t1", delta: "partial" }]),
    });
    const err = await collect(aiSdkLLM(model).chatStream!({ messages: [USER] })).catch(
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(LLMStreamInterruptedError);
    expect(classifyLLMError(err)).toBe("transient");
  });

  it("maps a streamed error payload to a classified error", async () => {
    const model = new MockLanguageModelV4({
      doStream: streamOf([
        { type: "error", error: { type: "overloaded_error", message: "Overloaded" } },
      ]),
    });
    const err = await collect(aiSdkLLM(model).chatStream!({ messages: [USER] })).catch(
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(LLMHttpError);
    expect((err as LLMHttpError).status).toBe(529);
    expect(classifyLLMError(err)).toBe("transient");
  });

  it("stops reading and cancels the provider stream when the caller stops early", async () => {
    let cancelled = false;
    const model = new MockLanguageModelV4({
      doStream: async () => ({
        stream: new ReadableStream<LanguageModelV4StreamPart>({
          start(controller) {
            controller.enqueue({ type: "text-delta", id: "t1", delta: "one" });
          },
          cancel() {
            cancelled = true;
          },
        }),
      }),
    });
    for await (const chunk of aiSdkLLM(model).chatStream!({ messages: [USER] })) {
      expect(chunk.delta).toBe("one");
      break;
    }
    expect(cancelled).toBe(true);
  });
});

describe("aiSdkLLM — errors and failover", () => {
  it("maps HTTP errors by status, with Retry-After", async () => {
    const cases: Array<[number, LLMErrorClass]> = [
      [429, "rate_limit"],
      [529, "transient"],
      [503, "transient"],
      [401, "permanent"],
      [400, "permanent"],
    ];
    for (const [statusCode, expected] of cases) {
      const model = new MockLanguageModelV4({
        doGenerate: async () => {
          throw apiError({ statusCode, headers: { "retry-after": "2" }, body: "{}" });
        },
      });
      const err = await aiSdkLLM(model)
        .chat({ messages: [USER] })
        .catch((e: unknown) => e);
      expect(err).toBeInstanceOf(LLMHttpError);
      expect((err as LLMHttpError).retryAfterMs).toBe(2_000);
      expect(classifyLLMError(err)).toBe(expected);
    }
  });

  it("reports a context-length rejection as context overflow", async () => {
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        throw apiError({
          statusCode: 400,
          body: '{"error":{"code":"context_length_exceeded","message":"maximum context length"}}',
        });
      },
    });
    const err = await aiSdkLLM(model)
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    expect(classifyLLMError(err)).toBe("context_overflow");
  });

  it("maps a retryable call with no response to a connection error", async () => {
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        throw apiError({ isRetryable: true });
      },
    });
    const err = await aiSdkLLM(model)
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(LLMConnectionError);
    expect(classifyLLMError(err)).toBe("transient");
  });

  it("passes an abort through unchanged", async () => {
    const abort = new DOMException("aborted", "AbortError");
    const model = new MockLanguageModelV4({
      doGenerate: async () => {
        throw abort;
      },
    });
    const err = await aiSdkLLM(model)
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    expect(err).toBe(abort);
    expect(classifyLLMError(err)).toBe("permanent");
  });

  it("lets resilientLLM fail over and rotatingLLM rotate keys on bridged errors", async () => {
    const limited = new MockLanguageModelV4({
      doGenerate: async () => {
        throw apiError({ statusCode: 429, headers: { "retry-after": "10" } });
      },
    });
    const healthy = new MockLanguageModelV4({ doGenerate: generated() });

    const rotated = rotatingLLM([aiSdkLLM(limited), aiSdkLLM(healthy)], {
      strategy: "round-robin",
    });
    expect((await rotated.chat({ messages: [USER] })).content).toBe("Sunny.");

    const resilient = resilientLLM(aiSdkLLM(limited), {
      fallback: aiSdkLLM(healthy),
      rateLimitRetries: 0,
    });
    expect((await resilient.chat({ messages: [USER] })).content).toBe("Sunny.");
  });
});
