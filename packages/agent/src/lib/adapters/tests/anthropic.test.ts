// ---------------------------------------------------------------------------
// Anthropic adapter — message conversion, response parsing, SSE error
// paths, request timeouts and typed errors, all against recorded responses.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import { anthropic } from "../anthropic.ts";
import { classifyLLMError } from "../llm-error-classification.ts";
import { LLMHttpError, LLMStreamInterruptedError, LLMTimeoutError } from "../llm-http.ts";
import type { Message } from "../../message.ts";
import {
  collect,
  fakeFetch,
  hangingResponse,
  jsonResponse,
  sseResponse,
  waitFor,
} from "./fake-fetch.ts";

const OK_BODY = {
  content: [{ type: "text", text: "ok" }],
  stop_reason: "end_turn",
  usage: { input_tokens: 1, output_tokens: 1 },
};

const USER: Message = { role: "user", content: "hi" };

function streamOf(...blocks: unknown[]): unknown[] {
  return [
    { type: "message_start", message: { usage: { input_tokens: 3 } } },
    ...blocks,
    { type: "message_delta", delta: { stop_reason: "end_turn" }, usage: { output_tokens: 2 } },
    { type: "message_stop" },
  ];
}

describe("anthropic — message conversion", () => {
  it("leaves out assistant turns with no text and no tool calls", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OK_BODY));
    const llm = anthropic("m", { apiKey: "k", fetch });
    await llm.chat({
      messages: [
        USER,
        { role: "assistant", content: null },
        { role: "user", content: "again" },
        { role: "assistant", content: "   " },
        { role: "user", content: "and again" },
      ],
    });
    const sent = requests[0]!.body["messages"] as Array<{ role: string }>;
    expect(sent.map((m) => m.role)).toEqual(["user", "user", "user"]);
  });

  it("sends a tool-call-only assistant turn without an empty text block", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OK_BODY));
    const llm = anthropic("m", { apiKey: "k", fetch });
    await llm.chat({
      messages: [
        USER,
        { role: "assistant", content: "", toolCalls: [{ id: "t1", name: "x", input: {} }] },
        { role: "tool", toolCallId: "t1", content: "done" },
      ],
    });
    const sent = requests[0]!.body["messages"] as Array<{ role: string; content: unknown }>;
    expect(sent[1]).toEqual({
      role: "assistant",
      content: [{ type: "tool_use", id: "t1", name: "x", input: {} }],
    });
  });

  it("never lets a call ask for more than the configured max_tokens", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OK_BODY));
    const llm = anthropic("m", { apiKey: "k", maxTokens: 32_000, fetch });
    await llm.chat({ messages: [USER], maxTokens: 150_000 });
    await llm.chat({ messages: [USER], maxTokens: 1_000 });
    await llm.chat({ messages: [USER] });
    expect(requests.map((r) => r.body["max_tokens"])).toEqual([32_000, 1_000, 32_000]);
  });

  it("keeps the max_tokens cap and fits or disables extended thinking", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OK_BODY));
    const llm = anthropic("m", { apiKey: "k", fetch });
    await llm.chat({ messages: [USER], thinkingBudgetTokens: 10_000 });
    await llm.chat({ messages: [USER], thinkingBudgetTokens: 10_000, maxTokens: 20_000 });
    await llm.chat({ messages: [USER] });
    expect(requests[0]!.body["max_tokens"]).toBe(14_096);
    expect(requests[0]!.body["thinking"]).toEqual({ type: "enabled", budget_tokens: 10_000 });
    expect(requests[1]!.body["max_tokens"]).toBe(20_000);
    expect(requests[1]!.body["thinking"]).toEqual({ type: "enabled", budget_tokens: 10_000 });
    expect(requests[2]!.body["max_tokens"]).toBe(4096);
    await llm.chat({ messages: [USER], thinkingBudgetTokens: 10_000, maxTokens: 1024 });
    await llm.chat({ messages: [USER], thinkingBudgetTokens: 512, maxTokens: 4096 });
    expect(requests[3]!.body["max_tokens"]).toBe(1024);
    expect(requests[3]!.body["thinking"]).toBeUndefined();
    expect(requests[4]!.body["thinking"]).toBeUndefined();
    await llm.chat({ messages: [USER], thinkingBudgetTokens: 10_000, maxTokens: 2048 });
    expect(requests[5]!.body).toMatchObject({
      max_tokens: 2048,
      thinking: { type: "enabled", budget_tokens: 2047 },
    });
  });
});

describe("anthropic — replaying a conversation", () => {
  const CALL: Message = {
    role: "assistant",
    content: null,
    toolCalls: [{ id: "t1", name: "x", input: {} }],
    thinkingBlocks: [{ thinking: "", signature: "sig" }],
  };
  const RESULT: Message = { role: "tool", toolCallId: "t1", content: "done" };
  const TOOLS = [{ name: "x", description: "x", parameters: { type: "object" } }];
  const REJECTED = JSON.stringify({
    type: "error",
    error: {
      type: "invalid_request_error",
      message:
        "messages.1.content.0: Invalid `signature` in `thinking` block. The block is bound to a different conversation. Remove the block.",
    },
  });

  it("keeps the system prompt fixed and sends later system messages in place", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OK_BODY));
    const llm = anthropic("m", { apiKey: "k", fetch });
    const start: Message[] = [
      { role: "system", content: "persona" },
      { role: "system", content: "rules" },
      USER,
      CALL,
      RESULT,
    ];
    await llm.chat({ messages: start });
    await llm.chat({ messages: [...start, { role: "system", content: "wrap up" }] });
    const [before, after] = requests.map((r) => r.body);
    expect(after!["system"]).toEqual(before!["system"]);
    expect((after!["system"] as Array<{ text: string }>).map((b) => b.text)).toEqual([
      "persona",
      "rules",
    ]);
    const sent = after!["messages"] as unknown[];
    expect(sent.slice(0, -1)).toEqual(before!["messages"] as unknown[]);
    expect(sent.at(-1)).toEqual({ role: "user", content: "wrap up" });
  });

  it("returns thinking blocks whose text is empty and sends them back", async () => {
    const { fetch, requests } = fakeFetch(() =>
      jsonResponse({
        ...OK_BODY,
        content: [
          { type: "thinking", thinking: "", signature: "sig" },
          { type: "text", text: "ok" },
        ],
      }),
    );
    const llm = anthropic("m", { apiKey: "k", fetch });
    const reply = await llm.chat({ messages: [USER] });
    expect(reply.thinkingBlocks).toEqual([{ thinking: "", signature: "sig" }]);
    await llm.chat({ messages: [USER, CALL, RESULT] });
    const sent = requests[1]!.body["messages"] as Array<{ content: unknown[] }>;
    expect(sent[1]!.content[0]).toEqual({ type: "thinking", thinking: "", signature: "sig" });
  });

  it("caches the conversation of a tool loop, and leaves one-off calls alone", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OK_BODY));
    const llm = anthropic("m", { apiKey: "k", fetch });
    await llm.chat({ messages: [USER], tools: TOOLS });
    await llm.chat({ messages: [USER, CALL, RESULT], tools: TOOLS });
    await llm.chat({ messages: [USER] });
    const last = (i: number) => (requests[i]!.body["messages"] as unknown[]).at(-1);
    const cache_control = { type: "ephemeral" };
    expect(last(0)).toEqual({
      role: "user",
      content: [{ type: "text", text: "hi", cache_control }],
    });
    expect(last(1)).toEqual({
      role: "user",
      content: [{ type: "tool_result", tool_use_id: "t1", content: "done", cache_control }],
    });
    expect(last(2)).toEqual({ role: "user", content: "hi" });
  });

  it("drops earlier thinking and tries once more when the API rejects it", async () => {
    for (const mode of ["chat", "chatStream"] as const) {
      const { fetch, requests } = fakeFetch(() => {
        if (requests.length === 1) return new Response(REJECTED, { status: 400 });
        return mode === "chat" ? jsonResponse(OK_BODY) : sseResponse(streamOf());
      });
      const llm = anthropic("m", { apiKey: "k", fetch });
      const params = { messages: [USER, CALL, RESULT] };
      if (mode === "chat") await llm.chat(params);
      else await collect(llm.chatStream!(params));
      expect(requests).toHaveLength(2);
      expect(JSON.stringify(requests[0]!.body)).toContain('"signature"');
      expect(JSON.stringify(requests[1]!.body)).not.toContain('"signature"');
    }
  });

  it("does not retry other 400s, or a rejection it has nothing left to drop for", async () => {
    const other = fakeFetch(() => new Response('{"error":{"message":"bad"}}', { status: 400 }));
    const first = anthropic("m", { apiKey: "k", fetch: other.fetch });
    await expect(first.chat({ messages: [USER, CALL, RESULT] })).rejects.toBeInstanceOf(
      LLMHttpError,
    );
    expect(other.requests).toHaveLength(1);
    const same = fakeFetch(() => new Response(REJECTED, { status: 400 }));
    const second = anthropic("m", { apiKey: "k", fetch: same.fetch });
    await expect(second.chat({ messages: [USER] })).rejects.toBeInstanceOf(LLMHttpError);
    expect(same.requests).toHaveLength(1);
  });
});

describe("anthropic — chat() response parsing", () => {
  it("concatenates every text block", async () => {
    const { fetch } = fakeFetch(() =>
      jsonResponse({
        ...OK_BODY,
        content: [
          { type: "text", text: "Hello, " },
          { type: "text", text: "world" },
        ],
      }),
    );
    const res = await anthropic("m", { apiKey: "k", fetch }).chat({ messages: [USER] });
    expect(res.content).toBe("Hello, world");
  });

  it("preserves a max_tokens finish reason when the response includes tool calls", async () => {
    const { fetch } = fakeFetch(() =>
      jsonResponse({
        ...OK_BODY,
        stop_reason: "max_tokens",
        content: [{ type: "tool_use", id: "t1", name: "x", input: {} }],
      }),
    );
    const res = await anthropic("m", { apiKey: "k", fetch }).chat({ messages: [USER] });
    expect(res.toolCalls).toHaveLength(1);
    expect(res.finishReason).toBe("length");
  });

  it("throws LLMHttpError with status and Retry-After on a 429", async () => {
    const { fetch } = fakeFetch(() =>
      jsonResponse(
        { type: "error", error: { type: "rate_limit_error", message: "slow down" } },
        { status: 429, headers: { "retry-after": "7" } },
      ),
    );
    const err = await anthropic("m", { apiKey: "k", fetch })
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(LLMHttpError);
    expect((err as LLMHttpError).status).toBe(429);
    expect((err as LLMHttpError).retryAfterMs).toBe(7_000);
    expect((err as LLMHttpError).provider).toBe("anthropic");
    expect((err as LLMHttpError).body).toContain("rate_limit_error");
    expect(classifyLLMError(err)).toBe("rate_limit");
  });

  it("classifies a 500 api_error as transient and a 401 as permanent", async () => {
    const status500 = fakeFetch(() =>
      jsonResponse({ type: "error", error: { type: "api_error", message: "x" } }, { status: 500 }),
    );
    const err500 = await anthropic("m", { apiKey: "k", fetch: status500.fetch })
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    expect(classifyLLMError(err500)).toBe("transient");

    const status401 = fakeFetch(() =>
      jsonResponse(
        { type: "error", error: { type: "authentication_error", message: "bad key" } },
        { status: 401 },
      ),
    );
    const err401 = await anthropic("m", { apiKey: "k", fetch: status401.fetch })
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    expect(classifyLLMError(err401)).toBe("permanent");
  });
});

describe("anthropic — chatStream()", () => {
  it("turns an SSE error event into a thrown LLMHttpError", async () => {
    const { fetch } = fakeFetch(() =>
      sseResponse([
        { type: "message_start", message: { usage: { input_tokens: 3 } } },
        { type: "content_block_start", index: 0, content_block: { type: "text" } },
        { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "par" } },
        { type: "error", error: { type: "overloaded_error", message: "Overloaded" } },
      ]),
    );
    const err = await collect(
      anthropic("m", { apiKey: "k", fetch }).chatStream!({ messages: [USER] }),
    ).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(LLMHttpError);
    expect((err as LLMHttpError).status).toBe(529);
    expect(classifyLLMError(err)).toBe("transient");
  });

  it("throws when the stream ends before message_stop", async () => {
    const { fetch } = fakeFetch(() =>
      sseResponse([
        { type: "message_start", message: { usage: { input_tokens: 3 } } },
        { type: "content_block_start", index: 0, content_block: { type: "text" } },
        { type: "content_block_delta", index: 0, delta: { type: "text_delta", text: "cut" } },
      ]),
    );
    const err = await collect(
      anthropic("m", { apiKey: "k", fetch }).chatStream!({ messages: [USER] }),
    ).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(LLMStreamInterruptedError);
    expect(classifyLLMError(err)).toBe("transient");
  });

  it("marks truncated tool JSON with inputError instead of a silent {}", async () => {
    const { fetch } = fakeFetch(() =>
      sseResponse([
        { type: "message_start", message: { usage: { input_tokens: 3 } } },
        {
          type: "content_block_start",
          index: 0,
          content_block: { type: "tool_use", id: "t1", name: "search" },
        },
        {
          type: "content_block_delta",
          index: 0,
          delta: { type: "input_json_delta", partial_json: '{"query": "unfini' },
        },
        {
          type: "message_delta",
          delta: { stop_reason: "max_tokens" },
          usage: { output_tokens: 9 },
        },
        { type: "message_stop" },
      ]),
    );
    const chunks = await collect(
      anthropic("m", { apiKey: "k", fetch }).chatStream!({ messages: [USER] }),
    );
    const final = chunks.at(-1)!;
    expect(final.finishReason).toBe("length");
    expect(final.toolCalls).toHaveLength(1);
    expect(final.toolCalls![0]!.input).toEqual({});
    expect(final.toolCalls![0]!.inputError).toContain("output token limit");
  });

  it("parses complete tool JSON and an argument-less tool call", async () => {
    const { fetch } = fakeFetch(() =>
      sseResponse(
        streamOf(
          {
            type: "content_block_start",
            index: 0,
            content_block: { type: "tool_use", id: "a", name: "x" },
          },
          {
            type: "content_block_delta",
            index: 0,
            delta: { type: "input_json_delta", partial_json: '{"q":1}' },
          },
          {
            type: "content_block_start",
            index: 1,
            content_block: { type: "tool_use", id: "b", name: "y" },
          },
        ),
      ),
    );
    const chunks = await collect(
      anthropic("m", { apiKey: "k", fetch }).chatStream!({ messages: [USER] }),
    );
    expect(chunks.at(-1)!.toolCalls).toEqual([
      { id: "a", name: "x", input: { q: 1 } },
      { id: "b", name: "y", input: {} },
    ]);
  });

  it("preserves a max_tokens finish reason on a streamed tool call", async () => {
    const { fetch } = fakeFetch(() =>
      sseResponse([
        { type: "message_start", message: { usage: { input_tokens: 3 } } },
        {
          type: "content_block_start",
          index: 0,
          content_block: { type: "tool_use", id: "t1", name: "x" },
        },
        {
          type: "content_block_delta",
          index: 0,
          delta: { type: "input_json_delta", partial_json: '{"q":1}' },
        },
        {
          type: "message_delta",
          delta: { stop_reason: "max_tokens" },
          usage: { output_tokens: 9 },
        },
        { type: "message_stop" },
      ]),
    );
    const chunks = await collect(
      anthropic("m", { apiKey: "k", fetch }).chatStream!({ messages: [USER] }),
    );
    expect(chunks.at(-1)!.toolCalls).toHaveLength(1);
    expect(chunks.at(-1)!.finishReason).toBe("length");
  });
});

describe("anthropic — request timeout and cancellation", () => {
  it("aborts the request after timeoutMs with an LLMTimeoutError", async () => {
    const clock = FakeWallClock.create(0);
    const { fetch } = fakeFetch(hangingResponse);
    const pending = anthropic("m", { apiKey: "k", fetch, clock, timeoutMs: 5_000 })
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    await waitFor(() => clock.pendingCount() > 0);
    clock.advance(5_000);
    const err = await pending;
    expect(err).toBeInstanceOf(LLMTimeoutError);
    expect(classifyLLMError(err)).toBe("transient");
  });

  it("times out a stream that stalls after its first event", async () => {
    const clock = FakeWallClock.create(0);
    const encoder = new TextEncoder();
    const { fetch } = fakeFetch(
      (signal) =>
        new Response(
          new ReadableStream<Uint8Array>({
            start(controller) {
              controller.enqueue(
                encoder.encode(
                  `data: ${JSON.stringify({ type: "message_start", message: { usage: { input_tokens: 1 } } })}\n\n`,
                ),
              );
              signal?.addEventListener("abort", () => controller.error(signal.reason));
            },
          }),
        ),
    );
    const pending = collect(
      anthropic("m", { apiKey: "k", fetch, clock, timeoutMs: 1_000 }).chatStream!({
        messages: [USER],
      }),
    ).catch((e: unknown) => e);
    await waitFor(() => clock.pendingCount() > 0);
    clock.advance(1_000);
    expect(await pending).toBeInstanceOf(LLMTimeoutError);
  });

  it("aborts with the caller's signal and clears the timeout timer", async () => {
    const clock = FakeWallClock.create(0);
    const { fetch } = fakeFetch(hangingResponse);
    const caller = new AbortController();
    const pending = anthropic("m", { apiKey: "k", fetch, clock })
      .chat({ messages: [USER], signal: caller.signal })
      .catch((e: unknown) => e);
    await waitFor(() => clock.pendingCount() > 0);
    caller.abort();
    const err = await pending;
    expect(err).not.toBeInstanceOf(LLMTimeoutError);
    expect((err as Error).name).toBe("AbortError");
    expect(clock.pendingCount()).toBe(0);
  });
});
