// ---------------------------------------------------------------------------
// openaiResponses — request shape (stateless input items, tools, content
// parts, reasoning replay), response parsing (text, function calls,
// reasoning items, usage), the SSE event stream, and error mapping,
// against handwritten fixtures.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import { openaiResponses } from "../openai-responses.ts";
import { classifyLLMError } from "../llm-error-classification.ts";
import { LLMHttpError, LLMStreamInterruptedError, LLMTimeoutError } from "../llm-http.ts";
import { UnsupportedContentError } from "../content-support.ts";
import type { Message } from "../../message.ts";
import type { LLMStreamChunk } from "../../llm-provider.ts";
import {
  collect,
  fakeFetch,
  hangingResponse,
  jsonResponse,
  sseResponse,
  waitFor,
} from "./fake-fetch.ts";

const USER: Message = { role: "user", content: "What is the weather in Paris?" };
const TOOLS = [
  {
    name: "get_weather",
    description: "Current weather for a city",
    parameters: { type: "object", properties: { city: { type: "string" } }, required: ["city"] },
  },
];

const TEXT_RESPONSE = {
  id: "resp_1",
  object: "response",
  status: "completed",
  output: [
    {
      type: "message",
      id: "msg_1",
      role: "assistant",
      status: "completed",
      content: [{ type: "output_text", text: "It is sunny.", annotations: [] }],
    },
  ],
  usage: {
    input_tokens: 120,
    input_tokens_details: { cached_tokens: 100 },
    output_tokens: 30,
    output_tokens_details: { reasoning_tokens: 12 },
    total_tokens: 150,
  },
};

const TOOL_CALL_RESPONSE = {
  id: "resp_2",
  object: "response",
  status: "completed",
  output: [
    {
      type: "reasoning",
      id: "rs_1",
      summary: [{ type: "summary_text", text: "Need the weather tool." }],
      encrypted_content: "gAAAA-encrypted",
    },
    {
      type: "function_call",
      id: "fc_1",
      call_id: "call_1",
      name: "get_weather",
      arguments: '{"city":"Paris"}',
      status: "completed",
    },
  ],
  usage: { input_tokens: 50, output_tokens: 20, output_tokens_details: { reasoning_tokens: 8 } },
};

describe("openaiResponses — request", () => {
  it("posts a stateless request to /v1/responses with encrypted reasoning included", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(TEXT_RESPONSE));
    await openaiResponses("gpt-5", { apiKey: "k", fetch }).chat({
      messages: [{ role: "system", content: "Be brief." }, USER],
      maxTokens: 500,
      temperature: 0.2,
    });
    expect(requests[0]!.url).toBe("https://api.openai.com/v1/responses");
    expect(requests[0]!.body).toEqual({
      model: "gpt-5",
      input: [
        { role: "system", content: "Be brief." },
        { role: "user", content: "What is the weather in Paris?" },
      ],
      store: false,
      include: ["reasoning.encrypted_content"],
      temperature: 0.2,
      max_output_tokens: 500,
    });
  });

  it("sends function tools and maps every tool choice", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(TEXT_RESPONSE));
    const llm = openaiResponses("gpt-5", { apiKey: "k", fetch });
    await llm.chat({ messages: [USER], tools: TOOLS });
    await llm.chat({ messages: [USER], tools: TOOLS, toolChoice: "required" });
    await llm.chat({ messages: [USER], tools: TOOLS, toolChoice: { name: "get_weather" } });
    expect(requests[0]!.body["tools"]).toEqual([
      {
        type: "function",
        name: "get_weather",
        description: "Current weather for a city",
        parameters: TOOLS[0]!.parameters,
        strict: false,
      },
    ]);
    expect(requests[0]!.body["tool_choice"]).toBe("auto");
    expect(requests[1]!.body["tool_choice"]).toBe("required");
    expect(requests[2]!.body["tool_choice"]).toEqual({ type: "function", name: "get_weather" });
  });

  it("replays reasoning items, function calls and outputs as input items", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(TEXT_RESPONSE));
    await openaiResponses("gpt-5", { apiKey: "k", fetch }).chat({
      messages: [
        USER,
        {
          role: "assistant",
          content: null,
          toolCalls: [{ id: "call_1", name: "get_weather", input: { city: "Paris" } }],
          thinkingBlocks: [
            {
              thinking: "Need the weather tool.",
              signature: "gAAAA-encrypted",
              format: "openai-responses",
              data: { id: "rs_1" },
            },
            // Another provider's block is left out.
            { thinking: "anthropic thought", signature: "sig" },
          ],
        },
        { role: "tool", toolCallId: "call_1", content: "sunny, 21C" },
      ],
    });
    expect(requests[0]!.body["input"]).toEqual([
      { role: "user", content: "What is the weather in Paris?" },
      {
        type: "reasoning",
        id: "rs_1",
        summary: [{ type: "summary_text", text: "Need the weather tool." }],
        encrypted_content: "gAAAA-encrypted",
      },
      {
        type: "function_call",
        call_id: "call_1",
        name: "get_weather",
        arguments: '{"city":"Paris"}',
      },
      { type: "function_call_output", call_id: "call_1", output: "sunny, 21C" },
    ]);
  });

  it("maps image and file parts to input_image and input_file", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(TEXT_RESPONSE));
    await openaiResponses("gpt-5", { apiKey: "k", fetch }).chat({
      messages: [
        {
          role: "user",
          content: [
            { type: "text", text: "Compare these" },
            { type: "image", source: { type: "base64", mediaType: "image/png", data: "iVBORw==" } },
            { type: "image", source: { type: "url", url: "https://example.com/a.jpg" } },
            {
              type: "file",
              filename: "report.pdf",
              source: { type: "base64", mediaType: "application/pdf", data: "JVBERi0=" },
            },
            { type: "file", source: { type: "url", url: "https://example.com/b.pdf" } },
          ],
        },
      ],
    });
    expect(requests[0]!.body["input"]).toEqual([
      {
        role: "user",
        content: [
          { type: "input_text", text: "Compare these" },
          { type: "input_image", image_url: "data:image/png;base64,iVBORw==", detail: "auto" },
          { type: "input_image", image_url: "https://example.com/a.jpg", detail: "auto" },
          {
            type: "input_file",
            filename: "report.pdf",
            file_data: "data:application/pdf;base64,JVBERi0=",
          },
          { type: "input_file", file_url: "https://example.com/b.pdf" },
        ],
      },
    ]);
  });

  it("refuses an unsupported part before any request", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(TEXT_RESPONSE));
    const call = openaiResponses("gpt-5", { apiKey: "k", fetch }).chat({
      messages: [
        {
          role: "user",
          content: [
            { type: "file", source: { type: "base64", mediaType: "text/csv", data: "YSxi" } },
          ],
        },
      ],
    });
    await expect(call).rejects.toBeInstanceOf(UnsupportedContentError);
    expect(requests).toHaveLength(0);
  });

  it("derives reasoning effort from the thinking budget, or takes it from options", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(TEXT_RESPONSE));
    await openaiResponses("gpt-5", { apiKey: "k", fetch }).chat({
      messages: [USER],
      thinkingBudgetTokens: 4_000,
    });
    await openaiResponses("gpt-5", {
      apiKey: "k",
      fetch,
      reasoning: { effort: "high", summary: "auto" },
    }).chat({ messages: [USER] });
    expect(requests[0]!.body["reasoning"]).toEqual({ effort: "medium" });
    expect(requests[1]!.body["reasoning"]).toEqual({ effort: "high", summary: "auto" });
  });
});

describe("openaiResponses — response", () => {
  it("returns text with cached and reasoning tokens split out", async () => {
    const { fetch } = fakeFetch(() => jsonResponse(TEXT_RESPONSE));
    const res = await openaiResponses("gpt-5", { apiKey: "k", fetch }).chat({ messages: [USER] });
    expect(res).toEqual({
      content: "It is sunny.",
      finishReason: "stop",
      usage: { inputTokens: 20, outputTokens: 30, cacheReadTokens: 100, reasoningTokens: 12 },
    });
  });

  it("returns function calls and keeps reasoning items for replay", async () => {
    const { fetch } = fakeFetch(() => jsonResponse(TOOL_CALL_RESPONSE));
    const res = await openaiResponses("gpt-5", { apiKey: "k", fetch }).chat({
      messages: [USER],
      tools: TOOLS,
    });
    expect(res.finishReason).toBe("tool_calls");
    expect(res.content).toBeNull();
    expect(res.toolCalls).toEqual([
      { id: "call_1", name: "get_weather", input: { city: "Paris" } },
    ]);
    expect(res.thinkingBlocks).toEqual([
      {
        thinking: "Need the weather tool.",
        signature: "gAAAA-encrypted",
        format: "openai-responses",
        data: { id: "rs_1" },
      },
    ]);
  });

  it("reports an incomplete response cut at max_output_tokens as length", async () => {
    const { fetch } = fakeFetch(() =>
      jsonResponse({
        status: "incomplete",
        incomplete_details: { reason: "max_output_tokens" },
        output: [
          {
            type: "function_call",
            call_id: "call_1",
            name: "get_weather",
            arguments: '{"city":"Par',
          },
        ],
        usage: { input_tokens: 5, output_tokens: 5 },
      }),
    );
    const res = await openaiResponses("gpt-5", { apiKey: "k", fetch }).chat({ messages: [USER] });
    expect(res.finishReason).toBe("tool_calls");
    expect(res.toolCalls?.[0]?.inputError).toContain("output token limit");
  });

  it("reads rate-limit headers into a hint", async () => {
    const clock = FakeWallClock.create(1_000_000);
    const { fetch } = fakeFetch(() =>
      jsonResponse(TEXT_RESPONSE, {
        headers: {
          "x-ratelimit-remaining-tokens": "4000",
          "x-ratelimit-remaining-requests": "59",
          "x-ratelimit-reset-tokens": "1m30s",
        },
      }),
    );
    const res = await openaiResponses("gpt-5", { apiKey: "k", fetch, clock }).chat({
      messages: [USER],
    });
    expect(res.rateLimitHint).toEqual({
      remainingTokens: 4_000,
      remainingRequests: 59,
      resetsAt: 1_090_000,
    });
  });
});

describe("openaiResponses — streaming", () => {
  it("streams text deltas and ends with usage", async () => {
    const { fetch, requests } = fakeFetch(() =>
      sseResponse([
        { type: "response.created", response: { id: "resp_1", status: "in_progress" } },
        { type: "response.output_item.added", output_index: 0, item: { type: "message" } },
        { type: "response.output_text.delta", output_index: 0, delta: "It is " },
        { type: "response.output_text.delta", output_index: 0, delta: "sunny." },
        { type: "response.output_item.done", output_index: 0, item: TEXT_RESPONSE.output[0] },
        { type: "response.completed", response: TEXT_RESPONSE },
      ]),
    );
    const chunks = await collect(
      openaiResponses("gpt-5", { apiKey: "k", fetch }).chatStream!({ messages: [USER] }),
    );
    expect(requests[0]!.body["stream"]).toBe(true);
    expect(chunks.map((c) => c.delta).join("")).toBe("It is sunny.");
    expect(chunks.at(-1)).toEqual({
      delta: "",
      finishReason: "stop",
      usage: { inputTokens: 20, outputTokens: 30, cacheReadTokens: 100, reasoningTokens: 12 },
    });
  });

  it("streams reasoning summaries and assembles function calls from completed items", async () => {
    const { fetch } = fakeFetch(() =>
      sseResponse([
        { type: "response.output_item.added", output_index: 0, item: { type: "reasoning" } },
        {
          type: "response.reasoning_summary_text.delta",
          output_index: 0,
          delta: "Need the weather tool.",
        },
        { type: "response.output_item.done", output_index: 0, item: TOOL_CALL_RESPONSE.output[0] },
        {
          type: "response.function_call_arguments.delta",
          output_index: 1,
          delta: '{"city":',
        },
        { type: "response.output_item.done", output_index: 1, item: TOOL_CALL_RESPONSE.output[1] },
        // A terminal event without output: the done items are used.
        {
          type: "response.completed",
          response: { status: "completed", output: [], usage: TOOL_CALL_RESPONSE.usage },
        },
      ]),
    );
    const chunks: LLMStreamChunk[] = await collect(
      openaiResponses("gpt-5", { apiKey: "k", fetch }).chatStream!({ messages: [USER] }),
    );
    expect(chunks[0]).toEqual({ delta: "", thinkingDelta: "Need the weather tool." });
    const final = chunks.at(-1)!;
    expect(final.finishReason).toBe("tool_calls");
    expect(final.toolCalls).toEqual([
      { id: "call_1", name: "get_weather", input: { city: "Paris" } },
    ]);
    expect(final.thinkingBlocks?.[0]?.signature).toBe("gAAAA-encrypted");
    expect(final.usage).toEqual({ inputTokens: 50, outputTokens: 20, reasoningTokens: 8 });
  });

  it("throws a classified error for an error event", async () => {
    const { fetch } = fakeFetch(() =>
      sseResponse([{ type: "error", code: "rate_limit_exceeded", message: "slow down" }]),
    );
    const err = await collect(
      openaiResponses("gpt-5", { apiKey: "k", fetch }).chatStream!({ messages: [USER] }),
    ).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(LLMHttpError);
    expect((err as LLMHttpError).status).toBe(429);
    expect(classifyLLMError(err)).toBe("rate_limit");
  });

  it("throws for a failed response", async () => {
    const { fetch } = fakeFetch(() =>
      sseResponse([
        {
          type: "response.failed",
          response: { status: "failed", error: { code: "server_error", message: "boom" } },
        },
      ]),
    );
    const err = await collect(
      openaiResponses("gpt-5", { apiKey: "k", fetch }).chatStream!({ messages: [USER] }),
    ).catch((e: unknown) => e);
    expect(classifyLLMError(err)).toBe("transient");
  });

  it("reports a stream that ends before the response finished as interrupted", async () => {
    const { fetch } = fakeFetch(() =>
      sseResponse([{ type: "response.output_text.delta", output_index: 0, delta: "It is" }]),
    );
    const err = await collect(
      openaiResponses("gpt-5", { apiKey: "k", fetch }).chatStream!({ messages: [USER] }),
    ).catch((e: unknown) => e);
    expect(err).toBeInstanceOf(LLMStreamInterruptedError);
    expect(classifyLLMError(err)).toBe("transient");
  });
});

describe("openaiResponses — errors and cancellation", () => {
  it("maps HTTP errors with Retry-After for the failover wrappers", async () => {
    const { fetch } = fakeFetch(() =>
      jsonResponse(
        { error: { type: "requests", code: "rate_limit_exceeded" } },
        { status: 429, headers: { "retry-after-ms": "1500" } },
      ),
    );
    const err = await openaiResponses("gpt-5", { apiKey: "k", fetch })
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(LLMHttpError);
    expect((err as LLMHttpError).retryAfterMs).toBe(1_500);
    expect(classifyLLMError(err)).toBe("rate_limit");
  });

  it("classifies an auth failure as permanent and a failed response by its code", async () => {
    const auth = fakeFetch(() =>
      jsonResponse({ error: { code: "invalid_api_key" } }, { status: 401 }),
    );
    const authErr = await openaiResponses("gpt-5", { apiKey: "k", fetch: auth.fetch })
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    expect(classifyLLMError(authErr)).toBe("permanent");

    const failed = fakeFetch(() =>
      jsonResponse({ status: "failed", error: { code: "rate_limit_exceeded", message: "x" } }),
    );
    const failedErr = await openaiResponses("gpt-5", { apiKey: "k", fetch: failed.fetch })
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    expect(classifyLLMError(failedErr)).toBe("rate_limit");
  });

  it("honours the caller's abort signal", async () => {
    const { fetch, requests } = fakeFetch(hangingResponse);
    const controller = new AbortController();
    const call = openaiResponses("gpt-5", { apiKey: "k", fetch })
      .chat({ messages: [USER], signal: controller.signal })
      .catch((e: unknown) => e);
    await waitFor(() => requests.length === 1);
    controller.abort(new Error("cancelled"));
    expect(((await call) as Error).message).toBe("cancelled");
  });

  it("times out through the clock", async () => {
    const clock = FakeWallClock.create(0);
    const { fetch, requests } = fakeFetch(hangingResponse);
    const call = openaiResponses("gpt-5", { apiKey: "k", fetch, clock, timeoutMs: 1_000 })
      .chat({ messages: [USER] })
      .catch((e: unknown) => e);
    await waitFor(() => requests.length === 1);
    clock.advance(1_000);
    expect(await call).toBeInstanceOf(LLMTimeoutError);
  });
});
