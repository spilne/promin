// ---------------------------------------------------------------------------
// `POST /api/agents/:id/chat` — thread turns as an AI SDK UI message stream.
//
// Pins the exact wire format (SSE `data:` chunks, `[DONE]`, the protocol
// header) for text, tool calls, approvals and errors; the refusals the
// thread routes share; and compatibility with the AI SDK's own client: its
// chat transport validates every chunk against the protocol schema and its
// `readUIMessageStream` / `AbstractChat` build the assistant message.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import {
  AbstractChat,
  DefaultChatTransport,
  readUIMessageStream,
  type ChatState,
  type ChatStatus,
  type UIMessage,
  type UIMessageChunk,
} from "ai";
import { tool, type LLMProvider } from "@promin/agent";
import {
  APPROVAL_REQUIRED_DATA,
  type ChatApprovalRequiredData,
  type ChatStreamMetadata,
} from "@promin/zorya-client/chat";
import {
  APPROVAL_REQUIRED_PART,
  type ApprovalRequiredData,
  type ChatMessageMetadata,
  type UiMessageChunk,
} from "../agents/ui-message-stream.ts";
import { bootAgents, jsonOf, localBackend, req } from "./agent-gateway-harness.ts";

const scope = { namespaceId: "ns", resourceId: "alice" };

/** Every chunk this server writes is a chunk of the AI SDK protocol. */
function asAiSdkChunk(chunk: UiMessageChunk): UIMessageChunk {
  return chunk;
}

function userMessage(params: { id: string; text: string }): UIMessage {
  return { id: params.id, role: "user", parts: [{ type: "text", text: params.text }] };
}

function chatBody(params: { id: string; messages: UIMessage[] }) {
  return { ...params, trigger: "submit-message", ...scope };
}

/** The raw `data:` payloads of a UI message stream, `[DONE]` included. */
async function readChunks(res: Response): Promise<unknown[]> {
  const text = await res.text();
  return text
    .split("\n\n")
    .filter((frame) => frame.startsWith("data: "))
    .map((frame) => {
      const data = frame.slice("data: ".length);
      return data === "[DONE]" ? data : (JSON.parse(data) as unknown);
    });
}

function toolCallingLlm(params: { toolName: string; input: unknown; answer: string }): LLMProvider {
  return {
    chat: async ({ messages }) => {
      const last = messages[messages.length - 1];
      return last?.role === "tool"
        ? { content: `${params.answer} ${last.content}`, finishReason: "stop" }
        : {
            content: null,
            finishReason: "tool_calls",
            toolCalls: [{ id: "call-1", name: params.toolName, input: params.input }],
          };
    },
  };
}

async function bootToolAgent(params: { requireApproval: boolean; llm?: LLMProvider }) {
  let ran = 0;
  const lookup = tool({
    name: "lookup",
    description: "look an order up",
    parameters: z.object({ orderId: z.string() }),
    ...(params.requireApproval && { requireApproval: true }),
    execute: async ({ orderId }) => {
      ran++;
      return { orderId, status: "shipped" };
    },
  });
  const booted = await bootAgents({
    llm:
      params.llm ??
      toolCallingLlm({ toolName: "lookup", input: { orderId: "o-1" }, answer: "Found:" }),
    tools: { lookup },
  });
  await booted.registry.register({
    id: "orders",
    backend: {
      ...localBackend,
      role: { inline: { systemPrompt: "Order desk", tools: ["lookup"] } },
    },
  });
  return { ...booted, ran: () => ran };
}

describe("chat route — wire format", () => {
  it("streams a text turn as start / step / text / finish chunks with the protocol header", async () => {
    const { server } = await bootAgents({ reply: () => "Hello there" });
    const res = await server.handle(
      req(
        "POST",
        "/api/agents/support/chat",
        chatBody({ id: "chat-1", messages: [userMessage({ id: "m1", text: "hi" })] }),
      ),
    );
    expect(res.status).toBe(200);
    expect(res.headers.get("x-vercel-ai-ui-message-stream")).toBe("v1");
    expect(res.headers.get("content-type")).toBe("text/event-stream");
    const turnId = res.headers.get("x-turn-id")!;
    expect(turnId).toBeTruthy();
    const chunks = await readChunks(res);
    const meta = { threadId: "chat-1", turnId };
    expect(chunks).toEqual([
      { type: "start", messageId: turnId, messageMetadata: meta },
      { type: "start-step" },
      { type: "text-start", id: expect.stringMatching(/^text-\d+$/) },
      { type: "text-delta", id: expect.stringMatching(/^text-\d+$/), delta: "Hello there" },
      { type: "text-end", id: expect.stringMatching(/^text-\d+$/) },
      { type: "finish-step" },
      {
        type: "finish",
        finishReason: "stop",
        messageMetadata: {
          ...meta,
          finishReason: "stop",
          usage: { inputTokens: 0, outputTokens: 0 },
        },
      },
      "[DONE]",
    ]);
  });

  it("streams tool calls as tool-input-available and tool-output-available in their step", async () => {
    const { server, ran } = await bootToolAgent({ requireApproval: false });
    const res = await server.handle(
      req(
        "POST",
        "/api/agents/orders/chat",
        chatBody({ id: "chat-t", messages: [userMessage({ id: "m1", text: "where is o-1?" })] }),
      ),
    );
    const chunks = await readChunks(res);
    expect(chunks.slice(1)).toEqual([
      { type: "start-step" },
      {
        type: "tool-input-available",
        toolCallId: "call-1",
        toolName: "lookup",
        input: { orderId: "o-1" },
      },
      {
        type: "tool-output-available",
        toolCallId: "call-1",
        output: { orderId: "o-1", status: "shipped" },
      },
      { type: "finish-step" },
      { type: "start-step" },
      { type: "text-start", id: expect.any(String) },
      { type: "text-delta", id: expect.any(String), delta: expect.stringContaining("Found:") },
      { type: "text-end", id: expect.any(String) },
      { type: "finish-step" },
      expect.objectContaining({ type: "finish", finishReason: "stop" }),
      "[DONE]",
    ]);
    expect(ran()).toBe(1);
  });

  it("ends a turn that waits for an approval with an approval-required data part", async () => {
    const { server, ran } = await bootToolAgent({ requireApproval: true });
    const res = await server.handle(
      req(
        "POST",
        "/api/agents/orders/chat",
        chatBody({ id: "chat-a", messages: [userMessage({ id: "m1", text: "check o-1" })] }),
      ),
    );
    const turnId = res.headers.get("x-turn-id")!;
    const chunks = await readChunks(res);
    expect(chunks.slice(1)).toEqual([
      { type: "start-step" },
      {
        type: "tool-input-available",
        toolCallId: "call-1",
        toolName: "lookup",
        input: { orderId: "o-1" },
      },
      { type: "finish-step" },
      {
        type: "data-approval-required",
        id: `approvals:${turnId}`,
        data: {
          threadId: "chat-a",
          turnId,
          approvals: [{ toolCallId: "call-1", toolName: "lookup", input: { orderId: "o-1" } }],
        },
      },
      {
        type: "finish",
        finishReason: "tool-calls",
        messageMetadata: { threadId: "chat-a", turnId },
      },
      "[DONE]",
    ]);
    expect(ran()).toBe(0);

    // Continuing before the decision answers with the same approvals.
    // The client's assistant message shows the call it is waiting on.
    const assistant: UIMessage = {
      id: turnId,
      role: "assistant",
      parts: [
        { type: "step-start" },
        {
          type: "tool-lookup",
          toolCallId: "call-1",
          state: "input-available",
          input: { orderId: "o-1" },
        },
      ],
    };
    const waiting = await readChunks(
      await server.handle(
        req(
          "POST",
          "/api/agents/orders/chat",
          chatBody({
            id: "chat-a",
            messages: [userMessage({ id: "m1", text: "check o-1" }), assistant],
          }),
        ),
      ),
    );
    expect(waiting).toEqual([
      { type: "start", messageMetadata: { threadId: "chat-a", turnId } },
      expect.objectContaining({ type: "data-approval-required", id: `approvals:${turnId}` }),
      {
        type: "finish",
        finishReason: "tool-calls",
        messageMetadata: { threadId: "chat-a", turnId },
      },
      "[DONE]",
    ]);

    // A new message is refused until the approval is decided.
    const blocked = await server.handle(
      req(
        "POST",
        "/api/agents/orders/chat",
        chatBody({ id: "chat-a", messages: [userMessage({ id: "m2", text: "hello?" })] }),
      ),
    );
    expect(blocked.status).toBe(409);
    expect((await jsonOf<{ error: string }>(blocked)).error).toBe("approval_pending");

    // Decide through the approve route, then continue: the resumed turn streams.
    const approve = await server.handle(
      req("POST", "/api/agents/orders/threads/chat-a/approve", {
        toolCallId: "call-1",
        approved: true,
        ...scope,
      }),
    );
    expect(approve.status).toBe(200);
    await approve.body?.cancel();
    const resumed = await readChunks(
      await server.handle(
        req(
          "POST",
          "/api/agents/orders/chat",
          chatBody({
            id: "chat-a",
            messages: [userMessage({ id: "m1", text: "check o-1" }), assistant],
          }),
        ),
      ),
    );
    expect(resumed[0]).toEqual({
      type: "start",
      messageId: turnId,
      messageMetadata: { threadId: "chat-a", turnId },
    });
    // The approval data part is cleared in place; the call the client already
    // shows is not announced again, only its output arrives.
    expect(resumed[1]).toEqual({
      type: "data-approval-required",
      id: `approvals:${turnId}`,
      data: { threadId: "chat-a", turnId, approvals: [] },
    });
    expect(resumed).not.toContainEqual(expect.objectContaining({ type: "tool-input-available" }));
    expect(resumed).toContainEqual({
      type: "tool-output-available",
      toolCallId: "call-1",
      output: { orderId: "o-1", status: "shipped" },
    });
    expect(resumed.at(-2)).toMatchObject({ type: "finish", finishReason: "stop" });
    expect(ran()).toBe(1);

    // Every call shows its outcome: nothing left to continue, an empty message.
    const settled: UIMessage = {
      id: turnId,
      role: "assistant",
      parts: [
        {
          type: "tool-lookup",
          toolCallId: "call-1",
          state: "output-available",
          input: { orderId: "o-1" },
          output: { orderId: "o-1", status: "shipped" },
        },
      ],
    };
    const idle = await readChunks(
      await server.handle(
        req(
          "POST",
          "/api/agents/orders/chat",
          chatBody({
            id: "chat-a",
            messages: [userMessage({ id: "m1", text: "check o-1" }), settled],
          }),
        ),
      ),
    );
    expect(idle).toEqual([
      { type: "start", messageMetadata: { threadId: "chat-a" } },
      { type: "finish", messageMetadata: { threadId: "chat-a" } },
      "[DONE]",
    ]);
  });

  it("reports a failed turn with one error chunk and an error finish", async () => {
    const { server } = await bootAgents({
      llm: {
        chat: async () => {
          throw new Error("model unavailable");
        },
      },
    });
    const chunks = await readChunks(
      await server.handle(
        req(
          "POST",
          "/api/agents/support/chat",
          chatBody({ id: "chat-e", messages: [userMessage({ id: "m1", text: "hi" })] }),
        ),
      ),
    );
    const errors = chunks.filter(
      (c): c is { type: "error"; errorText: string } =>
        typeof c === "object" && c !== null && (c as { type?: unknown }).type === "error",
    );
    expect(errors).toHaveLength(1);
    expect(errors[0]!.errorText).toContain("model unavailable");
    expect(chunks.at(-2)).toMatchObject({ type: "finish", finishReason: "error" });
    expect(chunks.at(-1)).toBe("[DONE]");
  });
});

describe("chat route — requests", () => {
  it("maps text and file parts to the turn's content parts", async () => {
    const seen: unknown[] = [];
    const { server } = await bootAgents({
      llm: {
        chat: async ({ messages }) => {
          seen.push(messages.at(-1)?.content);
          return { content: "ok", finishReason: "stop" };
        },
      },
    });
    const message: UIMessage = {
      id: "m1",
      role: "user",
      parts: [
        { type: "text", text: "What is in this?" },
        { type: "file", mediaType: "image/png", url: "data:image/png;base64,iVBORw0KGgo=" },
        {
          type: "file",
          mediaType: "application/pdf",
          url: "https://example.com/a.pdf",
          filename: "a.pdf",
        },
      ],
    };
    const res = await server.handle(
      req("POST", "/api/agents/support/chat", { id: "chat-f", message, ...scope }),
    );
    await res.text();
    expect(seen.at(-1)).toEqual([
      { type: "text", text: "What is in this?" },
      { type: "image", source: { type: "base64", mediaType: "image/png", data: "iVBORw0KGgo=" } },
      {
        type: "file",
        source: { type: "url", url: "https://example.com/a.pdf", mediaType: "application/pdf" },
        filename: "a.pdf",
      },
    ]);
  });

  it("refuses regenerate, a missing chat id and a missing scope", async () => {
    const { server } = await bootAgents();
    const messages = [userMessage({ id: "m1", text: "hi" })];
    const regenerate = await server.handle(
      req("POST", "/api/agents/support/chat", {
        id: "c",
        messages,
        trigger: "regenerate-message",
        ...scope,
      }),
    );
    expect(regenerate.status).toBe(400);
    expect((await jsonOf<{ error: string }>(regenerate)).error).toBe("regenerate_unsupported");
    const noId = await server.handle(
      req("POST", "/api/agents/support/chat", { messages, ...scope }),
    );
    expect((await jsonOf<{ error: string }>(noId)).error).toBe("missing_chat_id");
    const noScope = await server.handle(
      req("POST", "/api/agents/support/chat", { id: "c", messages, namespaceId: "ns" }),
    );
    expect(noScope.status).toBe(400);
    expect((await jsonOf<{ error: string }>(noScope)).error).toBe("missing_scope_identity");
  });

  it("attaches a retried message to the turn it started (the message id is the turn key)", async () => {
    let calls = 0;
    const { server } = await bootAgents({
      llm: {
        chat: async () => {
          calls++;
          return { content: "once", finishReason: "stop" };
        },
      },
    });
    const body = chatBody({ id: "chat-r", messages: [userMessage({ id: "m-same", text: "hi" })] });
    const first = await server.handle(req("POST", "/api/agents/support/chat", body));
    const firstTurn = first.headers.get("x-turn-id");
    await first.text();
    const again = await server.handle(req("POST", "/api/agents/support/chat", body));
    expect(again.headers.get("x-turn-id")).toBe(firstTurn);
    expect(await readChunks(again)).toContainEqual(
      expect.objectContaining({ type: "text-delta", delta: "once" }),
    );
    expect(calls).toBe(1);
  });
});

/** A `fetch` (the AI SDK transport's option type) that answers from the in-process server. */
function serverFetch(server: { handle(req: Request): Promise<Response> }): typeof fetch {
  return Object.assign(
    async (input: Request | string | URL, init?: RequestInit) =>
      server.handle(
        input instanceof Request ? new Request(input, init) : new Request(String(input), init),
      ),
    { preconnect: globalThis.fetch.preconnect },
  );
}

/** A chat whose state is a plain array, like the framework bindings' but without a UI. */
class ArrayChat extends AbstractChat<UIMessage> {
  constructor(params: { id: string; transport: DefaultChatTransport<UIMessage> }) {
    let messages: UIMessage[] = [];
    let status: ChatStatus = "ready";
    let error: Error | undefined;
    const state: ChatState<UIMessage> = {
      get status() {
        return status;
      },
      set status(next) {
        status = next;
      },
      get error() {
        return error;
      },
      set error(next) {
        error = next;
      },
      get messages() {
        return messages;
      },
      set messages(next) {
        messages = next;
      },
      pushMessage: (message) => {
        messages = [...messages, message];
      },
      popMessage: () => {
        messages = messages.slice(0, -1);
      },
      replaceMessage: (index, message) => {
        messages = messages.map((m, i) => (i === index ? message : m));
      },
      snapshot: (thing) => structuredClone(thing),
    };
    super({ id: params.id, transport: params.transport, state });
  }
}

describe("chat route — AI SDK client compatibility", () => {
  it("parses with the AI SDK transport (chunk schema) and readUIMessageStream", async () => {
    const { server } = await bootToolAgent({ requireApproval: false });
    const transport = new DefaultChatTransport<UIMessage>({
      api: "http://test/api/agents/orders/chat",
      body: scope,
      fetch: serverFetch(server),
    });
    const stream = await transport.sendMessages({
      chatId: "chat-sdk",
      messages: [userMessage({ id: "m1", text: "where is o-1?" })],
      trigger: "submit-message",
      messageId: undefined,
      abortSignal: undefined,
    });
    let last: UIMessage | undefined;
    for await (const message of readUIMessageStream({ stream, terminateOnError: true })) {
      last = message;
    }
    expect(last?.role).toBe("assistant");
    const tool = last?.parts.find((p) => p.type === "tool-lookup" || p.type === "dynamic-tool");
    expect(tool).toMatchObject({
      toolCallId: "call-1",
      state: "output-available",
      input: { orderId: "o-1" },
      output: { orderId: "o-1", status: "shipped" },
    });
    const text = last?.parts
      .filter((p) => p.type === "text")
      .map((p) => p.text)
      .join("");
    expect(text).toContain("Found:");
  });

  it("runs an approval round trip through AbstractChat: data part, approve, sendMessage()", async () => {
    const { server, ran } = await bootToolAgent({ requireApproval: true });
    const chat = new ArrayChat({
      id: "chat-ui",
      transport: new DefaultChatTransport<UIMessage>({
        api: "http://test/api/agents/orders/chat",
        body: scope,
        fetch: serverFetch(server),
      }),
    });
    await chat.sendMessage({ text: "check o-1" });
    expect(chat.status).toBe("ready");
    const assistant = chat.messages.at(-1)!;
    expect(assistant.role).toBe("assistant");
    const approval = assistant.parts.find((p) => p.type === "data-approval-required");
    expect(approval).toMatchObject({
      data: { approvals: [{ toolCallId: "call-1", toolName: "lookup" }] },
    });
    expect(ran()).toBe(0);

    const approved = await server.handle(
      req("POST", "/api/agents/orders/threads/chat-ui/approve", {
        toolCallId: "call-1",
        approved: true,
        ...scope,
      }),
    );
    await approved.body?.cancel();
    await chat.sendMessage();
    expect(chat.status).toBe("ready");
    expect(chat.messages).toHaveLength(2);
    const done = chat.messages.at(-1)!;
    expect(done.id).toBe(assistant.id);
    const tool = done.parts.find((p) => p.type === "dynamic-tool" || p.type === "tool-lookup");
    expect(tool).toMatchObject({ toolCallId: "call-1", state: "output-available" });
    const text = done.parts
      .filter((p) => p.type === "text")
      .map((p) => p.text)
      .join("");
    expect(text).toContain("Found:");
    expect(ran()).toBe(1);
  });

  it("types every chunk it writes as an AI SDK chunk", () => {
    expect(asAiSdkChunk({ type: "start-step" })).toEqual({ type: "start-step" });
  });

  it("writes the data part and metadata the client package types", () => {
    // Both directions: the client's wire types are the server's.
    const toClient = (data: ApprovalRequiredData, meta: ChatMessageMetadata) => ({
      data: data satisfies ChatApprovalRequiredData,
      meta: meta satisfies ChatStreamMetadata,
    });
    const toServer = (data: ChatApprovalRequiredData, meta: ChatStreamMetadata) => ({
      data: data satisfies ApprovalRequiredData,
      meta: meta satisfies ChatMessageMetadata,
    });
    const data = { approvals: [{ toolCallId: "c", toolName: "t" }] };
    expect(toServer(toClient(data, {}).data, {}).data).toEqual(data);
    expect(APPROVAL_REQUIRED_PART).toBe(`data-${APPROVAL_REQUIRED_DATA}`);
  });
});
