// ---------------------------------------------------------------------------
// The typed chat client (`@promin/zorya-client/chat`) against a real
// in-process Zorya server with a scripted model: threads, paged messages,
// streamed turns with tool calls and usage, approvals, cancel, typed errors,
// reconnecting after a dropped stream from the last event id, and blob
// attachments (upload, send as a part, read back).
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { imagePart, tool, type LLMChatParams, type LLMProvider } from "@promin/agent";
import { FakeWallClock, InMemoryBlobStore } from "@promin/workflow";
import {
  ZoryaApprovalPendingError,
  ZoryaChatClient,
  ZoryaChatError,
  type ChatFetch,
  type ChatTurnEvent,
} from "@promin/zorya-client/chat";
import { bootAgents, localBackend } from "./agent-gateway-harness.ts";

type Server = Awaited<ReturnType<typeof bootAgents>>["server"];

const BASE = "http://zorya.test";

/** A fetch that answers from the in-process server. */
function serverFetch(server: Server): ChatFetch {
  return (input, init) => server.handle(new Request(input, init));
}

function client(params: {
  server: Server;
  agentId?: string;
  fetch?: ChatFetch;
  clock?: FakeWallClock;
}) {
  return new ZoryaChatClient({
    url: BASE,
    agentId: params.agentId ?? "support",
    namespaceId: "ns",
    resourceId: "alice",
    fetch: params.fetch ?? serverFetch(params.server),
    ...(params.clock !== undefined && { clock: params.clock }),
  });
}

async function collect(stream: AsyncIterable<ChatTurnEvent>): Promise<ChatTurnEvent[]> {
  const events: ChatTurnEvent[] = [];
  for await (const event of stream) events.push(event);
  return events;
}

/** The event types of a stream, without ids. */
const typesOf = (events: ReadonlyArray<ChatTurnEvent>) => events.map((e) => e.type);

/** An LLM that calls `lookup` once, then answers with the tool's result. */
function toolCallingLlm(): LLMProvider {
  return {
    chat: async ({ messages }) => {
      const last = messages[messages.length - 1];
      return last?.role === "tool"
        ? {
            content: `Found: ${last.content}`,
            finishReason: "stop",
            usage: { inputTokens: 7, outputTokens: 5 },
          }
        : {
            content: null,
            finishReason: "tool_calls",
            toolCalls: [{ id: "call-1", name: "lookup", input: { orderId: "o-1" } }],
          };
    },
  };
}

async function bootToolAgent(params: {
  requireApproval: boolean;
  affects?: ReadonlyArray<string>;
  clientEffects?: ReadonlyArray<{ type: string; to: string }>;
}) {
  let ran = 0;
  const lookup = tool({
    name: "lookup",
    description: "look an order up",
    parameters: z.object({ orderId: z.string() }),
    ...(params.requireApproval && { requireApproval: true }),
    ...(params.affects && { affects: params.affects }),
    ...(params.clientEffects && { clientEffects: params.clientEffects }),
    execute: async ({ orderId }) => {
      ran++;
      return { orderId, status: "shipped" };
    },
  });
  const booted = await bootAgents({ llm: toolCallingLlm(), tools: { lookup } });
  await booted.registry.register({
    id: "orders",
    backend: {
      ...localBackend,
      role: { inline: { systemPrompt: "Order desk", tools: ["lookup"] } },
    },
  });
  return { ...booted, ran: () => ran };
}

/** An LLM that streams its first chunk, then waits until released or aborted. */
function gatedLlm(chunks: ReadonlyArray<string>) {
  let release!: () => void;
  const gate = new Promise<void>((r) => (release = r));
  const llm: LLMProvider = {
    chat: async () => ({ content: chunks.join(""), finishReason: "stop" }),
    async *chatStream(params: LLMChatParams) {
      yield { delta: chunks[0]! };
      await Promise.race([
        gate,
        new Promise<void>((r) => params.signal?.addEventListener("abort", () => r())),
      ]);
      if (params.signal?.aborted) {
        const err = new Error("aborted");
        err.name = "AbortError";
        throw err;
      }
      for (const delta of chunks.slice(1)) yield { delta };
      yield { delta: "", finishReason: "stop", usage: { inputTokens: 3, outputTokens: 4 } };
    },
  };
  return { llm, release: () => release() };
}

/** A copy of `res` whose body ends cleanly after its first `frames` SSE frames. */
function truncated(params: { res: Response; frames: number }): Response {
  const source = params.res.body!.getReader();
  const decoder = new TextDecoder();
  const encoder = new TextEncoder();
  let buffer = "";
  let sent = 0;
  const body = new ReadableStream<Uint8Array>({
    async pull(controller) {
      for (;;) {
        let cut = buffer.indexOf("\n\n");
        while (cut !== -1) {
          const frame = buffer.slice(0, cut + 2);
          buffer = buffer.slice(cut + 2);
          // Heartbeat comments are not frames of the turn.
          if (!frame.startsWith(":")) sent++;
          controller.enqueue(encoder.encode(frame));
          if (sent >= params.frames) {
            controller.close();
            await source.cancel();
            return;
          }
          cut = buffer.indexOf("\n\n");
        }
        const { done, value } = await source.read();
        if (done) {
          controller.close();
          return;
        }
        buffer += decoder.decode(value, { stream: true });
      }
    },
  });
  return new Response(body, { status: params.res.status, headers: params.res.headers });
}

describe("chat client — threads and messages", () => {
  it("creates, reads, renames and lists threads", async () => {
    const { server } = await bootAgents({ reply: () => "ok" });
    const chat = client({ server });

    const created = await chat.createThread({ threadId: "t-1", title: "First" });
    expect(created).toMatchObject({
      threadId: "t-1",
      resourceId: "alice",
      title: "First",
      isNew: true,
    });
    expect(created.approvals).toEqual([]);
    expect(await chat.createThread({ threadId: "t-1" })).toMatchObject({
      threadId: "t-1",
      isNew: false,
    });

    const generated = await chat.createThread();
    expect(generated.threadId).toBeTruthy();
    expect(generated.isNew).toBe(true);

    await chat.renameThread({ threadId: "t-1", title: "Renamed" });
    expect(await chat.getThread({ threadId: "t-1" })).toMatchObject({
      threadId: "t-1",
      title: "Renamed",
    });

    const page = await chat.listThreads({ q: "t-1" });
    expect(page.threads.map((t) => t.id)).toEqual(["t-1"]);
  });

  it("pages a thread's messages oldest first", async () => {
    let n = 0;
    const { server } = await bootAgents({ reply: () => `answer ${++n}` });
    const chat = client({ server });
    for (const text of ["one", "two", "three"]) {
      const result = await chat.sendMessage({ threadId: "t-1", content: text });
      expect(result.kind).toBe("completed");
    }

    const pages = [];
    for await (const page of chat.pageMessages({ threadId: "t-1", pageSize: 4 })) pages.push(page);
    expect(pages.map((p) => p.messages.length)).toEqual([4, 2]);
    expect(pages.flatMap((p) => p.messages).map((m) => m.content)).toEqual([
      "one",
      "answer 1",
      "two",
      "answer 2",
      "three",
      "answer 3",
    ]);

    const newest = await chat.listMessages({ threadId: "t-1", limit: 2 });
    expect(newest.messages.map((m) => m.content)).toEqual(["three", "answer 3"]);
    expect(newest.nextFromSeq).toBeUndefined();
  });

  it("sends multimodal parts as the turn's task", async () => {
    let seen: unknown;
    const { server } = await bootAgents({
      llm: {
        chat: async ({ messages }) => {
          seen = messages.findLast((m) => m.role === "user")?.content;
          return { content: "a cat", finishReason: "stop" };
        },
      },
    });
    const result = await client({ server }).sendMessage({
      threadId: "t-1",
      content: [
        { type: "text", text: "what is this?" },
        { type: "image", source: { type: "base64", mediaType: "image/png", data: "iVBORw0KGgo=" } },
      ],
    });
    expect(result).toMatchObject({ kind: "completed", text: "a cat" });
    expect(seen).toEqual([
      { type: "text", text: "what is this?" },
      { type: "image", source: { type: "base64", mediaType: "image/png", data: "iVBORw0KGgo=" } },
    ]);
  });

  it("raises typed errors with the server's code", async () => {
    const { server } = await bootAgents({ reply: () => "ok" });
    const chat = client({ server });
    const missing = await chat.getThread({ threadId: "nope" }).catch((err: unknown) => err);
    expect(missing).toBeInstanceOf(ZoryaChatError);
    expect(missing).toMatchObject({ status: 404 });

    const unknownAgent = await client({ server, agentId: "ghost" })
      .sendMessage({ threadId: "t-1", content: "hi" })
      .catch((err: unknown) => err);
    expect(unknownAgent).toBeInstanceOf(ZoryaChatError);
    expect(unknownAgent).toMatchObject({ status: 404, code: "agent_not_found" });
  });
});

describe("chat client — client context and tool search", () => {
  /** An LLM that answers "ok" and records what each call was given. */
  function recordingLlm() {
    const calls: LLMChatParams[] = [];
    const llm: LLMProvider = {
      chat: async (params) => {
        calls.push(params);
        return { content: "ok", finishReason: "stop" };
      },
    };
    return { llm, calls };
  }

  it("resolves what the client says it shows into the turn's context", async () => {
    const { llm, calls } = recordingLlm();
    const seen: unknown[] = [];
    const { server } = await bootAgents({
      llm,
      clientContext: {
        resolve: ({ clientContext, namespaceId, resourceId }) => {
          seen.push({ clientContext, namespaceId, resourceId });
          return `Viewing ${(clientContext as { route: string }).route}`;
        },
      },
    });
    const chat = client({ server });

    await chat.sendMessage({
      threadId: "t-1",
      content: "why is this late?",
      clientContext: { route: "/jobs/J-12" },
    });
    await collect(
      chat.streamMessage({
        threadId: "t-1",
        content: "and this?",
        clientContext: { route: "/shipments/S-3" },
      }),
    );

    expect(seen).toEqual([
      { clientContext: { route: "/jobs/J-12" }, namespaceId: "ns", resourceId: "alice" },
      { clientContext: { route: "/shipments/S-3" }, namespaceId: "ns", resourceId: "alice" },
    ]);
    expect(JSON.stringify(calls[0]!.messages)).toContain("Viewing /jobs/J-12");
    const second = JSON.stringify(calls[1]!.messages);
    expect(second).toContain("Viewing /shipments/S-3");
    // The first turn's view is not part of the thread's history.
    expect(second).not.toContain("Viewing /jobs/J-12");
  });

  it("refuses a client context that is too large", async () => {
    const { server } = await bootAgents({ reply: () => "ok" });
    const refused = await client({ server })
      .sendMessage({ threadId: "t-1", content: "hi", clientContext: { blob: "x".repeat(20_000) } })
      .catch((err: unknown) => err);
    expect(refused).toBeInstanceOf(ZoryaChatError);
    expect(refused).toMatchObject({ status: 413, code: "client_context_too_large" });
  });

  it("offers a recipe's always tools and the search tool", async () => {
    const { llm, calls } = recordingLlm();
    const make = (name: string) =>
      tool({
        name,
        description: `${name} tool`,
        parameters: z.object({}),
        execute: async () => "ok",
      });
    const { server, registry } = await bootAgents({
      llm,
      tools: { find_jobs: make("find_jobs"), list_trucks: make("list_trucks") },
    });
    await registry.register({
      id: "ops",
      backend: {
        ...localBackend,
        role: { inline: { systemPrompt: "Ops desk", tools: ["find_jobs", "list_trucks"] } },
        toolSearch: { always: ["find_jobs"] },
      },
    });

    await client({ server, agentId: "ops" }).sendMessage({ threadId: "t-1", content: "hi" });

    // The recipe's unlisted tool is deferred; tools the agent attaches itself stay offered.
    const offered = (calls[0]!.tools ?? []).map((t) => t.name);
    expect(offered).toContain("find_jobs");
    expect(offered).toContain("_search_tools");
    expect(offered).not.toContain("list_trucks");
  });
});

describe("chat client — streamed turns", () => {
  it("streams a tool-calling turn as typed events with ids", async () => {
    const { server, ran } = await bootToolAgent({ requireApproval: false });
    const stream = client({ server, agentId: "orders" }).streamMessage({
      threadId: "t-1",
      content: "check o-1",
    });
    const events = await collect(stream);
    expect(typesOf(events)).toEqual([
      "turn-start",
      "tool-call",
      "tool-result",
      "text-delta",
      "usage",
      "done",
    ]);
    expect(events[0]).toMatchObject({ type: "turn-start", threadId: "t-1", isNew: true });
    expect(events[1]).toMatchObject({
      type: "tool-call",
      toolCallId: "call-1",
      toolName: "lookup",
      input: { orderId: "o-1" },
    });
    expect(events[2]).toMatchObject({
      type: "tool-result",
      toolCallId: "call-1",
      toolName: "lookup",
      content: JSON.stringify({ orderId: "o-1", status: "shipped" }),
      failed: false,
    });
    const done = events.at(-1)!;
    expect(done).toMatchObject({ type: "done", finishReason: "stop" });
    expect(events.at(-2)).toMatchObject({
      type: "usage",
      usage: { inputTokens: 7, outputTokens: 5 },
    });
    expect(stream.turnId).toBeTruthy();
    expect(events.every((e) => e.eventId?.startsWith(`${stream.turnId}:`))).toBe(true);
    expect(stream.lastEventId).toBe(done.eventId);
    expect(ran()).toBe(1);
  });

  it("tells the client what a tool call changed", async () => {
    const { server } = await bootToolAgent({ requireApproval: false, affects: ["orders"] });
    const events = await collect(
      client({ server, agentId: "orders" }).streamMessage({
        threadId: "t-1",
        content: "check o-1",
      }),
    );
    expect(events.find((e) => e.type === "tool-result")).toMatchObject({
      toolCallId: "call-1",
      affects: ["orders"],
    });
  });

  it("tells the client what to do on screen after a tool call", async () => {
    const { server } = await bootToolAgent({
      requireApproval: false,
      clientEffects: [{ type: "navigate", to: "/orders/o-1" }],
    });
    const events = await collect(
      client({ server, agentId: "orders" }).streamMessage({
        threadId: "t-1",
        content: "check o-1",
      }),
    );
    expect(events.find((e) => e.type === "tool-result")).toMatchObject({
      toolCallId: "call-1",
      effects: [{ type: "navigate", to: "/orders/o-1" }],
    });
  });

  it("suspends on an approval, refuses new messages, and resumes on the decision", async () => {
    const { server, ran } = await bootToolAgent({ requireApproval: true });
    const chat = client({ server, agentId: "orders" });
    const first = await collect(chat.streamMessage({ threadId: "t-1", content: "check o-1" }));
    // A gated call is announced as the approval it waits for.
    expect(typesOf(first)).toEqual(["turn-start", "approval-required", "suspended"]);
    expect(first[1]).toMatchObject({
      toolCallId: "call-1",
      toolName: "lookup",
      input: { orderId: "o-1" },
    });
    expect(first.at(-1)).toMatchObject({
      type: "suspended",
      approvals: [{ toolCallId: "call-1", toolName: "lookup" }],
    });
    expect(ran()).toBe(0);
    expect(await chat.listApprovals({ threadId: "t-1" })).toEqual([
      expect.objectContaining({ toolCallId: "call-1", toolName: "lookup" }),
    ]);
    expect((await chat.getThread({ threadId: "t-1" })).approvals).toHaveLength(1);

    const blocked = await chat
      .sendMessage({ threadId: "t-1", content: "hello?" })
      .catch((e: unknown) => e);
    expect(blocked).toBeInstanceOf(ZoryaApprovalPendingError);
    expect(blocked).toMatchObject({ status: 409, code: "approval_pending" });

    const resumed = await collect(
      chat.decideApproval({ threadId: "t-1", toolCallId: "call-1", approved: true }),
    );
    expect(typesOf(resumed)).toContain("tool-result");
    expect(resumed.at(-1)).toMatchObject({ type: "done", finishReason: "stop" });
    expect(ran()).toBe(1);
    expect(await chat.listApprovals({ threadId: "t-1" })).toEqual([]);
  });

  it("decides an approval without reading the resumed stream", async () => {
    const { server, ran } = await bootToolAgent({ requireApproval: true });
    const chat = client({ server, agentId: "orders" });
    const result = await chat.sendMessage({ threadId: "t-1", content: "check o-1" });
    expect(result).toMatchObject({
      kind: "suspended",
      approvals: [expect.objectContaining({ toolCallId: "call-1" })],
    });
    const { turnId } = await chat.approve({
      threadId: "t-1",
      toolCallId: "call-1",
      approved: false,
    });
    expect(turnId).toBeTruthy();
    for (let i = 0; i < 2_000 && (await chat.listApprovals({ threadId: "t-1" })).length > 0; i++) {
      await new Promise((r) => setTimeout(r, 0));
    }
    expect(await chat.listApprovals({ threadId: "t-1" })).toEqual([]);
    expect(ran()).toBe(0);
  });

  it("cancels a running turn", async () => {
    const gated = gatedLlm(["partial", " never"]);
    const { server } = await bootAgents({ llm: gated.llm, turnGate: true });
    const chat = client({ server });
    const stream = chat.streamMessage({ threadId: "t-1", content: "hi" });
    const iterator = stream[Symbol.asyncIterator]();
    expect((await iterator.next()).value).toMatchObject({ type: "turn-start" });
    expect((await iterator.next()).value).toMatchObject({ type: "text-delta", delta: "partial" });

    expect(await chat.cancelTurn({ threadId: "t-1" })).toMatchObject({
      turnId: stream.turnId,
      cancelled: true,
    });
    const rest: ChatTurnEvent[] = [];
    for (let next = await iterator.next(); !next.done; next = await iterator.next())
      rest.push(next.value);
    expect(rest.at(-1)).toMatchObject({ type: "done", finishReason: "cancelled" });

    const again = await chat.cancelTurn({ threadId: "t-1" }).catch((e: unknown) => e);
    expect(again).toMatchObject({ status: 404, code: "turn_not_running" });
  });
});

describe("chat client — reconnect", () => {
  it("reattaches after a dropped stream from the last event id, without repeating events", async () => {
    const gated = gatedLlm(["Hello", " world"]);
    const { server } = await bootAgents({ llm: gated.llm });
    const clock = FakeWallClock.create(0);
    const requests: Array<{ method: string; lastEventId: string | null }> = [];
    const fetchImpl: ChatFetch = async (input, init) => {
      const request = new Request(input, init);
      requests.push({ method: request.method, lastEventId: request.headers.get("last-event-id") });
      const res = await server.handle(request);
      // The first connection drops after the turn's first two frames.
      return requests.length === 1 ? truncated({ res, frames: 2 }) : res;
    };
    const stream = client({ server, fetch: fetchImpl, clock }).streamMessage({
      threadId: "t-1",
      content: "hi",
    });
    const collected = collect(stream);

    // The client waits out its backoff on the clock before reattaching.
    for (let i = 0; i < 2_000 && clock.pendingCount() === 0; i++)
      await new Promise((r) => setTimeout(r, 0));
    expect(clock.pendingCount()).toBe(1);
    clock.advance(500);
    gated.release();

    const events = await collected;
    expect(typesOf(events)).toEqual(["turn-start", "text-delta", "text-delta", "usage", "done"]);
    const deltas = events.flatMap((e) => (e.type === "text-delta" ? [e.delta] : []));
    expect(deltas.join("")).toBe("Hello world");
    // One event per frame (`usage` and `done` share the finish frame's id).
    const ids = events.filter((e) => e.type !== "usage").map((e) => e.eventId);
    expect(new Set(ids).size).toBe(ids.length);
    expect(requests).toEqual([
      { method: "POST", lastEventId: null },
      { method: "GET", lastEventId: `${stream.turnId}:1` },
    ]);
  });

  it("resumes a turn from an event id a previous page kept", async () => {
    const { server } = await bootAgents({ reply: () => "Hello there" });
    const chat = client({ server });
    const first = await collect(chat.streamMessage({ threadId: "t-1", content: "hi" }));
    const afterStart = first[0]!.eventId!;
    const tail = await collect(chat.resumeTurn({ threadId: "t-1", lastEventId: afterStart }));
    expect(tail.map((e) => e.eventId)).toEqual(first.slice(1).map((e) => e.eventId));
    expect(tail.at(-1)).toMatchObject({ type: "done", text: "Hello there" });
  });

  it("gives up with connection_lost once the retries run out", async () => {
    const { server } = await bootAgents({ reply: () => "ok" });
    const clock = FakeWallClock.create(0);
    let calls = 0;
    const fetchImpl: ChatFetch = async (input, init) => {
      calls++;
      if (calls > 1) throw new TypeError("network down");
      return truncated({ res: await server.handle(new Request(input, init)), frames: 1 });
    };
    const chat = new ZoryaChatClient({
      url: BASE,
      agentId: "support",
      namespaceId: "ns",
      resourceId: "alice",
      fetch: fetchImpl,
      clock,
      reconnect: { maxAttempts: 2, initialDelayMs: 100 },
    });
    const collected = collect(chat.streamMessage({ threadId: "t-1", content: "hi" }));
    for (let i = 0; i < 4_000 && calls < 3; i++) {
      if (clock.pendingCount() > 0) clock.advance(1_000);
      await new Promise((r) => setTimeout(r, 0));
    }
    const events = await collected;
    expect(typesOf(events)).toEqual(["turn-start", "error"]);
    expect(events.at(-1)).toMatchObject({ type: "error", error: "connection_lost" });
    expect(calls).toBe(3);
  });
});

describe("chat client — blobs", () => {
  const png = new Uint8Array([0x89, 0x50, 0x4e, 0x47, 0x0d, 0x0a, 0x1a, 0x0a, 4, 5, 6]);

  it("uploads bytes, sends them as an image part and reads them back", async () => {
    let seen: unknown;
    const { server } = await bootAgents({
      blobs: new InMemoryBlobStore(),
      llm: {
        chat: async ({ messages }) => {
          seen = messages.findLast((m) => m.role === "user")?.content;
          return { content: "a picture", finishReason: "stop" };
        },
      },
    });
    const chat = client({ server });
    const info = await chat.uploadBlob({ data: png, mediaType: "image/png" });
    expect(info).toMatchObject({ mediaType: "image/png", size: png.byteLength });

    // Every accepted body type stores the same bytes under the same ref.
    const fromBuffer = await chat.uploadBlob({ data: png.slice().buffer, mediaType: "image/png" });
    const fromBlob = await chat.uploadBlob({
      data: new Blob([png], { type: "image/png" }),
      mediaType: "image/png",
    });
    expect(fromBuffer.ref).toBe(info.ref);
    expect(fromBlob.ref).toBe(info.ref);

    const result = await chat.sendMessage({
      threadId: "t-1",
      content: [{ type: "text", text: "what is this?" }, imagePart({ blob: info })],
    });
    expect(result).toMatchObject({ kind: "completed", text: "a picture" });
    expect(seen).toEqual([
      { type: "text", text: "what is this?" },
      {
        type: "image",
        source: {
          type: "base64",
          mediaType: "image/png",
          data: Buffer.from(png).toString("base64"),
        },
      },
    ]);

    const blob = await chat.fetchBlob({ ref: info.ref });
    expect(blob.type).toBe("image/png");
    expect(new Uint8Array(await blob.arrayBuffer())).toEqual(png);
    expect(chat.blobUrl(info.ref)).toBe(`${BASE}/api/blobs/${info.ref}?namespaceId=ns`);
  });

  it("raises typed errors for a missing blob and a server without a store", async () => {
    const withStore = await bootAgents({ blobs: new InMemoryBlobStore() });
    const missing = await client({ server: withStore.server })
      .fetchBlob({ ref: `sha256-${"0".repeat(64)}` })
      .catch((err: unknown) => err);
    expect(missing).toBeInstanceOf(ZoryaChatError);
    expect(missing).toMatchObject({ status: 404, code: "blob_not_found" });

    const without = await bootAgents();
    const refused = await client({ server: without.server })
      .uploadBlob({ data: png, mediaType: "image/png" })
      .catch((err: unknown) => err);
    expect(refused).toBeInstanceOf(ZoryaChatError);
    expect(refused).toMatchObject({ status: 404 });
  });
});
