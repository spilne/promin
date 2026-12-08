import { describe, expect, it } from "bun:test";
import { OutboundRequestError, createOutboundFetch } from "../../outbound/outbound-fetch.ts";
import {
  RemoteAgent,
  RemoteThreadSuspendedError,
  RemoteTurnNotRunningError,
} from "../remote-agent.ts";
import { resolveRemoteAgent } from "../resolve-remote-agent.ts";
import type { RegisteredAgent } from "../types.ts";

function remoteRecipe(endpoint: string): RegisteredAgent {
  return {
    id: "peer",
    backend: { type: "remote", endpoint, remoteAgentId: "peer" },
  } as unknown as RegisteredAgent;
}

/** Bounded wait on event-loop turns. */
async function until(cond: () => boolean): Promise<void> {
  for (let i = 0; i < 2_000; i++) {
    if (cond()) return;
    await new Promise((r) => setTimeout(r, 0));
  }
  throw new Error("condition never held");
}

async function collect<T>(stream: AsyncIterable<T>): Promise<T[]> {
  const values: T[] = [];
  for await (const value of stream) values.push(value);
  return values;
}

/**
 * A peer whose thread stream stays open (naming its turn `turn-9`) until
 * the client aborts, and whose cancel route answers `cancelStatus`.
 */
function fakePeer(opts: { timeoutMs?: number; cancelStatus?: number } = {}) {
  const seen: Array<{ url: string; body: unknown }> = [];
  let aborted = false;
  const recipe = {
    id: "peer",
    backend: {
      type: "remote",
      endpoint: "https://peer.example",
      remoteAgentId: "peer",
      ...(opts.timeoutMs !== undefined && { timeoutMs: opts.timeoutMs }),
    },
  } as unknown as RegisteredAgent;
  const agent = resolveRemoteAgent({
    agent: recipe,
    fetch: async (url, init) => {
      seen.push({ url, body: JSON.parse(String(init?.body ?? "null")) });
      if (url.endsWith("/cancel")) {
        return Response.json({}, { status: opts.cancelStatus ?? 200 });
      }
      const signal = init?.signal;
      const body = new ReadableStream<Uint8Array>({
        start(controller) {
          signal?.addEventListener("abort", () => {
            aborted = true;
            controller.error(signal.reason);
          });
        },
      });
      return new Response(body, {
        headers: { "content-type": "text/event-stream", "x-turn-id": "turn-9" },
      });
    },
  });
  return { agent, seen, streamAborted: () => aborted };
}

describe("resolveRemoteAgent", () => {
  it("forwards one-shot run ids and thread turn keys as Idempotency-Key", async () => {
    const seen: Array<{ url: string; key: string | null }> = [];
    const agent = new RemoteAgent({
      endpoint: "https://peer.example",
      remoteAgentId: "peer",
      fetch: async (url, init) => {
        seen.push({ url, key: new Headers(init.headers).get("idempotency-key") });
        if (url.endsWith("/stream")) {
          return new Response(
            'event: finish\ndata: {"text":"ok","finishReason":"stop","usage":{"inputTokens":0,"outputTokens":0}}\n\n',
          );
        }
        return Response.json({
          text: "ok",
          finishReason: "stop",
          usage: { inputTokens: 0, outputTokens: 0 },
        });
      },
    });
    await agent.invoke({ task: "a" }, { runId: "run-1" });
    await agent.stream({ task: "b" }, { runId: "run-2" }).text;
    const thread = await agent.thread("t1");
    await thread.send({ task: "c" }, { turnKey: "turn-1" });
    await thread.stream({ task: "d" }, { turnKey: "turn-2" }).text;

    expect(seen.map(({ key }) => key)).toEqual(["run-1", "run-2", "turn-1", "turn-2"]);
  });

  it("reports a 202 send as a typed suspension and proxies pending approvals", async () => {
    const approval = {
      toolCallId: "call-1",
      toolName: "shell",
      input: { cmd: "pwd" },
      elevated: true,
      requestedAt: 10,
      expiresAt: null,
      status: "pending" as const,
    };
    const agent = new RemoteAgent({
      endpoint: "https://peer.example",
      remoteAgentId: "peer",
      fetch: async (url) =>
        url.endsWith("/approvals?namespaceId=acme&resourceId=user-1")
          ? Response.json({ approvals: [approval] })
          : Response.json(
              { threadId: "t1", suspended: true, approvals: [approval] },
              { status: 202 },
            ),
    }).withScope({ namespaceId: "acme", resourceId: "user-1" });
    const thread = await agent.thread("t1");

    const error = await thread.send({ task: "do it" }).then(
      () => undefined,
      (cause: unknown) => cause,
    );
    expect(error).toBeInstanceOf(RemoteThreadSuspendedError);
    expect((error as RemoteThreadSuspendedError).approvals).toEqual([approval]);
    expect(await thread.pendingApprovals?.()).toEqual([
      expect.objectContaining({
        namespaceId: "acme",
        resourceId: "user-1",
        threadId: "t1",
        agentId: "peer",
        ...approval,
      }),
    ]);
  });

  it("does not turn a failed remote message read into an empty history", async () => {
    const agent = new RemoteAgent({
      endpoint: "https://peer.example",
      remoteAgentId: "peer",
      fetch: async () => new Response("wrong node", { status: 503 }),
    });
    const thread = await agent.thread("t1");
    await expect(thread.messages()).rejects.toThrow(
      "RemoteAgentThread.messages failed: 503 wrong node",
    );
  });

  it("sends every call through the injected transport", async () => {
    const seen: string[] = [];
    const agent = resolveRemoteAgent({
      agent: remoteRecipe("https://peer.example/"),
      fetch: async (url) => {
        seen.push(url);
        return Response.json({ text: "hi", steps: [], usage: {}, finishReason: "stop" });
      },
    });
    await agent.invoke({ task: "hello" });
    expect(seen).toEqual(["https://peer.example/api/agents/peer/invoke"]);
  });

  it("immediate thread cancel uses an already-resolving turn id, then closes", async () => {
    const peer = fakePeer();
    const thread = await peer.agent.thread("t1");
    const out = thread.stream({ task: "hello" });
    const events = collect(out.fullStream);
    await out.cancel();
    await until(() => peer.seen.length === 2);
    expect(peer.seen).toEqual([
      { url: "https://peer.example/api/agents/peer/threads/t1/stream", body: { task: "hello" } },
      { url: "https://peer.example/api/agents/peer/threads/t1/cancel", body: { turnId: "turn-9" } },
    ]);
    expect(peer.streamAborted()).toBe(true);
    expect(await out.text).toBe("");
    expect(await out.finishReason).toBe("cancelled");
    expect(await out.usage).toEqual({ inputTokens: 0, outputTokens: 0 });
    expect((await events).at(-1)).toMatchObject({ type: "finish", reason: "cancelled" });
  });

  it("the caller's signal cancels the remote turn, not just the connection", async () => {
    const peer = fakePeer();
    const thread = await peer.agent.thread("t1");
    const abort = new AbortController();
    const out = thread.stream({ task: "hello" }, { signal: abort.signal });
    await until(() => peer.seen.length === 1);
    abort.abort();
    await until(() => peer.seen.length === 2);
    expect(peer.seen[1]).toEqual({
      url: "https://peer.example/api/agents/peer/threads/t1/cancel",
      body: { turnId: "turn-9" },
    });
    await until(() => peer.streamAborted());
    expect(await out.text).toBe("");
    expect(await out.finishReason).toBe("cancelled");
    expect(await out.usage).toEqual({ inputTokens: 0, outputTokens: 0 });
  });

  it("the call timeout cancels the remote turn", async () => {
    const peer = fakePeer({ timeoutMs: 1 });
    const thread = await peer.agent.thread("t1");
    const out = thread.stream({ task: "hello" });
    await until(() => peer.seen.length === 2);
    expect(peer.seen[1]!.url).toBe("https://peer.example/api/agents/peer/threads/t1/cancel");
    expect(await out.text).toBe("");
    expect(await out.finishReason).toBe("cancelled");
    expect(await out.usage).toEqual({ inputTokens: 0, outputTokens: 0 });
  });

  it("cancel() settles locally and reports when the remote cancel is refused or already ended", async () => {
    const refused = fakePeer({ cancelStatus: 500 });
    const out = (await refused.agent.thread("t1")).stream({ task: "hello" });
    await expect(out.cancel()).rejects.toThrow("RemoteAgent cancel failed: 500");
    expect(refused.streamAborted()).toBe(true);
    expect(await out.text).toBe("");
    expect(await out.finishReason).toBe("cancelled");

    const ended = fakePeer({ cancelStatus: 404 });
    const out2 = (await ended.agent.thread("t1")).stream({ task: "hello" });
    const error = await out2.cancel().then(
      () => undefined,
      (cause: unknown) => cause,
    );
    expect(error).toBeInstanceOf(RemoteTurnNotRunningError);
    expect(await out2.text).toBe("");
    expect(await out2.finishReason).toBe("cancelled");
  });

  it("refuses an endpoint that re-resolves to a private address under an outbound policy", async () => {
    const agent = resolveRemoteAgent({
      agent: remoteRecipe("https://peer.example"),
      fetch: createOutboundFetch({ policy: { resolveHost: async () => ["169.254.169.254"] } }),
    });
    const err = await agent.invoke({ task: "hello" }).then(
      () => undefined,
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(OutboundRequestError);
  });
});
