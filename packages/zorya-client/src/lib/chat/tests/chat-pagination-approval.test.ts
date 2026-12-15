import { describe, expect, it } from "bun:test";
import { ZoryaChatClient, type ChatFetch } from "../zorya-chat-client.ts";

function client(fetch: ChatFetch): ZoryaChatClient {
  return new ZoryaChatClient({
    url: "http://chat.test",
    agentId: "agent",
    namespaceId: "tenant",
    fetch,
  });
}

const messages = (count: number) =>
  Array.from({ length: count }, (_, index) => ({ role: "user", content: String(index + 1) }));

describe("ZoryaChatClient message pagination", () => {
  it("uses the server default limit when omitted and reports the next sequence", async () => {
    let requested: URL | undefined;
    const chat = client(async (input) => {
      requested = new URL(String(input));
      return Response.json({ threadId: "thread", messages: messages(500) });
    });

    const page = await chat.listMessages({ threadId: "thread", fromSeq: 1 });

    expect(requested?.searchParams.get("limit")).toBe("500");
    expect(page.nextFromSeq).toBe(501);
  });

  it("clamps oversized limits to the server maximum for continuation", async () => {
    let requested: URL | undefined;
    const chat = client(async (input) => {
      requested = new URL(String(input));
      return Response.json({ threadId: "thread", messages: messages(1_000) });
    });

    const page = await chat.listMessages({ threadId: "thread", limit: 1_200, fromSeq: 1 });

    expect(requested?.searchParams.get("limit")).toBe("1000");
    expect(page.nextFromSeq).toBe(1_001);
  });
});

describe("ZoryaChatClient approval submission", () => {
  it("submits the lazy decision stream once iteration starts", async () => {
    let posts = 0;
    const chat = client(async (_input, init) => {
      if (init?.method === "POST") posts++;
      return new Response(
        new ReadableStream<Uint8Array>({ start: (controller) => controller.close() }),
        {
          headers: { "content-type": "text/event-stream" },
        },
      );
    });

    const stream = chat.decideApproval({ threadId: "thread", toolCallId: "call", approved: true });
    expect(posts).toBe(0);
    for await (const _event of stream) {
      /* empty resumed stream */
    }
    expect(posts).toBe(1);
  });

  it("submits immediately through approve() without consuming a stream", async () => {
    let posts = 0;
    const chat = client(async (_input, init) => {
      if (init?.method === "POST") posts++;
      return new Response(null, {
        headers: { "content-type": "text/event-stream", "x-turn-id": "turn-1" },
      });
    });

    const result = await chat.approve({ threadId: "thread", toolCallId: "call", approved: true });
    expect(posts).toBe(1);
    expect(result.turnId).toBe("turn-1");
  });
});
