import { describe, expect, it } from "bun:test";
import { chatEventsOf } from "../zorya-chat-client.ts";
import { parseSseFrame, readSseMessages, type SseMessage } from "../sse.ts";

/** A body that delivers `chunks` as separate reads. */
function bodyOf(chunks: ReadonlyArray<string>): ReadableStream<Uint8Array> {
  const encoder = new TextEncoder();
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(encoder.encode(chunk));
      controller.close();
    },
  });
}

async function messagesOf(chunks: ReadonlyArray<string>): Promise<SseMessage[]> {
  const out: SseMessage[] = [];
  for await (const message of readSseMessages(bodyOf(chunks))) out.push(message);
  return out;
}

describe("readSseMessages", () => {
  it("reassembles frames split across reads and skips comments", async () => {
    expect(
      await messagesOf([
        ": heartbeat\n\nid: t:0\nevent: th",
        'read\ndata: {"threadId":"t1"}\n',
        '\nid: t:1\ndata: {"delta":"Hi"}\n\n',
      ]),
    ).toEqual([
      { event: "thread", data: '{"threadId":"t1"}', id: "t:0" },
      { event: null, data: '{"delta":"Hi"}', id: "t:1" },
    ]);
  });

  it("treats CRLF line ends like LF, also when a read ends between CR and LF", async () => {
    expect(await messagesOf(["data: a\r", "\n\r\ndata: b\r\n\r\n"])).toEqual([
      { event: null, data: "a", id: null },
      { event: null, data: "b", id: null },
    ]);
  });

  it("joins multi-line data with newlines", () => {
    expect(parseSseFrame("data: one\ndata: two")).toEqual({
      event: null,
      data: "one\ntwo",
      id: null,
    });
    expect(parseSseFrame(": only a comment")).toBeNull();
  });
});

describe("chatEventsOf", () => {
  it("maps a finish frame to usage then done", () => {
    const usage = { inputTokens: 3, outputTokens: 4 };
    expect(
      chatEventsOf({
        event: "finish",
        id: "t:5",
        data: JSON.stringify({ threadId: "t1", text: "Hi", finishReason: "stop", usage }),
      }),
    ).toEqual([
      { eventId: "t:5", type: "usage", usage },
      { eventId: "t:5", type: "done", text: "Hi", finishReason: "stop", usage },
    ]);
  });

  it("numbers text deltas by their event id and ignores unknown frames", () => {
    expect(chatEventsOf({ event: null, id: "turn-1:7", data: '{"delta":"x"}' })).toEqual([
      { eventId: "turn-1:7", type: "text-delta", delta: "x", seq: 7 },
    ]);
    expect(chatEventsOf({ event: "step-end", id: "turn-1:8", data: "{}" })).toEqual([]);
    expect(chatEventsOf({ event: "error", id: null, data: '{"error":"slow_consumer"}' })).toEqual([
      { type: "error", error: "slow_consumer" },
    ]);
  });
});
