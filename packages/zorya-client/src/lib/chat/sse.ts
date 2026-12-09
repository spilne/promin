// ---------------------------------------------------------------------------
// Server-Sent Events over `fetch`: read a `text/event-stream` body frame by
// frame. `EventSource` cannot POST or send an `Authorization` header, so the
// chat client reads streams through `fetch` and this parser. Browser-safe:
// it uses only `ReadableStream` and `TextDecoder`.
// ---------------------------------------------------------------------------

/** One SSE message. */
export interface SseMessage {
  /** `event:` field; null when absent (a plain `data:` frame). */
  readonly event: string | null;
  /** `data:` lines joined with "\n". */
  readonly data: string;
  /** `id:` field, when the frame has one. */
  readonly id: string | null;
}

/** Parse one frame (the text between blank lines); null for comments and data-less frames. */
export function parseSseFrame(frame: string): SseMessage | null {
  let event: string | null = null;
  let id: string | null = null;
  const data: string[] = [];
  for (const line of frame.split("\n")) {
    if (line.startsWith(":")) continue;
    if (line.startsWith("event:")) event = line.slice(6).trim();
    else if (line.startsWith("id:")) id = line.slice(3).trim();
    else if (line.startsWith("data:")) data.push(line.slice(5).replace(/^ /, ""));
  }
  return data.length === 0 ? null : { event, data: data.join("\n"), id };
}

/** The messages of an event-stream body, in order, until it ends. */
export async function* readSseMessages(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<SseMessage, void, undefined> {
  const reader = body.getReader();
  const decoder = new TextDecoder();
  let buffer = "";
  // A chunk ending in "\r" may be half of a "\r\n": hold it for the next chunk.
  let pendingCr = false;
  try {
    for (;;) {
      const { value, done } = await reader.read();
      if (done) break;
      let text: string = (pendingCr ? "\r" : "") + decoder.decode(value, { stream: true });
      pendingCr = text.endsWith("\r");
      if (pendingCr) text = text.slice(0, -1);
      buffer += text.replace(/\r\n?/g, "\n");
      let sep: number;
      while ((sep = buffer.indexOf("\n\n")) !== -1) {
        const frame = buffer.slice(0, sep);
        buffer = buffer.slice(sep + 2);
        const message = parseSseFrame(frame);
        if (message) yield message;
      }
    }
  } finally {
    await reader.cancel().catch(() => {});
  }
}
