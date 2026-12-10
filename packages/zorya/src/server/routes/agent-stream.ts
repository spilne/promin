// ---------------------------------------------------------------------------
// GET /api/runs/:id/agent-stream — SSE feed for live agent events.
//
// Routes through AgentStreamHub: subscribe an SSE sink for the workflowId,
// the hub broadcasts a stream-start command over the worker WS, the
// hosting worker begins forwarding SessionEvents which fan out to every
// connected SSE client.
//
// Wire format follows the standard `text/event-stream`:
//   event: agent-event
//   data: {"type":"token.delta","turn":0,"delta":"Hello"}
//
// The browser uses fetch+ReadableStream parsing to consume custom event
// types alongside the auth header.
//
// Each client's unsent bytes are bounded (MAX_SSE_QUEUE_BYTES). A client
// that reads slower than the run emits — a stalled tab, a slow link —
// gets a final `overflow` event and its stream ends, rather than the
// server buffering for it without limit; the client reconnects (and
// reloads state it missed from the run's history).
// ---------------------------------------------------------------------------

import type { AgentStreamHub } from "../services/agent-stream-hub.ts";

/** Unsent bytes one SSE client may have queued before its stream is cut. */
export const MAX_SSE_QUEUE_BYTES = 1024 * 1024;

export function streamAgentEvents(hub: AgentStreamHub, options: { maxQueueBytes?: number } = {}) {
  const maxQueueBytes = options.maxQueueBytes ?? MAX_SSE_QUEUE_BYTES;
  return async (_req: Request, params: Record<string, string>): Promise<Response> => {
    const workflowId = params.id;
    if (!workflowId) {
      return new Response("missing_id", { status: 400 });
    }

    // Capture unsubscribe in a closure shared by start + cancel so the
    // hub can clean up when the browser disconnects.
    let unsubscribe: (() => void) | undefined;
    let ended = false;
    const stream = new ReadableStream<Uint8Array>(
      {
        start(controller) {
          const enc = new TextEncoder();
          const frame = (event: { type: string; data: unknown }) =>
            enc.encode(`event: ${event.type}\ndata: ${JSON.stringify(event.data)}\n\n`);
          const close = () => {
            if (ended) return;
            ended = true;
            try {
              controller.close();
            } catch {
              // Already closed.
            }
          };
          const push = (event: { type: string; data: unknown }) => {
            if (ended) return;
            const bytes = frame(event);
            // desiredSize is the room left under the byte bound.
            if ((controller.desiredSize ?? 0) < bytes.byteLength) {
              try {
                controller.enqueue(frame({ type: "overflow", data: { workflowId } }));
              } catch {
                // Controller already closed.
              }
              close();
              unsubscribe?.();
              return;
            }
            try {
              controller.enqueue(bytes);
            } catch {
              // Controller already closed — best-effort.
            }
          };

          // Send a hello event immediately so proxies don't buffer the
          // headers waiting for the first real event.
          push({ type: "ready", data: { workflowId } });

          unsubscribe = hub.subscribe({ workflowId, sink: { push, close } });
          // Cut before subscribe returned (a host decision too large to queue).
          if (ended) unsubscribe();
        },
        cancel() {
          ended = true;
          unsubscribe?.();
        },
      },
      { highWaterMark: maxQueueBytes, size: (chunk) => chunk?.byteLength ?? 0 },
    );

    return new Response(stream, {
      headers: {
        "content-type": "text/event-stream",
        "cache-control": "no-cache, no-transform",
        connection: "keep-alive",
        // Disable Nginx / Cloud Run buffering so the dashboard sees
        // events as they happen.
        "x-accel-buffering": "no",
      },
    });
  };
}
