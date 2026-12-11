// ---------------------------------------------------------------------------
// GET /api/runs/:id/agent-stream — SSE feed of an agent run's events.
//
// Two sources, merged:
//   - live, through AgentStreamHub: the hub asks the connected workers
//     whether they host the run, and the one that does forwards its
//     events over the worker WebSocket
//   - persisted: a worker driving an agent run (`ZoryaWorker.agentBus`)
//     appends its non-transient events to the run's `AGENT_EVENTS_STREAM`
//
// On connect the client is replayed the persisted events (after its
// `Last-Event-ID`, when it reconnects), then gets the live ones. Events
// carry an id, `<epoch>.<seq>` (see `@promin/agent`'s agent-run-events),
// that orders them across drives of the run — a resume, another worker
// taking it over — and each is sent once: one older than the last sent is
// dropped. The persisted events are read again every `pollMs` while the
// client is connected: they carry the run when no worker on this instance
// hosts it (it runs on a worker attached to another instance, is between
// drives, was taken over, or the worker has not registered its stream
// yet). Once the run has ended and nothing new is left, the client gets
// `end` and the stream closes.
//
// Wire format (`text/event-stream`):
//   event: agent-event
//   id: 1765400000000.12
//   data: {"type":"tool.start","turn":0,...}
//
// Other events: `ready` first, `hosted` / `no-host` from the hub, `end`,
// and `overflow`. Payloads a worker streams without an id (a stream
// registered with `registerStream` directly) pass through live as
// `agent-event`, without an `id` line.
//
// Each client's unsent bytes are bounded (MAX_SSE_QUEUE_BYTES). A client
// that reads slower than the run emits — a stalled tab, a slow link —
// gets a final `overflow` event and its stream ends, rather than the
// server buffering for it without limit; it reconnects with its
// `Last-Event-ID` and is replayed what was persisted since.
// ---------------------------------------------------------------------------

import {
  AGENT_EVENTS_STREAM,
  agentEventsOfBatch,
  asSequencedAgentEvent,
  compareAgentEventIds,
  formatAgentEventId,
  parseAgentEventId,
  type SequencedAgentEvent,
} from "@promin/agent";
import {
  isTerminalWorkflowStatus,
  SystemWallClock,
  type TimerHandle,
  type WallClock,
  type WorkflowStorage,
} from "@promin/workflow";
import type { AgentStreamHub } from "../services/agent-stream-hub.ts";

/** Unsent bytes one SSE client may have queued before its stream is cut. */
export const MAX_SSE_QUEUE_BYTES = 1024 * 1024;
/** How often persisted events are read while no worker here hosts the run (ms). */
export const DEFAULT_AGENT_STREAM_POLL_MS = 1_000;
/** Empty polls between checks of whether the run has ended. */
const STATUS_CHECK_POLLS = 5;
/** Persisted chunks read per call. */
const READ_PAGE = 500;

export interface AgentStreamDeps {
  readonly hub: AgentStreamHub;
  /** Where workers persist agent runs' events. Without it, the feed is live only. */
  readonly storage?: Pick<WorkflowStorage, "readStreamChunks" | "loadWorkflowStatus">;
  readonly clock?: WallClock;
  readonly maxQueueBytes?: number;
  readonly pollMs?: number;
}

type Id = Pick<SequencedAgentEvent, "epoch" | "seq">;

export function streamAgentEvents(deps: AgentStreamDeps) {
  const { hub, storage } = deps;
  const clock = deps.clock ?? SystemWallClock;
  const maxQueueBytes = deps.maxQueueBytes ?? MAX_SSE_QUEUE_BYTES;
  const pollMs = Math.max(1, deps.pollMs ?? DEFAULT_AGENT_STREAM_POLL_MS);
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const workflowId = params.id;
    if (!workflowId) {
      return new Response("missing_id", { status: 400 });
    }

    // Shared by start + cancel so the hub and the poll stop when the
    // browser disconnects.
    let unsubscribe: (() => void) | undefined;
    let pollTimer: TimerHandle | undefined;
    let ended = false;
    /** End the feed; `leaveHub` unless the hub itself closed it. */
    const stop = (params: { leaveHub: boolean }) => {
      ended = true;
      if (params.leaveHub) unsubscribe?.();
      pollTimer?.clear();
      pollTimer = undefined;
    };
    const stream = new ReadableStream<Uint8Array>(
      {
        start(controller) {
          const enc = new TextEncoder();
          const frame = (event: { type: string; data: unknown; id?: string }) =>
            enc.encode(
              `event: ${event.type}\n${event.id !== undefined ? `id: ${event.id}\n` : ""}` +
                `data: ${JSON.stringify(event.data)}\n\n`,
            );
          let closed = false;
          const close = (params: { leaveHub: boolean } = { leaveHub: true }) => {
            if (closed) return;
            closed = true;
            stop(params);
            try {
              controller.close();
            } catch {
              // Already closed.
            }
          };
          const push = (event: { type: string; data: unknown; id?: string }) => {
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
              return;
            }
            try {
              controller.enqueue(bytes);
            } catch {
              // Controller already closed — best-effort.
            }
          };

          // The last event sent: anything not after it is a repeat.
          let last: Id | undefined = parseAgentEventId(req.headers.get("last-event-id"));
          const send = (event: SequencedAgentEvent) => {
            if (last !== undefined && compareAgentEventIds(event, last) <= 0) return;
            last = event;
            push({ type: "agent-event", data: event.event, id: formatAgentEventId(event) });
          };

          // Persisted events are read in chunk order; live events that
          // arrive meanwhile wait, so the replay goes out first.
          let cursor: number | undefined;
          let reading: Promise<boolean> | undefined;
          let held: SequencedAgentEvent[] | undefined;
          /** Send what was persisted since the last read; true when there was any. */
          const catchUp = (): Promise<boolean> => {
            if (!storage) return Promise.resolve(false);
            reading ??= (async () => {
              held ??= [];
              let found = false;
              try {
                for (;;) {
                  const chunks = await storage.readStreamChunks({
                    workflowId,
                    streamId: AGENT_EVENTS_STREAM,
                    ...(cursor !== undefined && { since: cursor }),
                    limit: READ_PAGE,
                  });
                  if (ended) return found;
                  const events = chunks.flatMap((c) => agentEventsOfBatch(c.payload));
                  events.sort(compareAgentEventIds);
                  for (const event of events) send(event);
                  if (chunks.length > 0) {
                    cursor = chunks[chunks.length - 1]!.chunkIndex;
                    found = true;
                  }
                  if (chunks.length < READ_PAGE) break;
                }
              } catch {
                // Storage hiccup: the next read tries again.
              } finally {
                const live = held ?? [];
                held = undefined;
                reading = undefined;
                for (const event of live) send(event);
              }
              return found;
            })();
            return reading;
          };

          // Read what workers persist every `pollMs`, live host or not:
          // it fills whatever the live feed misses (a host that left, a
          // drive that ended, a takeover by a worker attached elsewhere).
          // With nothing new, the run's status is checked now and then;
          // once it has ended and its last events are read, the feed ends.
          let statusCheckedAt = Number.NEGATIVE_INFINITY;
          const tick = async (): Promise<void> => {
            if (!storage || (await catchUp()) || ended) return;
            const now = clock.currentTimeMs();
            if (now - statusCheckedAt < pollMs * STATUS_CHECK_POLLS) return;
            statusCheckedAt = now;
            const status = (await storage.loadWorkflowStatus(workflowId).catch(() => null))?.status;
            if (status === undefined || !isTerminalWorkflowStatus(status)) return;
            // Nothing persisted after the status read: no event will come.
            if (!(await catchUp()) && !ended) {
              push({ type: "end", data: { workflowId, status } });
              close();
            }
          };
          const schedulePoll = () => {
            if (ended || !storage) return;
            pollTimer = clock.setTimeout(() => {
              void tick().finally(schedulePoll);
            }, pollMs);
          };

          // A hello at once, so proxies don't buffer the headers waiting
          // for the first real event.
          push({ type: "ready", data: { workflowId } });

          unsubscribe = hub.subscribe({
            workflowId,
            sink: {
              push: (event) => {
                if (event.type === "agent-event") {
                  const sequenced = asSequencedAgentEvent(event.data);
                  if (!sequenced) push(event);
                  else if (held) held.push(sequenced);
                  else send(sequenced);
                  return;
                }
                // What was persisted before the host's live events began.
                if (event.type === "hosted") void catchUp();
                push(event);
              },
              close: () => close({ leaveHub: false }),
            },
          });
          // Cut before subscribe returned (a host decision too large to queue).
          if (ended) unsubscribe();
          else {
            void catchUp();
            schedulePoll();
          }
        },
        cancel() {
          stop({ leaveHub: true });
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
