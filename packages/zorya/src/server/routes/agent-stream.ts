// GET /api/runs/:id/agent-stream — agent events over SSE.
//
// Runs that negotiated durable protocol v1 replay storage-assigned chunks
// from any replica. Older/manual producers stay on the process-local worker
// relay, so an upgrade does not silently replace a live legacy stream with
// an empty durable feed.

import {
  AGENT_STREAM_PROTOCOL_METADATA_KEY,
  AGENT_STREAM_PROTOCOL_VERSION,
  AGENT_STREAM_STATE_METADATA_KEY,
  WORKER_AGENT_EVENTS_STREAM,
  type DurableAgentEventBatch,
} from "@promin/agent";
import {
  SystemWallClock,
  type TimerHandle,
  type WallClock,
  type WorkflowStorage,
} from "@promin/workflow";
import type { AgentStreamHub } from "../services/agent-stream-hub.ts";

const DEFAULT_POLL_INTERVAL_MS = 500;
const DEFAULT_HEARTBEAT_MS = 15_000;
const PAGE_SIZE = 500;

export interface AgentStreamRouteDeps {
  readonly hub: AgentStreamHub;
  readonly storage: WorkflowStorage;
  readonly clock?: WallClock;
  readonly pollIntervalMs?: number;
}

export function streamAgentEvents(deps: AgentStreamRouteDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const workflowId = params.id;
    if (!workflowId) return new Response("missing_id", { status: 400 });
    const state = await deps.storage.loadWorkflow(workflowId);
    if (state?.metadata?.[AGENT_STREAM_PROTOCOL_METADATA_KEY] === AGENT_STREAM_PROTOCOL_VERSION) {
      return durableAgentEvents({ ...deps, req, workflowId });
    }
    return legacyAgentEvents(deps.hub, state?.namespace)(req, params);
  };
}

interface EventCursor {
  readonly chunkIndex: number;
  readonly eventIndex: number;
}

function durableAgentEvents(params: AgentStreamRouteDeps & { req: Request; workflowId: string }) {
  const { req, workflowId } = params;
  const clock = params.clock ?? SystemWallClock;
  const pollIntervalMs = params.pollIntervalMs ?? DEFAULT_POLL_INTERVAL_MS;
  const headerCursor = eventCursor(req.headers.get("last-event-id"), workflowId, true);
  const queryCursor = eventCursor(new URL(req.url).searchParams.get("from"), workflowId, false);
  let cursor = headerCursor ?? queryCursor ?? { chunkIndex: 0, eventIndex: 0 };
  const requestedCursor = cursor;
  let requestedCursorValidated = false;
  let chunkSince = cursor.chunkIndex > 0 ? cursor.chunkIndex - 1 : undefined;
  let closed = false;
  let heartbeat: TimerHandle | undefined;
  let waitTimer: TimerHandle | undefined;
  let wake: (() => void) | undefined;

  const stream = new ReadableStream<Uint8Array>({
    async start(controller) {
      const send = (frame: string): boolean => {
        if (closed) return false;
        try {
          controller.enqueue(encoder.encode(frame));
          return true;
        } catch {
          teardown();
          return false;
        }
      };
      const close = (): void => {
        if (closed) return;
        teardown();
        try {
          controller.close();
        } catch {
          // Already closed by the runtime.
        }
      };
      const unavailable = (): void => {
        send(`event: error\ndata: ${JSON.stringify({ error: "replay_unavailable" })}\n\n`);
        close();
      };
      req.signal.addEventListener("abort", close, { once: true });
      send(`event: ready\ndata: ${JSON.stringify({ workflowId, resumable: true })}\n\n`);
      heartbeat = clock.setInterval(() => send(": heartbeat\n\n"), DEFAULT_HEARTBEAT_MS);
      heartbeat.unref?.();
      try {
        while (!closed) {
          const chunks = await params.storage.readStreamChunks({
            workflowId,
            streamId: WORKER_AGENT_EVENTS_STREAM,
            ...(chunkSince !== undefined && { since: chunkSince }),
            limit: PAGE_SIZE,
          });
          let expectedChunk = (chunkSince ?? -1) + 1;
          for (const chunk of chunks) {
            if (chunk.chunkIndex !== expectedChunk) {
              unavailable();
              return;
            }
            expectedChunk += 1;
            const batch = parseBatch(chunk.payload);
            if (!batch) {
              unavailable();
              return;
            }
            const start = chunk.chunkIndex === cursor.chunkIndex ? cursor.eventIndex : 0;
            if (start > batch.events.length) {
              unavailable();
              return;
            }
            if (chunk.chunkIndex === requestedCursor.chunkIndex) {
              requestedCursorValidated = true;
            }
            for (let index = start; index < batch.events.length; index += 1) {
              if (
                !send(
                  `id: ${workflowId}:${chunk.chunkIndex}:${index}\n` +
                    `event: agent-event\ndata: ${JSON.stringify(batch.events[index])}\n\n`,
                )
              ) {
                return;
              }
            }
            chunkSince = chunk.chunkIndex;
            cursor = { chunkIndex: chunk.chunkIndex + 1, eventIndex: 0 };
          }
          if (chunks.length === PAGE_SIZE) continue;
          const status = await params.storage.loadWorkflowStatus(workflowId);
          if (!status || terminal(status.status)) {
            const state = await params.storage.loadWorkflow(workflowId);
            const failed = state?.metadata?.[AGENT_STREAM_STATE_METADATA_KEY] === "failed";
            const incompleteFailedRun =
              status?.status === "failed" &&
              (await lastDurableEventType(params.storage, workflowId)) !== "turn.failed";
            if (!requestedCursorValidated && requestedCursor.chunkIndex > 0) {
              requestedCursorValidated = await cursorImmediatelyAfterLog({
                storage: params.storage,
                workflowId,
                cursor: requestedCursor,
              });
            }
            if (failed || incompleteFailedRun || (state !== null && !requestedCursorValidated)) {
              unavailable();
              return;
            }
            close();
            return;
          }
          await waitForPoll();
        }
      } catch {
        unavailable();
      } finally {
        close();
      }
    },
    cancel() {
      teardown();
    },
  });

  function teardown(): void {
    closed = true;
    heartbeat?.clear();
    heartbeat = undefined;
    waitTimer?.clear();
    waitTimer = undefined;
    wake?.();
    wake = undefined;
  }

  function waitForPoll(): Promise<void> {
    return new Promise<void>((resolve) => {
      wake = resolve;
      waitTimer = clock.setTimeout(() => {
        waitTimer = undefined;
        wake = undefined;
        resolve();
      }, pollIntervalMs);
      waitTimer.unref?.();
    });
  }

  return new Response(stream, {
    status: 200,
    headers: {
      "content-type": "text/event-stream",
      "cache-control": "no-cache, no-transform",
      connection: "keep-alive",
      "x-accel-buffering": "no",
      "x-stream-id": workflowId,
    },
  });
}

async function cursorImmediatelyAfterLog(params: {
  readonly storage: WorkflowStorage;
  readonly workflowId: string;
  readonly cursor: EventCursor;
}): Promise<boolean> {
  if (params.cursor.eventIndex !== 0 || params.cursor.chunkIndex === 0) return false;
  const previousIndex = params.cursor.chunkIndex - 1;
  const chunks = await params.storage.readStreamChunks({
    workflowId: params.workflowId,
    streamId: WORKER_AGENT_EVENTS_STREAM,
    ...(previousIndex > 0 && { since: previousIndex - 1 }),
    limit: 2,
  });
  const previous = chunks.find((chunk) => chunk.chunkIndex === previousIndex);
  return previous !== undefined && parseBatch(previous.payload) !== undefined;
}

async function lastDurableEventType(
  storage: WorkflowStorage,
  workflowId: string,
): Promise<string | undefined> {
  let since: number | undefined;
  let last: unknown;
  for (;;) {
    const chunks = await storage.readStreamChunks({
      workflowId,
      streamId: WORKER_AGENT_EVENTS_STREAM,
      ...(since !== undefined && { since }),
      limit: PAGE_SIZE,
    });
    for (const chunk of chunks) {
      const batch = parseBatch(chunk.payload);
      if (!batch) return undefined;
      if (batch.events.length > 0) last = batch.events.at(-1);
      since = chunk.chunkIndex;
    }
    if (chunks.length < PAGE_SIZE) break;
  }
  if (!last || typeof last !== "object") return undefined;
  const type = (last as { readonly type?: unknown }).type;
  return typeof type === "string" ? type : undefined;
}

function legacyAgentEvents(hub: AgentStreamHub, namespace: string | undefined) {
  return async (_req: Request, params: Record<string, string>): Promise<Response> => {
    const workflowId = params.id;
    if (!workflowId) return new Response("missing_id", { status: 400 });
    let unsubscribe: (() => void) | undefined;
    const stream = new ReadableStream<Uint8Array>({
      start(controller) {
        const push = (event: { type: string; data: unknown }) => {
          try {
            controller.enqueue(
              encoder.encode(`event: ${event.type}\ndata: ${JSON.stringify(event.data)}\n\n`),
            );
          } catch {
            // Controller already closed.
          }
        };
        const close = () => {
          try {
            controller.close();
          } catch {
            // Already closed.
          }
        };
        push({ type: "ready", data: { workflowId } });
        unsubscribe = hub.subscribe({
          workflowId,
          ...(namespace !== undefined && { namespace }),
          sink: { push, close },
        });
      },
      cancel() {
        unsubscribe?.();
      },
    });
    return new Response(stream, {
      headers: {
        "content-type": "text/event-stream",
        "cache-control": "no-cache, no-transform",
        connection: "keep-alive",
        "x-accel-buffering": "no",
      },
    });
  };
}

function parseBatch(value: unknown): DurableAgentEventBatch | undefined {
  if (!value || typeof value !== "object") return undefined;
  const source = value as Partial<DurableAgentEventBatch>;
  if (source.protocol !== 1 || !Array.isArray(source.events)) return undefined;
  if (!Number.isSafeInteger(source.bytes) || (source.bytes ?? -1) < 0) return undefined;
  return { protocol: 1, events: source.events, bytes: source.bytes! };
}

function eventCursor(
  raw: string | null,
  workflowId: string,
  after: boolean,
): EventCursor | undefined {
  if (!raw) return undefined;
  const prefix = `${workflowId}:`;
  const value = raw.startsWith(prefix) ? raw.slice(prefix.length) : raw;
  const [chunkRaw, eventRaw, extra] = value.split(":");
  if (extra !== undefined || chunkRaw === undefined || eventRaw === undefined) return undefined;
  const chunkIndex = Number(chunkRaw);
  const eventIndex = Number(eventRaw);
  if (!Number.isSafeInteger(chunkIndex) || chunkIndex < 0) return undefined;
  if (!Number.isSafeInteger(eventIndex) || eventIndex < 0) return undefined;
  return { chunkIndex, eventIndex: eventIndex + (after ? 1 : 0) };
}

function terminal(status: string): boolean {
  return (
    status === "completed" || status === "failed" || status === "cancelled" || status === "tripwire"
  );
}

const encoder = new TextEncoder();
