import { currentJournaledContext, type JournaledContext, type TimerHandle } from "@promin/workflow";
import type { SessionEvent } from "./session-logger.ts";

export const WORKER_AGENT_EVENTS_STREAM = "worker-agent-events";
export const AGENT_STREAM_PROTOCOL_METADATA_KEY = "promin.agentStreamProtocol";
export const AGENT_STREAM_BYTES_METADATA_KEY = "promin.agentStreamBytes";
export const AGENT_STREAM_STATE_METADATA_KEY = "promin.agentStreamState";
export const AGENT_STREAM_PROTOCOL_VERSION = 1;
/** Worker-registry capability used to negotiate durable agent-event streams. */
export const AGENT_STREAM_PROTOCOL_CAPABILITY = "promin.agent-stream.v1";

const FLUSH_MS = 100;
const FLUSH_BYTES = 4 * 1_024;
const MAX_EVENT_BYTES = 64 * 1_024;
const MAX_STREAM_BYTES = 4 * 1_048_576;
const TRUNCATION_RESERVE_BYTES = 512;
const MAX_PENDING_BYTES = 256 * 1_024;
const APPEND_ATTEMPTS = 3;

export interface DurableAgentEventBatch {
  readonly protocol: 1;
  readonly events: ReadonlyArray<unknown>;
  readonly bytes: number;
}

/** Apply stream-reset semantics to token deltas and return the coherent current text. */
export function reconstructDurableAgentText(events: ReadonlyArray<unknown>): string {
  let text = "";
  for (const event of events) {
    if (!event || typeof event !== "object") continue;
    const value = event as { readonly type?: unknown; readonly delta?: unknown };
    if (value.type === "stream.reset") text = "";
    else if (value.type === "token.delta" && typeof value.delta === "string") text += value.delta;
  }
  return text;
}

type DurableContext = JournaledContext<unknown, unknown>;

const writers = new WeakMap<DurableContext, DurableAgentEventWriter>();

/** Persist one already-finalized session event when this run negotiated protocol v1. */
export function persistDurableAgentEvent(event: SessionEvent): void {
  const ctx = currentJournaledContext();
  if (!ctx) return;
  const metadata = ctx.metadata.get();
  if (
    metadata[AGENT_STREAM_PROTOCOL_METADATA_KEY] !== AGENT_STREAM_PROTOCOL_VERSION ||
    metadata[AGENT_STREAM_STATE_METADATA_KEY] === "failed"
  ) {
    return;
  }
  let writer = writers.get(ctx);
  if (!writer) {
    writer = new DurableAgentEventWriter(ctx);
    writers.set(ctx, writer);
  }
  writer.append(event);
}

/** Flush the current body invocation before it completes or suspends. */
export function flushDurableAgentEvents(): void {
  const ctx = currentJournaledContext();
  if (!ctx) return;
  writers.get(ctx)?.finish();
}

class DurableAgentEventWriter {
  private readonly ctx: DurableContext;
  private readonly writerId = crypto.randomUUID();
  private readonly buffer: unknown[] = [];
  private readonly beforeReady: Array<{ readonly value: unknown; readonly bytes: number }> = [];
  private beforeReadyBytes = 0;
  private bufferedBytes = 0;
  private reservedBytes = 0;
  private pendingBytes = 0;
  private nextBatch = 0;
  private timer: TimerHandle | undefined;
  private droppedEvents = 0;
  private droppedBytes = 0;
  private streamTruncated = false;
  private persistenceFailed = false;
  private ready = false;
  private finished = false;

  constructor(ctx: DurableContext) {
    this.ctx = ctx;
    const initializing = this.initialize();
    ctx.waitForObserver(initializing);
  }

  append(event: SessionEvent): void {
    if (this.finished || this.persistenceFailed) return;
    const snapshot = boundedSnapshot(event);
    if (!snapshot) return;
    if (!this.ready) {
      if (this.beforeReadyBytes + snapshot.bytes > MAX_PENDING_BYTES) {
        this.droppedEvents += 1;
        this.droppedBytes += snapshot.bytes;
        return;
      }
      this.beforeReady.push(snapshot);
      this.beforeReadyBytes += snapshot.bytes;
      return;
    }
    this.appendSnapshot(snapshot, event.ts);
  }

  finish(): void {
    this.finished = true;
    if (this.ready) this.flush();
  }

  private async initialize(): Promise<void> {
    try {
      let since: number | undefined;
      for (;;) {
        const chunks = await this.ctx.readStreamChunks({
          streamId: WORKER_AGENT_EVENTS_STREAM,
          ...(since !== undefined && { since }),
          limit: 500,
        });
        for (const chunk of chunks) {
          const batch = durableBatch(chunk.payload);
          if (!batch) throw new Error("durable agent-event stream contains an invalid batch");
          this.reservedBytes += batch.bytes;
          since = chunk.chunkIndex;
        }
        if (chunks.length < 500) break;
      }
      this.ready = true;
      const queued = this.beforeReady.splice(0);
      this.beforeReadyBytes = 0;
      for (const snapshot of queued)
        this.appendSnapshot(snapshot, this.ctx.observerClock.currentTimeMs());
      if (this.droppedEvents > 0) this.flushDroppedSummary();
      if (this.finished) this.flush();
    } catch (error) {
      this.ready = true;
      this.fail(error);
      throw error;
    }
  }

  private appendSnapshot(
    snapshot: { readonly value: unknown; readonly bytes: number },
    ts: number,
  ): void {
    if (this.persistenceFailed) return;
    if (this.reservedBytes + snapshot.bytes > MAX_STREAM_BYTES - TRUNCATION_RESERVE_BYTES) {
      if (!this.streamTruncated) {
        this.streamTruncated = true;
        this.enqueueSummary({
          type: "stream.truncated",
          reason: "max_bytes",
          maxBytes: MAX_STREAM_BYTES,
          ts,
        });
      }
      return;
    }
    this.reservedBytes += snapshot.bytes;
    this.enqueue(snapshot.value, snapshot.bytes);
  }

  private enqueue(value: unknown, bytes: number): void {
    this.buffer.push(value);
    this.bufferedBytes += bytes;
    if (this.buffer.length === 1) {
      this.timer = this.ctx.observerClock.setTimeout(() => this.flush(), FLUSH_MS);
      this.timer.unref?.();
    }
    if (this.bufferedBytes >= FLUSH_BYTES) this.flush();
  }

  private enqueueSummary(value: unknown): void {
    const snapshot = jsonSnapshot(value);
    if (!snapshot) return;
    if (this.reservedBytes + snapshot.bytes > MAX_STREAM_BYTES) return;
    this.reservedBytes += snapshot.bytes;
    this.enqueue(snapshot.value, snapshot.bytes);
  }

  private flush(): void {
    this.timer?.clear();
    this.timer = undefined;
    if (this.buffer.length === 0) return;
    const events = this.buffer.splice(0);
    const bytes = this.bufferedBytes;
    this.bufferedBytes = 0;
    if (this.persistenceFailed) return;
    if (this.pendingBytes + bytes > MAX_PENDING_BYTES) {
      this.droppedEvents += events.length;
      this.droppedBytes += bytes;
      return;
    }
    this.pendingBytes += bytes;
    const batchNumber = this.nextBatch++;
    const payload: DurableAgentEventBatch = { protocol: 1, events, bytes };
    const chunkId = `agent-events:${this.writerId}:${batchNumber}`;
    void this.ctx
      .appendStreamChunk({
        streamId: WORKER_AGENT_EVENTS_STREAM,
        payload,
        chunkId,
        attempts: APPEND_ATTEMPTS,
        requirePrefix: true,
        failBodyOnError: true,
      })
      .then(() => {
        this.ctx.metadata.set(AGENT_STREAM_BYTES_METADATA_KEY, this.reservedBytes);
      })
      .catch((error: unknown) => {
        this.fail(error);
        this.droppedEvents += events.length;
        this.droppedBytes += bytes;
      })
      .finally(() => {
        this.pendingBytes -= bytes;
        if (!this.persistenceFailed) this.flushDroppedSummary();
      });
  }

  private fail(error: unknown): void {
    this.persistenceFailed = true;
    this.ctx.metadata.set(AGENT_STREAM_STATE_METADATA_KEY, "failed");
  }

  private flushDroppedSummary(): void {
    if (this.droppedEvents === 0 || this.pendingBytes >= MAX_PENDING_BYTES) return;
    const events = this.droppedEvents;
    const bytes = this.droppedBytes;
    this.droppedEvents = 0;
    this.droppedBytes = 0;
    this.enqueueSummary({
      type: "stream.truncated",
      reason: "backpressure",
      droppedEvents: events,
      droppedBytes: bytes,
      ts: this.ctx.observerClock.currentTimeMs(),
    });
    this.flush();
  }
}

function durableBatch(value: unknown): DurableAgentEventBatch | undefined {
  if (!value || typeof value !== "object") return undefined;
  const batch = value as Partial<DurableAgentEventBatch>;
  if (batch.protocol !== 1 || !Array.isArray(batch.events)) return undefined;
  if (!Number.isSafeInteger(batch.bytes) || (batch.bytes ?? -1) < 0) return undefined;
  return { protocol: 1, events: batch.events, bytes: batch.bytes! };
}

function boundedSnapshot(
  event: SessionEvent,
): { readonly value: unknown; readonly bytes: number } | null {
  const snapshot = jsonSnapshot(event);
  if (!snapshot) return null;
  if (snapshot.bytes <= MAX_EVENT_BYTES) return snapshot;
  return jsonSnapshot({
    type: "stream.event_truncated",
    originalType: event.type,
    originalBytes: snapshot.bytes,
    maxBytes: MAX_EVENT_BYTES,
    ts: event.ts,
  });
}

function jsonSnapshot(value: unknown): { readonly value: unknown; readonly bytes: number } | null {
  try {
    const json = JSON.stringify(value);
    if (json === undefined) return null;
    return { value: JSON.parse(json), bytes: new TextEncoder().encode(json).byteLength };
  } catch {
    return null;
  }
}
