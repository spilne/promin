// ---------------------------------------------------------------------------
// AgentRunLog — the event log of one drive of an agent run on a worker.
//
// `ZoryaWorker.agentBus(workflowId)` hands the run's `agentAction` this
// log's bus. Every event it emits is numbered (`epoch`, `seq`: see
// `@promin/agent`'s agent-run-events), passed to the live observers (the
// control socket's stream to `/api/runs/:id/agent-stream`), and, unless it
// is transient, buffered and appended to the run's `AGENT_EVENTS_STREAM`:
//
//   - batched: a flush `flushMs` after the first buffered event, or as
//     soon as the buffer reaches `flushBytes`; appends go one at a time,
//     in order, each with a chunk id so a retried call appends once
//   - bounded: past `maxBytes` persisted for the drive, events are live only
//   - best effort: a failed append is reported and the next batch tried;
//     the live stream never waits for storage
//   - a live observer that subscribes mid-drive is first replayed the
//     drive's events so far (the most recent `backlogBytes` of them), so
//     it never starts past events not persisted yet
//   - `close` flushes what is buffered and waits for the appends
// ---------------------------------------------------------------------------

import {
  AGENT_EVENTS_STREAM,
  SessionEventBus,
  type AgentEventBatch,
  type SequencedAgentEvent,
  type SessionEvent,
} from "@promin/agent";
import type { TimerHandle, WallClock, WorkflowStorage } from "@promin/workflow";

/** Default delay from the first buffered event to a flush (ms). */
export const DEFAULT_AGENT_EVENTS_FLUSH_MS = 250;
/** Default buffered bytes that flush early. */
export const DEFAULT_AGENT_EVENTS_FLUSH_BYTES = 4 * 1_024;
/** Default bytes persisted per drive of a run. */
export const DEFAULT_AGENT_EVENTS_MAX_BYTES = 4 * 1_048_576;
/** Default bytes of the drive's latest events replayed to a new live observer. */
export const DEFAULT_AGENT_EVENTS_BACKLOG_BYTES = 1_048_576;

export interface AgentRunLogConfig {
  readonly workflowId: string;
  readonly storage: Pick<WorkflowStorage, "appendStreamChunk">;
  readonly clock: WallClock;
  readonly flushMs?: number;
  readonly flushBytes?: number;
  readonly maxBytes?: number;
  readonly backlogBytes?: number;
  /** A failed append. */
  readonly onError: (error: unknown) => void;
}

export class AgentRunLog {
  /** The bus the run's engine emits on. */
  readonly bus = new SessionEventBus();
  private readonly workflowId: string;
  private readonly storage: Pick<WorkflowStorage, "appendStreamChunk">;
  private readonly clock: WallClock;
  private readonly flushMs: number;
  private readonly flushBytes: number;
  private readonly maxBytes: number;
  private readonly backlogMaxBytes: number;
  private readonly onError: (error: unknown) => void;
  private readonly epoch: number;
  private nextSeq = 0;
  private readonly observers = new Set<(event: SequencedAgentEvent) => void>();
  private buffered: Array<{ seq: number; event: SessionEvent }> = [];
  /** The drive's latest events, with their sizes, for a new observer. */
  private backlog: Array<{ event: SequencedAgentEvent; bytes: number }> = [];
  private backlogBytes = 0;
  private bufferedBytes = 0;
  private persistedBytes = 0;
  private flushTimer: TimerHandle | undefined;
  private writes: Promise<void> = Promise.resolve();
  private readonly unsubscribe: () => void;
  private closed = false;

  constructor(config: AgentRunLogConfig) {
    this.workflowId = config.workflowId;
    this.storage = config.storage;
    this.clock = config.clock;
    this.flushMs = config.flushMs ?? DEFAULT_AGENT_EVENTS_FLUSH_MS;
    this.flushBytes = config.flushBytes ?? DEFAULT_AGENT_EVENTS_FLUSH_BYTES;
    this.maxBytes = config.maxBytes ?? DEFAULT_AGENT_EVENTS_MAX_BYTES;
    this.backlogMaxBytes = config.backlogBytes ?? DEFAULT_AGENT_EVENTS_BACKLOG_BYTES;
    this.onError = config.onError;
    this.epoch = this.clock.currentTimeMs();
    this.unsubscribe = this.bus.subscribe((event) => this.record(event));
  }

  /**
   * Receive the drive's events so far (its backlog), then every event from
   * now on, numbered. Returns the unsubscribe function.
   */
  subscribe(observer: (event: SequencedAgentEvent) => void): () => void {
    for (const { event } of this.backlog) {
      try {
        observer(event);
      } catch {
        return () => {};
      }
    }
    this.observers.add(observer);
    return () => {
      this.observers.delete(observer);
    };
  }

  /** Stop recording, persist what is buffered and wait for the appends. */
  async close(): Promise<void> {
    if (!this.closed) {
      this.closed = true;
      this.unsubscribe();
      this.observers.clear();
      this.backlog = [];
      this.backlogBytes = 0;
      this.flush();
    }
    await this.writes;
  }

  private record(event: SessionEvent): void {
    if (this.closed) return;
    const sequenced: SequencedAgentEvent = { epoch: this.epoch, seq: this.nextSeq++, event };
    const bytes = JSON.stringify(event).length;
    this.backlog.push({ event: sequenced, bytes });
    this.backlogBytes += bytes;
    while (this.backlogBytes > this.backlogMaxBytes && this.backlog.length > 0) {
      this.backlogBytes -= this.backlog.shift()!.bytes;
    }
    for (const observer of this.observers) {
      try {
        observer(sequenced);
      } catch {
        this.observers.delete(observer);
      }
    }
    if (event.transient === true) return;
    if (this.persistedBytes + this.bufferedBytes + bytes > this.maxBytes) return;
    this.buffered.push({ seq: sequenced.seq, event });
    this.bufferedBytes += bytes;
    if (this.bufferedBytes >= this.flushBytes) this.flush();
    else this.flushTimer ??= this.clock.setTimeout(() => this.flush(), this.flushMs);
  }

  private flush(): void {
    this.flushTimer?.clear();
    this.flushTimer = undefined;
    if (this.buffered.length === 0) return;
    const batch: AgentEventBatch = {
      epoch: this.epoch,
      seqs: this.buffered.map((b) => b.seq),
      events: this.buffered.map((b) => b.event),
    };
    this.persistedBytes += this.bufferedBytes;
    this.buffered = [];
    this.bufferedBytes = 0;
    this.writes = this.writes.then(async () => {
      try {
        await this.storage.appendStreamChunk({
          workflowId: this.workflowId,
          streamId: AGENT_EVENTS_STREAM,
          payload: batch,
          appendedBy: "external",
          chunkId: `${batch.epoch}.${batch.seqs[0]}`,
        });
      } catch (error) {
        this.onError(error);
      }
    });
  }
}
