// ---------------------------------------------------------------------------
// SSE plumbing for agent turns.
//
// A turn's events don't go straight to the client that started it. A pump
// reads the run's `fullStream` into a `TurnStream`: a bounded, numbered
// buffer of encoded SSE frames. Each client is a cursor into that buffer,
// served by `TurnStreamHub.respond`:
//
//   - Event ids. Every frame carries `id: <turnId>:<seq>`. A thread turn's
//     `turnId` is the turn's workflow id (`threadTurnWorkflowId` of the
//     namespace, thread and turn key), so the id names the engine's turn
//     and the frame's place in it.
//   - Detach, not cancel. A client that goes away only drops its cursor;
//     the pump keeps reading, the turn commits normally and the turn lease
//     is released when the run settles. Only the cancel route (or a
//     one-shot `/stream`, which has nothing to commit) cancels the run.
//   - Reattach. A thread turn's stream stays in the hub while it runs and
//     for `retentionMs` after; a client resumes it with `Last-Event-ID`
//     (or `?turnId=&from=`) and gets the frames after that id, then the
//     live tail.
//   - Backpressure. A response is pulled: frames are enqueued only while
//     the response's queue has room (`desiredSize > 0`), so a slow client
//     never grows a per-client queue. The turn's buffer keeps at most
//     `maxBufferBytes`; a client whose cursor falls behind what the buffer
//     still holds gets `event: error {error: "slow_consumer"}` and is
//     closed (`replay_unavailable` when it asked to resume from there). A
//     one-shot stream closed that way cancels its run, like a disconnect.
//     Kept turns share a byte budget (`maxRetainedBytes`): beyond it the
//     oldest finished turns are dropped first, and a finished turn keeps
//     only its frames, not the run.
//   - Heartbeats. An SSE comment every `heartbeatMs` (on the hub's
//     WallClock) keeps idle proxies from cutting a long tool call.
//
//   - Cancels from elsewhere. With a `cancelWatch` storage the hub polls
//     the run of every live thread turn it pumps; a run another instance
//     cancelled in storage (the cancel route landed there) is cancelled
//     here too, so its model call and tools stop within one poll.
//
// With `limits.persist`, the same numbered frames are batched into the
// workflow stream store. Another replica (and a restarted process) can
// replay and follow that log; the in-process hub remains the fast path.
// Without persistence, reattach is process-local as before. Replay from
// the start works only while the configured local/durable caps retain the
// requested cursor; after that, read the thread's messages instead.
// ---------------------------------------------------------------------------

import {
  ApprovalAlreadyDecidedError,
  ApprovalBoundaryConflictError,
  ApprovalExpiredError,
  ApprovalNotFoundError,
  ApprovalNotReadyError,
  RemoteThreadSuspendedError,
  TurnKeyConflictError,
  contentKey,
  type AgentRunOutput,
  type MessageContent,
} from "@promin/agent";
import {
  SystemWallClock,
  WorkflowSuspendedError,
  isCancelledRun,
  isTerminalWorkflowStatus,
  type TimerHandle,
  type WallClock,
  type WorkflowStorage,
} from "@promin/workflow";
import { createHash } from "node:crypto";
import type { RunWatcherPool } from "../../run-poll-watcher.ts";

const SSE_HEADERS = {
  "content-type": "text/event-stream",
  "cache-control": "no-cache, no-transform",
  connection: "keep-alive",
  // Disable Nginx / Cloud Run buffering so clients see events as they happen.
  "x-accel-buffering": "no",
} as const;

/** Default bytes of encoded frames one turn keeps. */
export const DEFAULT_TURN_STREAM_BUFFER_BYTES = 4 * 1_048_576;
/** Default time a finished turn's frames stay for reattach. */
export const DEFAULT_TURN_STREAM_RETENTION_MS = 5 * 60_000;
/** Default interval of SSE heartbeat comments. */
export const DEFAULT_SSE_HEARTBEAT_MS = 15_000;
/** Default number of turn streams kept (live ones are never dropped). */
export const DEFAULT_MAX_TURN_STREAMS = 1_000;
/** Default bytes of frames all kept turn streams hold together. */
export const DEFAULT_MAX_RETAINED_BYTES = 64 * 1_048_576;
/** Default frames a response queues before the hub stops writing to it. */
export const DEFAULT_SSE_QUEUE_FRAMES = 64;
/** Default interval at which live thread turns are checked for a cancel made on another instance. */
export const DEFAULT_CANCEL_WATCH_MS = 2_000;
/** Workflow stream id used for persisted agent-turn frames. */
export const TURN_FRAMES_STREAM = "agent-turn";
/** Default delay before buffered turn frames are persisted. */
export const DEFAULT_TURN_STREAM_PERSIST_FLUSH_MS = 250;
/** Default buffered frame bytes that trigger an early persistence flush. */
export const DEFAULT_TURN_STREAM_PERSIST_FLUSH_BYTES = 4 * 1_024;

export interface TurnStreamPersistenceLimits {
  /** Delay from the first buffered frame to a persistence flush, ms. */
  readonly flushMs?: number;
  /** Approximate buffered JSON bytes that trigger an early flush. */
  readonly flushBytes?: number;
  /** Maximum bytes persisted for one turn. Defaults to `maxBufferBytes`. */
  readonly maxBytes?: number;
}

export interface TurnStreamLimits {
  /** Bytes of encoded frames one turn keeps for reattach and slow readers. */
  readonly maxBufferBytes?: number;
  /** How long a finished turn's frames stay for reattach, ms. */
  readonly retentionMs?: number;
  /** Interval of SSE heartbeat comments, ms. */
  readonly heartbeatMs?: number;
  /** Turn streams kept; the oldest finished one is dropped beyond it. */
  readonly maxTurns?: number;
  /** Bytes of frames all kept turns hold together; the oldest finished ones are dropped beyond it. */
  readonly maxRetainedBytes?: number;
  /** Frames one response queues before the hub waits for the client to read. */
  readonly queueFrames?: number;
  /**
   * How often live thread turns are checked for a cancel recorded in
   * storage by another instance, ms. `0` turns the check off (a cancel
   * then stops the turn at its run's next lock heartbeat).
   */
  readonly cancelWatchMs?: number;
  /** Persist turn frames for cross-replica replay. Default: off. */
  readonly persist?: boolean | TurnStreamPersistenceLimits;
}

/** Whose thread a turn stream belongs to: only that scope may reattach or cancel. */
export interface TurnStreamOwner {
  readonly agentId: string;
  readonly namespaceId: string;
  readonly resourceId: string;
  readonly threadId: string;
}

interface Frame {
  readonly seq: number;
  readonly bytes: Uint8Array;
}

interface PersistedTurnFrame {
  readonly event: string | null;
  readonly data: unknown;
}

export interface TurnFrameBatch {
  readonly firstSeq: number;
  readonly frames: ReadonlyArray<PersistedTurnFrame>;
}

type TurnFrameStore = Pick<WorkflowStorage, "appendStreamChunk" | "readStreamChunks">;
type DurableTurnFrameStore = TurnFrameStore &
  Pick<WorkflowStorage, "loadWorkflow" | "loadWorkflowStatus">;

/** Buffered, best-effort persistence for one turn's numbered SSE frames. */
export class TurnFrameLog {
  private readonly storage: TurnFrameStore;
  private readonly workflowId: string;
  private readonly clock: WallClock;
  private readonly flushMs: number;
  private readonly flushBytes: number;
  private readonly maxBytes: number;
  private buffered: Array<{ seq: number; frame: PersistedTurnFrame }> = [];
  private bufferedBytes = 0;
  private persistedBytes = 0;
  private truncated = false;
  private flushTimer: TimerHandle | undefined;
  private writes: Promise<void> = Promise.resolve();
  private initialized: Promise<number> | undefined;
  private degraded = false;
  private pendingDeltaFrom: number | undefined;

  constructor(params: {
    readonly storage: TurnFrameStore;
    readonly workflowId: string;
    readonly clock: WallClock;
    readonly limits?: TurnStreamPersistenceLimits;
  }) {
    this.storage = params.storage;
    this.workflowId = params.workflowId;
    this.clock = params.clock;
    this.flushMs = params.limits?.flushMs ?? DEFAULT_TURN_STREAM_PERSIST_FLUSH_MS;
    this.flushBytes = params.limits?.flushBytes ?? DEFAULT_TURN_STREAM_PERSIST_FLUSH_BYTES;
    this.maxBytes = params.limits?.maxBytes ?? DEFAULT_TURN_STREAM_BUFFER_BYTES;
  }

  /** Read the persisted tail once and return the sequence the next frame must use. */
  initialize(): Promise<number> {
    this.initialized ??= this.readNextSeq().catch((error: unknown) => {
      this.degraded = true;
      try {
        console.error(
          `[zorya] failed to read persisted agent turn tail workflowId=${this.workflowId}`,
          error,
        );
      } catch {
        // Persistence is best effort, including its diagnostic.
      }
      this.pendingDeltaFrom = undefined;
      return 0;
    });
    return this.initialized;
  }

  /** First persisted delta after the last completed model step, if any. */
  get unfinishedDeltaFrom(): number | undefined {
    return this.pendingDeltaFrom;
  }

  /** Whether at least one persistence batch was dropped. */
  get isDegraded(): boolean {
    return this.degraded;
  }

  append(params: {
    readonly seq: number;
    readonly event: string | null;
    readonly data: unknown;
  }): void {
    const frame = { event: params.event, data: params.data };
    const bytes = encoder.encode(JSON.stringify(frame)).byteLength;
    if (params.event === null && this.persistedBytes + bytes > this.maxBytes) {
      if (!this.truncated) {
        this.truncated = true;
        this.enqueue({
          seq: params.seq,
          frame: { event: "truncated", data: { fromSeq: params.seq } },
        });
        this.flush();
      }
      return;
    }
    this.persistedBytes += bytes;
    this.enqueue({ seq: params.seq, frame });
    if (params.event !== null || this.bufferedBytes >= this.flushBytes) void this.flush();
  }

  /**
   * Persist a model-step boundary before its first delta is acknowledged
   * to a local client. Recovery can then always identify text to reset.
   */
  async checkpoint(params: {
    readonly seq: number;
    readonly event: string | null;
    readonly data: unknown;
  }): Promise<void> {
    this.append(params);
    this.flush();
    await this.waitForWrites();
  }

  private async waitForWrites(): Promise<void> {
    const pending = this.writes;
    await new Promise<void>((resolve) => {
      let settled = false;
      const timer = this.clock.setTimeout(() => {
        if (settled) return;
        settled = true;
        this.degraded = true;
        resolve();
      }, this.flushMs);
      timer.unref?.();
      void pending.then(() => {
        if (settled) return;
        settled = true;
        timer.clear();
        resolve();
      });
    });
  }

  private enqueue(params: { readonly seq: number; readonly frame: PersistedTurnFrame }): void {
    this.buffered.push(params);
    this.bufferedBytes += encoder.encode(JSON.stringify(params.frame)).byteLength;
    if (this.buffered.length === 1) {
      this.flushTimer = this.clock.setTimeout(() => void this.flush(), this.flushMs);
      this.flushTimer.unref?.();
    }
  }

  async end(): Promise<void> {
    this.flush();
    await this.waitForWrites();
  }

  private flush(): void {
    if (this.buffered.length === 0) return;
    this.flushTimer?.clear();
    this.flushTimer = undefined;
    const buffered = this.buffered;
    this.buffered = [];
    this.bufferedBytes = 0;
    const firstSeq = buffered[0]!.seq;
    const payload: TurnFrameBatch = {
      firstSeq,
      frames: buffered.map(({ frame }) => frame),
    };
    this.writes = this.writes
      .then(async () => {
        await this.storage.appendStreamChunk({
          workflowId: this.workflowId,
          streamId: TURN_FRAMES_STREAM,
          payload,
          appendedBy: "external",
          chunkId: String(firstSeq),
        });
      })
      .catch((error: unknown) => {
        this.degraded = true;
        try {
          console.error(
            `[zorya] failed to persist agent turn frames workflowId=${this.workflowId} firstSeq=${firstSeq}`,
            error,
          );
        } catch {
          // Persistence is best effort, including its diagnostic.
        }
      });
  }

  private async readNextSeq(): Promise<number> {
    let nextSeq = 0;
    let since: number | undefined;
    for (;;) {
      const chunks = await this.storage.readStreamChunks({
        workflowId: this.workflowId,
        streamId: TURN_FRAMES_STREAM,
        ...(since !== undefined && { since }),
        limit: 500,
      });
      for (const chunk of chunks) {
        const payload = chunk.payload as Partial<TurnFrameBatch> | null;
        if (
          payload &&
          Number.isSafeInteger(payload.firstSeq) &&
          (payload.firstSeq ?? -1) >= 0 &&
          Array.isArray(payload.frames)
        ) {
          for (let index = 0; index < payload.frames.length; index++) {
            const frame = payload.frames[index]!;
            const seq = payload.firstSeq! + index;
            if (frame.event === null && this.pendingDeltaFrom === undefined) {
              this.pendingDeltaFrom = seq;
            } else if (frame.event === "step-end") {
              this.pendingDeltaFrom = undefined;
            }
          }
          nextSeq = Math.max(nextSeq, payload.firstSeq! + payload.frames.length);
        }
      }
      if (chunks.length < 500) return nextSeq;
      since = chunks.at(-1)!.chunkIndex;
    }
  }
}

const encoder = new TextEncoder();

/** Digest of a task (a string, or its parts in canonical form). */
function digestOf(task: MessageContent): string {
  return createHash("sha256").update(contentKey(task)).digest("hex");
}

const TURN_TASK_DIGEST_FIELD = "taskDigest";

/** The bounded, numbered frame buffer of one turn. */
export class TurnStream {
  readonly id: string;
  readonly owner: TurnStreamOwner | undefined;
  /** The stream continues a turn that suspended on an approval: its frames follow that turn's `suspended` frame. */
  readonly continuation: boolean;
  private readonly frames: Frame[] = [];
  private readonly maxBufferBytes: number;
  private cancelRun: () => Promise<void>;
  private readonly taskDigest: string | undefined;
  private bytes = 0;
  private first = 0;
  private next = 0;
  private ended = false;
  private waiters: Array<() => void> = [];
  /** Resolves when the run has settled and its `onSettled` ran. */
  settled: Promise<void> = Promise.resolve();
  /** Resolves once a durable continuation has loaded and seeded its sequence. */
  ready: Promise<void> = Promise.resolve();

  constructor(params: {
    readonly id: string;
    readonly owner?: TurnStreamOwner;
    readonly maxBufferBytes: number;
    readonly cancel: () => Promise<void>;
    /** The turn's task, compared (by digest) when a retry attaches. */
    readonly task?: MessageContent;
    readonly continuation?: boolean;
  }) {
    this.id = params.id;
    this.owner = params.owner;
    this.continuation = params.continuation === true;
    this.maxBufferBytes = params.maxBufferBytes;
    this.cancelRun = params.cancel;
    this.taskDigest = params.task !== undefined ? digestOf(params.task) : undefined;
  }

  /** Bytes of frames buffered. */
  get bufferedBytes(): number {
    return this.bytes;
  }

  /** Whether `task` is the task this turn was started with (true when none was recorded). */
  isTask(task: MessageContent): boolean {
    return this.taskDigest === undefined || this.taskDigest === digestOf(task);
  }

  /** Drop the reference to the run once it has settled: a kept turn holds only its frames. */
  releaseRun(): void {
    this.cancelRun = async () => {};
  }

  /** Seq of the oldest frame still buffered. */
  get firstSeq(): number {
    return this.first;
  }

  /** Seq the next frame gets. */
  get nextSeq(): number {
    return this.next;
  }

  /** True once the turn's last frame is in. */
  get done(): boolean {
    return this.ended;
  }

  /** Append a frame (`event` null: a plain `data:` frame), dropping the oldest beyond the cap. */
  append(params: { readonly event: string | null; readonly data: unknown }): void {
    if (this.ended) return;
    const seq = this.next++;
    const event = params.event ? `event: ${params.event}\n` : "";
    const bytes = encoder.encode(
      `id: ${this.id}:${seq}\n${event}data: ${JSON.stringify(params.data)}\n\n`,
    );
    this.frames.push({ seq, bytes });
    this.bytes += bytes.byteLength;
    while (this.bytes > this.maxBufferBytes && this.frames.length > 1) {
      const dropped = this.frames.shift()!;
      this.bytes -= dropped.bytes.byteLength;
      this.first = dropped.seq + 1;
    }
    this.wake();
  }

  /** Mark the turn's frames complete. */
  end(): void {
    if (this.ended) return;
    this.ended = true;
    this.wake();
  }

  /** Seed an empty continuation stream with the persisted turn's next sequence. */
  continueAt(seq: number): void {
    if (this.frames.length > 0 || this.next !== 0) return;
    this.first = seq;
    this.next = seq;
  }

  /** The buffered frame `seq`, if it is still (or already) there. */
  frameAt(seq: number): Frame | undefined {
    if (seq < this.first) return undefined;
    return this.frames[seq - this.first];
  }

  /** Resolves on the next append or end. */
  changed(): Promise<void> {
    if (this.ended) return Promise.resolve();
    return new Promise<void>((resolve) => this.waiters.push(resolve));
  }

  /** Cancel the run (it ends as `cancelled`) and wait until it has stopped. */
  cancel(): Promise<void> {
    return this.cancelRun();
  }

  private wake(): void {
    const waiters = this.waiters;
    this.waiters = [];
    for (const w of waiters) w();
  }
}

/** `<turnId>:<seq>` of an event id, or null when it isn't one. */
export function parseEventId(raw: string | null): { turnId: string; seq: number } | null {
  if (!raw) return null;
  const at = raw.lastIndexOf(":");
  if (at <= 0) return null;
  const seq = Number(raw.slice(at + 1));
  if (!Number.isSafeInteger(seq) || seq < 0) return null;
  return { turnId: raw.slice(0, at), seq };
}

function isTerminalTurnFrame(event: string | null): boolean {
  return event === "finish" || event === "suspended" || event === "error";
}

/** Replay and follow one turn's persisted frame batches from any replica. */
export function serveDurableTurnStream(params: {
  readonly storage: DurableTurnFrameStore;
  readonly runId: string;
  readonly fromSeq: number;
  readonly clock?: WallClock;
  readonly pollIntervalMs?: number;
  readonly heartbeatMs?: number;
  readonly runWatchers?: RunWatcherPool;
}): Response {
  const clock = params.clock ?? SystemWallClock;
  const pollIntervalMs = params.pollIntervalMs ?? 500;
  const heartbeatMs = params.heartbeatMs ?? DEFAULT_SSE_HEARTBEAT_MS;
  let cursor = Math.max(0, params.fromSeq);
  let chunkSince: number | undefined;
  let closed = false;
  let waitTimer: TimerHandle | undefined;
  let heartbeat: TimerHandle | undefined;
  let wake: (() => void) | undefined;
  let unsubscribe: (() => void) | undefined;
  let runEnded = false;

  const body = new ReadableStream<Uint8Array>({
    async start(controller) {
      const close = (): void => {
        if (closed) return;
        closed = true;
        waitTimer?.clear();
        heartbeat?.clear();
        unsubscribe?.();
        unsubscribe = undefined;
        wake?.();
        wake = undefined;
        try {
          controller.close();
        } catch {
          // Already closed by the runtime.
        }
      };
      const sendReplayUnavailable = (): void => {
        controller.enqueue(
          encoder.encode(
            `event: error\ndata: ${JSON.stringify({ error: "replay_unavailable" })}\n\n`,
          ),
        );
        close();
      };
      heartbeat = clock.setInterval(() => {
        if (closed || (controller.desiredSize ?? 0) <= 0) return;
        try {
          controller.enqueue(encoder.encode(": heartbeat\n\n"));
        } catch {
          close();
        }
      }, heartbeatMs);
      heartbeat.unref?.();
      try {
        const initial = await params.storage.loadWorkflow(params.runId);
        if (!initial) {
          close();
          return;
        }
        if (params.runWatchers) {
          unsubscribe = params.runWatchers.subscribe({
            state: initial,
            listener: (event) => {
              if (event.type !== "end") return;
              runEnded = true;
              waitTimer?.clear();
              waitTimer = undefined;
              wake?.();
              wake = undefined;
            },
          });
        }
        while (!closed) {
          const chunks = await params.storage.readStreamChunks({
            workflowId: params.runId,
            streamId: TURN_FRAMES_STREAM,
            ...(chunkSince !== undefined && { since: chunkSince }),
            limit: 500,
          });
          for (const chunk of chunks) {
            chunkSince = chunk.chunkIndex;
            const batch = chunk.payload as Partial<TurnFrameBatch> | null;
            if (
              !batch ||
              !Number.isSafeInteger(batch.firstSeq) ||
              (batch.firstSeq ?? -1) < 0 ||
              !Array.isArray(batch.frames)
            ) {
              sendReplayUnavailable();
              return;
            }
            for (let i = 0; i < batch.frames.length; i++) {
              const seq = batch.firstSeq! + i;
              if (seq < cursor) continue;
              if (seq > cursor) {
                sendReplayUnavailable();
                return;
              }
              const frame = batch.frames[i]!;
              const event = frame.event ? `event: ${frame.event}\n` : "";
              controller.enqueue(
                encoder.encode(
                  `id: ${params.runId}:${seq}\n${event}data: ${JSON.stringify(frame.data)}\n\n`,
                ),
              );
              cursor = seq + 1;
              if (isTerminalTurnFrame(frame.event)) {
                close();
                return;
              }
            }
          }
          if (chunks.length === 500) continue;
          const ended = params.runWatchers
            ? runEnded
            : await params.storage
                .loadWorkflowStatus(params.runId)
                .then(
                  (status) =>
                    !status ||
                    status.status === "suspended" ||
                    isTerminalWorkflowStatus(status.status),
                );
          if (ended) {
            close();
            return;
          }
          await new Promise<void>((resolve) => {
            wake = resolve;
            waitTimer = clock.setTimeout(resolve, pollIntervalMs);
            waitTimer.unref?.();
          });
          waitTimer = undefined;
          wake = undefined;
        }
      } catch {
        if (!closed) sendReplayUnavailable();
      } finally {
        close();
      }
    },
    cancel() {
      closed = true;
      waitTimer?.clear();
      heartbeat?.clear();
      unsubscribe?.();
      unsubscribe = undefined;
      wake?.();
      wake = undefined;
    },
  });

  return new Response(body, {
    status: 200,
    headers: { ...SSE_HEADERS, "x-turn-id": params.runId },
  });
}

/** Compare a retry's task with the digest recorded in the persisted thread frame. */
export async function durableTurnMatchesTask(params: {
  readonly storage: TurnFrameStore;
  readonly runId: string;
  readonly task: MessageContent;
}): Promise<boolean> {
  let since: number | undefined;
  for (;;) {
    const chunks = await params.storage.readStreamChunks({
      workflowId: params.runId,
      streamId: TURN_FRAMES_STREAM,
      ...(since !== undefined && { since }),
      limit: 500,
    });
    for (const chunk of chunks) {
      const batch = chunk.payload as Partial<TurnFrameBatch> | null;
      if (!batch || !Array.isArray(batch.frames)) continue;
      for (const frame of batch.frames) {
        if (frame.event !== "thread" || !frame.data || typeof frame.data !== "object") continue;
        return (
          (frame.data as Record<string, unknown>)[TURN_TASK_DIGEST_FIELD] === digestOf(params.task)
        );
      }
    }
    if (chunks.length < 500) return false;
    since = chunks.at(-1)!.chunkIndex;
  }
}

/**
 * The sequence a persisted turn continues from after its last `suspended`
 * frame (an approval resume appends there), or null when it never suspended.
 */
export async function durableContinuationSeq(params: {
  readonly storage: TurnFrameStore;
  readonly runId: string;
}): Promise<number | null> {
  let since: number | undefined;
  let after: number | null = null;
  for (;;) {
    const chunks = await params.storage.readStreamChunks({
      workflowId: params.runId,
      streamId: TURN_FRAMES_STREAM,
      ...(since !== undefined && { since }),
      limit: 500,
    });
    for (const chunk of chunks) {
      const batch = chunk.payload as Partial<TurnFrameBatch> | null;
      if (!batch || !Number.isSafeInteger(batch.firstSeq) || !Array.isArray(batch.frames)) continue;
      batch.frames.forEach((frame, index) => {
        if (frame.event === "suspended") after = batch.firstSeq! + index + 1;
      });
    }
    if (chunks.length < 500) return after;
    since = chunks.at(-1)!.chunkIndex;
  }
}

function sameOwner(a: TurnStreamOwner | undefined, b: TurnStreamOwner): boolean {
  return (
    a !== undefined &&
    a.agentId === b.agentId &&
    a.namespaceId === b.namespaceId &&
    a.resourceId === b.resourceId &&
    a.threadId === b.threadId
  );
}

/**
 * The turn streams of this process: starts the pump of each turn, keeps
 * thread turns' streams for reattach and serves SSE responses from them.
 */
export class TurnStreamHub {
  private readonly clock: WallClock;
  private readonly maxBufferBytes: number;
  private readonly retentionMs: number;
  private readonly heartbeatMs: number;
  private readonly maxTurns: number;
  private readonly maxRetainedBytes: number;
  private readonly queueFrames: number;
  private readonly streams = new Map<string, TurnStream>();
  private readonly evictions = new Map<string, { clear(): void }>();
  private readonly cancelWatch: Pick<WorkflowStorage, "loadWorkflowStatus"> | undefined;
  private readonly streamStore: TurnFrameStore | undefined;
  private readonly persist: TurnStreamPersistenceLimits | undefined;
  private readonly cancelWatchMs: number;
  /** Live turns whose run is watched for a cancel made elsewhere: run id → stream. */
  private readonly watched = new Map<string, TurnStream>();
  private watchTimer: { clear(): void } | undefined;
  private watching = false;

  constructor(
    params: {
      readonly clock?: WallClock;
      readonly limits?: TurnStreamLimits;
      /**
       * The storage thread turns run on. With it, a turn started with a
       * `runId` is cancelled here when its run was cancelled in storage.
       */
      readonly cancelWatch?: Pick<WorkflowStorage, "loadWorkflowStatus">;
      /** Storage for durable frame replay when `limits.persist` is enabled. */
      readonly streamStore?: TurnFrameStore;
    } = {},
  ) {
    const limits = params.limits ?? {};
    this.cancelWatch = params.cancelWatch;
    this.streamStore = params.streamStore;
    this.persist =
      limits.persist === true ? {} : limits.persist === false ? undefined : limits.persist;
    this.cancelWatchMs = limits.cancelWatchMs ?? DEFAULT_CANCEL_WATCH_MS;
    this.clock = params.clock ?? SystemWallClock;
    this.maxBufferBytes = limits.maxBufferBytes ?? DEFAULT_TURN_STREAM_BUFFER_BYTES;
    this.retentionMs = limits.retentionMs ?? DEFAULT_TURN_STREAM_RETENTION_MS;
    this.heartbeatMs = limits.heartbeatMs ?? DEFAULT_SSE_HEARTBEAT_MS;
    this.maxTurns = limits.maxTurns ?? DEFAULT_MAX_TURN_STREAMS;
    this.maxRetainedBytes = limits.maxRetainedBytes ?? DEFAULT_MAX_RETAINED_BYTES;
    this.queueFrames = limits.queueFrames ?? DEFAULT_SSE_QUEUE_FRAMES;
  }

  /** Whether this hub writes frames that another replica can replay. */
  get persistenceEnabled(): boolean {
    return this.persist !== undefined && this.streamStore !== undefined;
  }

  /**
   * Start pumping `out` into a new turn stream. With an `owner` the stream
   * is kept for reattach (replacing an older stream of the same id);
   * without one it lives only as long as its responses. `onSettled` runs
   * once, when the run has settled, whatever happened to the clients.
   */
  start(params: {
    readonly id: string;
    readonly owner?: TurnStreamOwner;
    readonly out: AgentRunOutput;
    /** Fields every `thread` / `finish` / `suspended` frame carries. */
    readonly meta: Record<string, unknown>;
    /** Open the stream with a `thread` frame carrying `meta`. */
    readonly announce: boolean;
    /** The turn's task, so a retry that attaches can be checked against it. */
    readonly task?: MessageContent;
    /**
     * The workflow run behind the turn. While the turn runs, a cancel of
     * that run recorded in storage (by another instance) cancels it here.
     */
    readonly runId?: string;
    /** The run is being continued after its former process stopped. */
    readonly recovery?: boolean;
    /** The run resumes a turn that suspended on an approval (see `TurnStream.continuation`). */
    readonly continuation?: boolean;
    readonly onSettled?: () => Promise<void>;
  }): TurnStream {
    const { id, owner, out } = params;
    silenceOutput(out);
    const stream = new TurnStream({
      id,
      ...(owner && { owner }),
      ...(params.continuation === true && { continuation: true }),
      maxBufferBytes: this.maxBufferBytes,
      cancel: () => out.cancel(),
      ...(params.task !== undefined && { task: params.task }),
    });
    if (owner) this.register(stream);
    const runId = params.runId;
    const frameLog =
      runId !== undefined && this.persist !== undefined && this.streamStore !== undefined
        ? new TurnFrameLog({
            storage: this.streamStore,
            workflowId: runId,
            clock: this.clock,
            limits: {
              ...this.persist,
              maxBytes: this.persist.maxBytes ?? this.maxBufferBytes,
            },
          })
        : undefined;
    stream.ready =
      frameLog === undefined
        ? Promise.resolve()
        : frameLog.initialize().then((seq) => {
            stream.continueAt(seq);
            const fromSeq = params.recovery ? frameLog.unfinishedDeltaFrom : undefined;
            if (fromSeq === undefined) return;
            const resetSeq = stream.nextSeq;
            const data = { fromSeq };
            stream.append({ event: "reset", data });
            frameLog.append({ seq: resetSeq, event: "reset", data });
          });
    if (runId !== undefined) this.watch({ runId, stream });
    const pumped = pumpAgentRun({
      stream,
      out,
      meta: params.meta,
      announce: params.announce,
      ready: stream.ready,
      ...(params.task !== undefined && { taskDigest: digestOf(params.task) }),
      ...(frameLog !== undefined && { frameLog }),
    });
    stream.settled = Promise.allSettled([pumped, out.text]).then(async () => {
      if (runId !== undefined) this.unwatch({ runId, stream });
      stream.releaseRun();
      await params.onSettled?.().catch(() => {});
      if (owner) {
        this.scheduleEviction(stream);
        this.enforceBudget();
      }
    });
    return stream;
  }

  /** The kept stream `id`, when it belongs to `owner`. */
  find(params: { readonly id: string; readonly owner: TurnStreamOwner }): TurnStream | undefined {
    const stream = this.streams.get(params.id);
    return stream && sameOwner(stream.owner, params.owner) ? stream : undefined;
  }

  /** The kept streams of `owner`'s thread whose turn is still running. */
  running(owner: TurnStreamOwner): TurnStream[] {
    return [...this.streams.values()].filter((s) => !s.done && sameOwner(s.owner, owner));
  }

  /** The most recently started kept stream of `owner`'s thread. */
  latest(owner: TurnStreamOwner): TurnStream | undefined {
    const all = [...this.streams.values()];
    for (let i = all.length - 1; i >= 0; i--) {
      if (sameOwner(all[i]!.owner, owner)) return all[i];
    }
    return undefined;
  }

  /**
   * Serve `stream` from frame `fromSeq` as an SSE response. `onDisconnect`
   * says what a client going away does: `detach` (the run goes on) or
   * `cancel` (the run is cancelled).
   */
  respond(params: {
    readonly stream: TurnStream;
    readonly fromSeq: number;
    readonly onDisconnect: "detach" | "cancel";
  }): Response {
    const { stream, onDisconnect } = params;
    const clock = this.clock;
    let cursor = Math.max(0, params.fromSeq);
    let sent = 0;
    let closed = false;
    let heartbeat: { clear(): void } | undefined;
    const finish = (controller: ReadableStreamDefaultController<Uint8Array>): void => {
      if (closed) return;
      closed = true;
      heartbeat?.clear();
      try {
        controller.close();
      } catch {
        // already closed
      }
    };
    const body = new ReadableStream<Uint8Array>(
      {
        start: (controller) => {
          const timer = clock.setInterval(() => {
            // A client that isn't reading gets nothing queued, not even this.
            if (closed || (controller.desiredSize ?? 0) <= 0) return;
            try {
              controller.enqueue(encoder.encode(": heartbeat\n\n"));
            } catch {
              closed = true;
              timer.clear();
            }
          }, this.heartbeatMs);
          timer.unref?.();
          heartbeat = timer;
        },
        pull: async (controller) => {
          await stream.ready;
          while (!closed) {
            if (cursor < stream.firstSeq) {
              // The frames this client needs next are gone: it fell behind
              // the buffer (or asked to resume from before it).
              const error = sent === 0 ? "replay_unavailable" : "slow_consumer";
              controller.enqueue(
                encoder.encode(`event: error\ndata: ${JSON.stringify({ error })}\n\n`),
              );
              finish(controller);
              // The server closed this client: the same as it going away.
              if (onDisconnect === "cancel") void stream.cancel().catch(() => {});
              return;
            }
            let wrote = false;
            for (let f = stream.frameAt(cursor); f; f = stream.frameAt(cursor)) {
              controller.enqueue(f.bytes);
              cursor = f.seq + 1;
              sent++;
              wrote = true;
              if ((controller.desiredSize ?? 0) <= 0) break;
            }
            if (wrote) return;
            if (stream.done) {
              finish(controller);
              return;
            }
            await stream.changed();
          }
        },
        cancel: async () => {
          closed = true;
          heartbeat?.clear();
          if (onDisconnect === "cancel") await stream.cancel().catch(() => {});
        },
      },
      { highWaterMark: this.queueFrames },
    );
    return new Response(body, {
      status: 200,
      headers: { ...SSE_HEADERS, "x-turn-id": stream.id },
    });
  }

  private watch(params: { readonly runId: string; readonly stream: TurnStream }): void {
    if (!this.cancelWatch || this.cancelWatchMs <= 0) return;
    this.watched.set(params.runId, params.stream);
    if (this.watchTimer) return;
    const timer = this.clock.setInterval(() => void this.checkCancels(), this.cancelWatchMs);
    timer.unref?.();
    this.watchTimer = timer;
  }

  private unwatch(params: { readonly runId: string; readonly stream: TurnStream }): void {
    if (this.watched.get(params.runId) === params.stream) this.watched.delete(params.runId);
    if (this.watched.size > 0) return;
    this.watchTimer?.clear();
    this.watchTimer = undefined;
  }

  /** Cancel every watched turn whose run storage says was cancelled. One pass at a time. */
  private async checkCancels(): Promise<void> {
    const storage = this.cancelWatch;
    if (!storage || this.watching) return;
    this.watching = true;
    try {
      await Promise.all(
        [...this.watched].map(async ([runId, stream]) => {
          // A failed read is retried on the next pass.
          const status = await storage.loadWorkflowStatus(runId).catch(() => null);
          if (status && isCancelledRun(status) && !stream.done) {
            await stream.cancel().catch(() => {});
          }
        }),
      );
    } finally {
      this.watching = false;
    }
  }

  private register(stream: TurnStream): void {
    this.evictions.get(stream.id)?.clear();
    this.evictions.delete(stream.id);
    // Re-inserting moves the id to the newest position.
    this.streams.delete(stream.id);
    this.streams.set(stream.id, stream);
    this.enforceBudget();
  }

  /** Drop the oldest finished turns while over the turn count or the byte budget. */
  private enforceBudget(): void {
    let bytes = 0;
    for (const kept of this.streams.values()) bytes += kept.bufferedBytes;
    for (const [id, kept] of this.streams) {
      if (this.streams.size <= this.maxTurns && bytes <= this.maxRetainedBytes) break;
      if (!kept.done) continue;
      bytes -= kept.bufferedBytes;
      this.drop(id);
    }
  }

  private scheduleEviction(stream: TurnStream): void {
    if (this.streams.get(stream.id) !== stream) return;
    const timer = this.clock.setTimeout(() => {
      if (this.streams.get(stream.id) === stream) this.drop(stream.id);
    }, this.retentionMs);
    timer.unref?.();
    this.evictions.set(stream.id, timer);
  }

  private drop(id: string): void {
    this.streams.delete(id);
    this.evictions.get(id)?.clear();
    this.evictions.delete(id);
  }
}

/**
 * Attach a no-op rejection handler to every promise on a run output so
 * a failed run that nobody awaits (the client went away, or the stream
 * reported the failure through `fullStream`) never surfaces as an
 * unhandled rejection.
 */
export function silenceOutput(out: AgentRunOutput): void {
  for (const value of Object.values(out)) {
    if (value instanceof Promise) value.catch(() => {});
  }
}

/** An `event: error` payload: a request id, never the error's text. */
export function streamErrorPayload(err: unknown): {
  error: string;
  requestId: string;
} {
  const requestId = crypto.randomUUID();
  try {
    console.error(`[zorya] agent stream failed requestId=${requestId}`, err);
  } catch {
    // ignore
  }
  return { error: "stream_failed", requestId };
}

/**
 * Read a run's `fullStream` into `stream` as typed SSE frames: text
 * deltas, tool calls and their results, approval requests, and the run's
 * outcome.
 *
 * Suspension semantics: when the workflow suspends on an approval gate
 * the underlying `out.text` promise rejects with `WorkflowSuspendedError`.
 * The `approval-requested` frame already went out, so the rejection maps
 * to a clean `event: suspended` and the client renders the approval
 * banner. A resumed turn replays its journal without re-emitting that
 * request, so it ends with `event: finish` (or the next `suspended`). Any
 * other error becomes `event: error`.
 */
async function pumpAgentRun(params: {
  readonly stream: TurnStream;
  readonly out: AgentRunOutput;
  readonly meta: Record<string, unknown>;
  readonly announce: boolean;
  readonly ready: Promise<void>;
  readonly taskDigest?: string;
  readonly frameLog?: TurnFrameLog;
}): Promise<void> {
  const { stream, out, meta } = params;
  await params.ready;
  const send = (event: string | null, data: unknown): void => {
    const seq = stream.nextSeq;
    stream.append({ event, data });
    params.frameLog?.append({ seq, event, data });
  };
  if (params.announce) {
    send("thread", {
      ...meta,
      ...(params.taskDigest !== undefined && {
        [TURN_TASK_DIGEST_FIELD]: params.taskDigest,
      }),
    });
  }
  // The last approval the run asked for — reported if the run suspends.
  let pendingApproval: { toolCallId: string; toolName: string } | null = null;
  let firstDeltaOfStep = true;
  try {
    for await (const event of out.fullStream) {
      switch (event.type) {
        case "text-delta": {
          const data = { delta: event.delta };
          if (firstDeltaOfStep && params.frameLog) {
            const seq = stream.nextSeq;
            await params.frameLog.checkpoint({ seq, event: null, data });
            stream.append({ event: null, data });
          } else {
            send(null, data);
          }
          firstDeltaOfStep = false;
          break;
        }
        case "step-end":
          send("step-end", { step: event.step });
          firstDeltaOfStep = true;
          break;
        case "guardrail-checked":
          send("guardrail-checked", {
            guardrailId: event.guardrailId,
            stage: event.stage,
            action: event.action,
            ...(event.reason !== undefined && { reason: event.reason }),
            metadata: event.metadata,
            ...(event.errorMode !== undefined && { errorMode: event.errorMode }),
          });
          break;
        case "tool-call":
          send("tool-call", {
            toolCallId: event.call.id,
            toolName: event.call.name,
            input: event.call.input,
          });
          break;
        case "tool-result":
          send("tool-result", {
            toolCallId: event.result.toolCallId,
            toolName: event.result.name,
            content: event.result.content,
            failed: event.result.failed,
            ...(event.result.affects?.length && { affects: event.result.affects }),
            ...(event.result.effects?.length && { effects: event.result.effects }),
          });
          break;
        case "approval-requested":
          pendingApproval = {
            toolCallId: event.toolCallId,
            toolName: event.toolName,
          };
          send("approval-requested", {
            ...pendingApproval,
            input: event.input,
          });
          break;
        case "retriever-failed":
          // The turn goes on without that knowledge source. The error text
          // stays server-side, like a stream error's.
          send("retriever-failed", {
            bindingId: event.bindingId,
            timedOut: event.timedOut,
          });
          break;
        case "error":
          send("error", { message: event.error.message });
          break;
        default:
          break;
      }
    }
    // An approval request alone doesn't mean the run suspended (an inline
    // `onApprovalRequired` hook answers it in-process): the outcome decides.
    const text = await out.text;
    const finishReason = await out.finishReason;
    const usage = await out.usage;
    send("finish", { ...meta, text, finishReason, usage });
  } catch (err) {
    if (err instanceof WorkflowSuspendedError || err instanceof RemoteThreadSuspendedError) {
      send("suspended", { ...meta, ...pendingApproval });
    } else if (err instanceof ApprovalNotFoundError) {
      send("error", { error: "approval_not_found" });
    } else if (err instanceof ApprovalAlreadyDecidedError) {
      send("error", { error: "approval_already_decided" });
    } else if (err instanceof ApprovalBoundaryConflictError) {
      send("error", { error: "approval_changed" });
    } else if (err instanceof ApprovalExpiredError) {
      send("error", { error: "approval_expired" });
    } else if (err instanceof ApprovalNotReadyError) {
      send("error", { error: "approval_not_ready" });
    } else if (err instanceof TurnKeyConflictError) {
      send("error", { error: "idempotency_key_mismatch" });
    } else {
      send("error", streamErrorPayload(err));
    }
  } finally {
    stream.end();
    await params.frameLog?.end();
  }
}
