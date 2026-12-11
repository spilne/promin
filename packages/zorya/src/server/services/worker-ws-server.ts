// ---------------------------------------------------------------------------
// WorkerWebSocketServer — persistent server-side multiplexer for worker
// control sockets.
//
// Carries two things:
//   - agent event streaming: worker → server frames per workflowId, fanned
//     out to dashboard SSE clients (AgentStreamHub)
//   - workflow query handlers: server → worker request/reply for in-memory
//     state queries (`POST /api/runs/:id/query`)
//
// Wire shape (JSON over a single WebSocket per worker):
//
//   Worker → Server
//     { kind: "identify", workerId, capabilities?, claimsStarts?, freeSlots? }
//     { kind: "pong" }
//     { kind: "slots", free }                // free slots changed (wake-up routing)
//     { kind: "frame", streamId, payload }   // unidirectional push
//     { kind: "reply", requestId, ok: true|false, result?, error? }
//
//   Server → Worker
//     { kind: "ping" }
//     { kind: "cmd", requestId, cmd, args? }   // request/reply
//     { kind: "work" }                         // starts the worker can run were queued
//     { kind: "poll", intervalMs }             // idle claim-poll cadence wake-ups make safe
//     { kind: "error", error, message? }       // protocol violation; socket closes
//
// Every inbound frame is validated against `WorkerWsInboundSchema`. A frame
// that is too large, not JSON, or not a known message is answered with
// `{ kind: "error" }` and the socket is closed. Replies are accepted only
// from the socket the command was sent to.
//
// Auth: the upgrade request must carry `Authorization: Bearer <worker key>`
// when worker keys are configured (`authorize`). A socket that does not
// identify within `identifyTimeoutMs` (default 10s) is closed with 4002.
//
// Heartbeat: server pings every `pingIntervalMs` (default 10s); worker is
// expected to pong within `pongTimeoutMs` (default 30s, three missed
// pings). On timeout the server closes the socket; the worker reconnects.
//
// Multi-server: workers identify with a workerId. Each server tracks only
// the sockets it has accepted; a query or agent stream for a worker
// connected to another instance is not routed across instances (run the
// instances behind sticky routing, see DEPLOYMENT.md).
// ---------------------------------------------------------------------------

import type { ServerWebSocket, WebSocketHandler } from "bun";
import { z } from "zod";
import { SystemWallClock, type TimerHandle, type WallClock } from "@promin/workflow";
import { isWorkerWebSocketPath } from "../worker-plane.ts";

/** Default cap on one inbound frame (bytes). */
export const DEFAULT_MAX_WORKER_FRAME_BYTES = 1_048_576;

const IdSchema = z.string().min(1).max(256);

/**
 * Every frame a worker may send. Anything else (non-JSON, a non-object, an
 * unknown `kind`, a missing or mistyped field) is a protocol error: the
 * server answers with `{ kind: "error" }` and closes the socket.
 */
export const WorkerWsInboundSchema = z.union([
  z.object({
    kind: z.literal("identify"),
    workerId: IdSchema,
    capabilities: z.array(z.string().max(256)).max(256).optional(),
    /** The worker claims queued starts, so work-available wake-ups concern it. */
    claimsStarts: z.boolean().optional(),
    /** Slots free for claimed starts now (see the `slots` message). */
    freeSlots: z.number().int().min(0).max(1_000_000).optional(),
  }),
  z.object({ kind: z.literal("pong") }),
  /** The worker's free slots changed: wake-ups favour workers with room. */
  z.object({
    kind: z.literal("slots"),
    free: z.number().int().min(0).max(1_000_000),
  }),
  z.object({
    kind: z.literal("frame"),
    streamId: z.string().min(1).max(1024),
    payload: z.unknown(),
  }),
  z.object({
    kind: z.literal("reply"),
    requestId: IdSchema,
    ok: z.literal(true),
    result: z.unknown().optional(),
  }),
  z.object({
    kind: z.literal("reply"),
    requestId: IdSchema,
    ok: z.literal(false),
    error: z.string().max(65_536),
  }),
]);

export type WorkerWsInbound = z.infer<typeof WorkerWsInboundSchema>;

export type WorkerWsOutbound =
  | { kind: "ping" }
  | { kind: "cmd"; requestId: string; cmd: string; args?: unknown }
  /** Work available: claim now instead of at the next poll (`WorkerWakeups`). */
  | { kind: "work" }
  /**
   * The idle claim-poll cadence this server's wake-ups make safe, sent to a
   * claiming worker when it identifies (`WorkerWakeups`).
   */
  | { kind: "poll"; intervalMs: number }
  | {
      kind: "error";
      error: "protocol_error" | "frame_too_large";
      message?: string;
    };

/** Close codes the server uses on worker sockets. */
const CLOSE_POLICY_VIOLATION = 1008;
const CLOSE_MESSAGE_TOO_BIG = 1009;
const CLOSE_INTERNAL_ERROR = 1011;
const CLOSE_GOING_AWAY = 1001;
const CLOSE_IDENTIFY_TIMEOUT = 4002;
/** Another live socket already answers for this worker id. */
export const CLOSE_DUPLICATE_WORKER_ID = 4009;
/** Bytes a socket may have queued unsent before sends to it count as failed. */
const BACKPRESSURE_LIMIT_BYTES = 4 * 1024 * 1024;

/** A worker socket identified (`connected: true`) or went away. */
export interface WorkerConnectionEvent {
  readonly workerId: string;
  readonly connected: boolean;
  /** The worker claims queued starts (said so on identify). */
  readonly claimsStarts: boolean;
}

/** Default time a socket has to send `identify` after the upgrade (ms). */
export const DEFAULT_WORKER_IDENTIFY_TIMEOUT_MS = 10_000;

interface WorkerWsData {
  workerId?: string;
  /** Worker id bound to the bearer credential used for the upgrade. */
  expectedWorkerId?: string;
  /** Namespace scope bound to the bearer credential used for the upgrade. */
  credentialNamespaces?: readonly string[];
  /** Identified as claiming queued starts (wake-up target). */
  claimsStarts?: boolean;
  /** Free slots the worker last reported; absent until it does. */
  freeSlots?: number;
  /** Last `pong` arrival time (ms). Updated on pong; checked by heartbeat tick. */
  lastPongAt: number;
  /** Closes the socket if `identify` does not arrive in time. */
  identifyTimer?: TimerHandle;
}

export interface WorkerWebSocketServerConfig {
  /** Ping cadence in ms. Default: 10_000. */
  pingIntervalMs?: number;
  /**
   * Time without a pong after which the server closes the socket. Default:
   * 30_000 (three missed pings at the default cadence). Lower for tests.
   */
  pongTimeoutMs?: number;
  /**
   * Time a socket has to send `identify` after the upgrade before the server
   * closes it (code 4002). Default: `DEFAULT_WORKER_IDENTIFY_TIMEOUT_MS`.
   */
  identifyTimeoutMs?: number;
  /**
   * Optional auth check on the upgrade request. Returns true to allow the
   * upgrade. Pair with the server's `workerAuth` keys for parity with
   * `/rpc/worker`. When omitted, the upgrade is open.
   */
  authorize?: (req: Request) => boolean;
  /** Resolve the worker identity bound to an accepted upgrade credential. */
  identity?: (req: Request) => string | undefined;
  /** Resolve the namespace scope bound to an accepted upgrade credential. */
  namespaces?: (req: Request) => readonly string[] | undefined;
  /**
   * Time source for pong / last-seen stamps, the heartbeat cadence and
   * request reply timeouts. Default: `SystemWallClock`.
   */
  clock?: WallClock;
  /**
   * Largest inbound frame accepted, in bytes. Bun drops larger frames at
   * the transport (`maxPayloadLength`); the handler re-checks. Default:
   * `DEFAULT_MAX_WORKER_FRAME_BYTES` (1 MiB).
   */
  maxFrameBytes?: number;
  /** Reports errors the socket handlers caught. Default: `console.error`. */
  onError?: (message: string, err: unknown) => void;
}

export interface WorkerCommandRequest {
  workerId: string;
  cmd: string;
  args?: unknown;
  /** Reply timeout. Default: 30_000ms. */
  timeoutMs?: number;
}

export class WorkerWebSocketServer {
  /** workerId → socket. A new socket for an id replaces one that went
   * quiet (the worker reconnected); while the old one still answers pings,
   * the new one is refused (two processes share the id). */
  private workers = new Map<string, ServerWebSocket<WorkerWsData>>();
  /** Open sockets that have not identified yet. */
  private unidentified = new Set<ServerWebSocket<WorkerWsData>>();
  /** Pending request/reply futures keyed by requestId. */
  private pending = new Map<
    string,
    {
      /** Socket the command went to; only it may answer. */
      ws: ServerWebSocket<WorkerWsData>;
      resolve: (result: unknown) => void;
      reject: (err: Error) => void;
    }
  >();
  /** Subscribers that want every inbound `frame` from any worker. */
  private frameSubs = new Set<(workerId: string, streamId: string, payload: unknown) => void>();
  /** Subscribers that want connect / disconnect lifecycle events. */
  private connectionSubs = new Set<(event: WorkerConnectionEvent) => void>();
  private readonly pingIntervalMs: number;
  private readonly pongTimeoutMs: number;
  private readonly identifyTimeoutMs: number;
  private readonly authorize?: (req: Request) => boolean;
  private readonly identity?: (req: Request) => string | undefined;
  private readonly namespaces?: (req: Request) => readonly string[] | undefined;
  private readonly clock: WallClock;
  private readonly maxFrameBytes: number;
  private readonly onError: (message: string, err: unknown) => void;
  private heartbeatTimer?: TimerHandle;
  private nextRequestId = 1;
  /** Set by `stop()`: new upgrades are refused until `start()`. */
  private stopped = false;

  constructor(config: WorkerWebSocketServerConfig = {}) {
    this.pingIntervalMs = config.pingIntervalMs ?? 10_000;
    this.pongTimeoutMs = config.pongTimeoutMs ?? 30_000;
    this.identifyTimeoutMs = config.identifyTimeoutMs ?? DEFAULT_WORKER_IDENTIFY_TIMEOUT_MS;
    this.authorize = config.authorize;
    this.identity = config.identity;
    this.namespaces = config.namespaces;
    this.clock = config.clock ?? SystemWallClock;
    this.maxFrameBytes = config.maxFrameBytes ?? DEFAULT_MAX_WORKER_FRAME_BYTES;
    this.onError = config.onError ?? ((message, err) => console.error(message, err));
  }

  /**
   * Wire-up helper for `Bun.serve`. The fetch handler routes upgrade
   * requests on `/ws/worker` to `Bun.serve`'s `server.upgrade(req, ...)`;
   * the websocket handlers run the wire protocol.
   */
  // `Bun.serve`'s server is generic in the WS data type so the structural
  // type would force this method to be generic too. Loosen to `any` —
  // `server.upgrade` is the only call site and it's a thin pass-through.
  // biome-ignore lint/suspicious/noExplicitAny: see comment above
  upgradeIfWorkerWs(params: { req: Request; server: any }): Response | undefined {
    const { req, server } = params;
    const url = new URL(req.url);
    if (!isWorkerWebSocketPath(url.pathname)) return undefined;
    if (this.stopped) return Response.json({ error: "shutting_down" }, { status: 503 });
    if (this.authorize && !this.authorize(req)) {
      return Response.json({ error: "unauthorized_worker" }, { status: 401 });
    }
    const expectedWorkerId = this.identity?.(req);
    const credentialNamespaces = this.namespaces?.(req);
    const data: WorkerWsData = {
      lastPongAt: this.clock.currentTimeMs(),
      ...(expectedWorkerId !== undefined && { expectedWorkerId }),
      ...(credentialNamespaces !== undefined && { credentialNamespaces }),
    };
    const upgraded = server.upgrade(req, { data });
    if (!upgraded) return Response.json({ error: "upgrade_failed" }, { status: 400 });
    return undefined;
  }

  /**
   * Bun websocket handlers. Each one is a crash barrier: nothing a worker
   * sends can throw out of them (Bun exits the process on a throw in a
   * websocket handler).
   */
  websocketHandlers(): WebSocketHandler<WorkerWsData> {
    return {
      maxPayloadLength: this.maxFrameBytes,
      // A slow reader's queue is bounded: past it, `send` reports failure
      // (a wake-up then counts as not sent) instead of buffering more.
      backpressureLimit: BACKPRESSURE_LIMIT_BYTES,
      closeOnBackpressureLimit: false,
      open: (ws) => {
        // Wait for identify before adding to the workers map. Until then
        // the socket exists but isn't routable; it gets dropped on close
        // if identify never arrives.
        ws.data.lastPongAt = this.clock.currentTimeMs();
        if (this.stopped) {
          this.closeQuietly(ws, CLOSE_GOING_AWAY, "server_shutdown");
          return;
        }
        this.unidentified.add(ws);
        ws.data.identifyTimer = this.clock.setTimeout(() => {
          ws.data.identifyTimer = undefined;
          if (!this.unidentified.delete(ws)) return;
          this.closeQuietly(ws, CLOSE_IDENTIFY_TIMEOUT, "identify_timeout");
        }, this.identifyTimeoutMs);
      },
      message: (ws, raw) => {
        try {
          this.handleRaw(ws, raw);
        } catch (err) {
          this.report("[zorya] worker socket message handler failed", err);
          this.closeQuietly(ws, CLOSE_INTERNAL_ERROR, "internal_error");
        }
      },
      close: (ws) => {
        try {
          this.handleClose(ws);
        } catch (err) {
          this.report("[zorya] worker socket close handler failed", err);
        }
      },
    };
  }

  start(): void {
    this.stopped = false;
    if (this.heartbeatTimer) return;
    this.heartbeatTimer = this.clock.setInterval(() => this.tickHeartbeat(), this.pingIntervalMs);
  }

  stop(): void {
    this.stopped = true;
    if (this.heartbeatTimer) {
      this.heartbeatTimer.clear();
      this.heartbeatTimer = undefined;
    }
    // Close all open sockets so workers reconnect when the server comes
    // back. Iterating a copy because close → close handler → workers.delete
    // would mutate the map mid-iteration.
    for (const ws of [...this.workers.values(), ...this.unidentified]) {
      this.clearIdentifyTimer(ws);
      this.closeQuietly(ws, CLOSE_GOING_AWAY, "server_shutdown");
    }
    this.workers.clear();
    this.unidentified.clear();
    for (const { reject } of this.pending.values()) reject(new Error("server_shutdown"));
    this.pending.clear();
  }

  /**
   * Send a request to a specific worker and await its reply. Throws when:
   *   - the worker isn't connected
   *   - the worker disconnects before replying
   *   - the reply times out
   *   - the worker replies with `{ ok: false, error }`.
   */
  async request<T = unknown>(req: WorkerCommandRequest): Promise<T> {
    return this.requestEncoded<T>({
      workerId: req.workerId,
      cmd: req.cmd,
      argsJson: req.args === undefined ? undefined : JSON.stringify(req.args),
      ...(req.timeoutMs !== undefined && { timeoutMs: req.timeoutMs }),
    });
  }

  /**
   * `request` the same command of several workers, serializing `args` once
   * (a large query body is not re-encoded per worker). One promise per
   * worker, settling as `request`'s does.
   */
  requestEach<T = unknown>(params: {
    readonly workerIds: readonly string[];
    readonly cmd: string;
    readonly args?: unknown;
    readonly timeoutMs?: number;
  }): Array<{ readonly workerId: string; readonly reply: Promise<T> }> {
    const argsJson = params.args === undefined ? undefined : JSON.stringify(params.args);
    return params.workerIds.map((workerId) => ({
      workerId,
      reply: this.requestEncoded<T>({
        workerId,
        cmd: params.cmd,
        argsJson,
        ...(params.timeoutMs !== undefined && { timeoutMs: params.timeoutMs }),
      }),
    }));
  }

  private async requestEncoded<T>(req: {
    workerId: string;
    cmd: string;
    /** `args` already JSON-encoded (absent: none). */
    argsJson: string | undefined;
    timeoutMs?: number;
  }): Promise<T> {
    const ws = this.workers.get(req.workerId);
    if (!ws) {
      throw new Error(`Worker "${req.workerId}" is not connected`);
    }
    const requestId = `r-${this.nextRequestId++}`;
    const timeoutMs = req.timeoutMs ?? 30_000;
    const promise = new Promise<T>((resolve, reject) => {
      const timer = this.clock.setTimeout(() => {
        if (this.pending.delete(requestId)) {
          reject(new Error(`Worker "${req.workerId}" request "${req.cmd}" timed out`));
        }
      }, timeoutMs);
      this.pending.set(requestId, {
        ws,
        resolve: (result) => {
          timer.clear();
          resolve(result as T);
        },
        reject: (err) => {
          timer.clear();
          reject(err);
        },
      });
    });
    // The frame `{ kind, requestId, cmd, args }` with the encoded args spliced in.
    const head = JSON.stringify({ kind: "cmd", requestId, cmd: req.cmd });
    const frame =
      req.argsJson === undefined ? head : `${head.slice(0, -1)},"args":${req.argsJson}}`;
    try {
      ws.send(frame);
    } catch (err) {
      this.pending.delete(requestId);
      throw err instanceof Error ? err : new Error(String(err));
    }
    return promise;
  }

  /**
   * Push a one-way command to a worker. Returns `false` when the worker
   * isn't connected. Used by callers that don't need a reply (heartbeats,
   * shutdown signals, stream-stop notices).
   */
  send(params: { workerId: string; message: WorkerWsOutbound }): boolean {
    const { workerId, message } = params;
    const ws = this.workers.get(workerId);
    if (!ws) return false;
    try {
      // Bun: bytes sent, -1 queued under backpressure, 0 dropped.
      return ws.send(JSON.stringify(message)) !== 0;
    } catch {
      return false;
    }
  }

  /** Subscribe to inbound `frame` messages across every worker. */
  onFrame(handler: (workerId: string, streamId: string, payload: unknown) => void): () => void {
    this.frameSubs.add(handler);
    return () => {
      this.frameSubs.delete(handler);
    };
  }

  /** Subscribe to worker connect / disconnect transitions. */
  onConnection(handler: (event: WorkerConnectionEvent) => void): () => void {
    this.connectionSubs.add(handler);
    return () => {
      this.connectionSubs.delete(handler);
    };
  }

  /** Open sockets, identified or not. */
  openSocketCount(): number {
    return this.workers.size + this.unidentified.size;
  }

  /** Whether the server has a live socket for this worker. */
  isConnected(workerId: string): boolean {
    return this.workers.has(workerId);
  }

  /** Snapshot of every currently connected worker id. */
  connectedWorkers(): string[] {
    return [...this.workers.keys()];
  }

  /** Connected workers whose upgrade credential allows `namespace`. */
  workersForNamespace(namespace: string | undefined): string[] {
    const out: string[] = [];
    for (const [workerId, ws] of this.workers) {
      const scope = ws.data.credentialNamespaces;
      if (
        scope === undefined ||
        scope.includes("*") ||
        (namespace !== undefined && scope.includes(namespace))
      ) {
        out.push(workerId);
      }
    }
    return out;
  }

  /** Number of identified worker sockets. */
  connectedCount(): number {
    return this.workers.size;
  }

  /** Connected workers that identified as claiming queued starts. */
  claimingWorkers(): string[] {
    const out: string[] = [];
    for (const [workerId, ws] of this.workers) if (ws.data.claimsStarts) out.push(workerId);
    return out;
  }

  /** Free slots `workerId` last reported; `undefined` when it never did or is not connected. */
  freeSlots(workerId: string): number | undefined {
    return this.workers.get(workerId)?.data.freeSlots;
  }

  // -------------------------------------------------------------------------
  // Internal
  // -------------------------------------------------------------------------

  private handleRaw(ws: ServerWebSocket<WorkerWsData>, raw: string | Buffer): void {
    const size = typeof raw === "string" ? Buffer.byteLength(raw, "utf8") : raw.byteLength;
    if (size > this.maxFrameBytes) {
      this.reject(ws, {
        error: "frame_too_large",
        code: CLOSE_MESSAGE_TOO_BIG,
        message: `Frame exceeds ${this.maxFrameBytes} bytes`,
      });
      return;
    }
    const text = typeof raw === "string" ? raw : new TextDecoder().decode(raw);
    let decoded: unknown;
    try {
      decoded = JSON.parse(text);
    } catch {
      this.reject(ws, {
        error: "protocol_error",
        message: "Frame is not valid JSON",
      });
      return;
    }
    const parsed = WorkerWsInboundSchema.safeParse(decoded);
    if (!parsed.success) {
      this.reject(ws, {
        error: "protocol_error",
        message: "Unrecognized worker message",
      });
      return;
    }
    this.handleInbound(ws, parsed.data);
  }

  /** Tell the worker why, then close its socket. */
  private reject(
    ws: ServerWebSocket<WorkerWsData>,
    params: {
      error: "protocol_error" | "frame_too_large";
      message: string;
      code?: number;
    },
  ): void {
    const out: WorkerWsOutbound = {
      kind: "error",
      error: params.error,
      message: params.message,
    };
    try {
      ws.send(JSON.stringify(out));
    } catch {
      /* socket already gone */
    }
    this.closeQuietly(ws, params.code ?? CLOSE_POLICY_VIOLATION, params.error);
  }

  private closeQuietly(ws: ServerWebSocket<WorkerWsData>, code: number, reason: string): void {
    try {
      ws.close(code, reason);
    } catch {
      /* already closed */
    }
  }

  private report(message: string, err: unknown): void {
    try {
      this.onError(message, err);
    } catch {
      /* a broken reporter must not break the barrier */
    }
  }

  private clearIdentifyTimer(ws: ServerWebSocket<WorkerWsData>): void {
    ws.data.identifyTimer?.clear();
    ws.data.identifyTimer = undefined;
  }

  private handleClose(ws: ServerWebSocket<WorkerWsData>): void {
    this.clearIdentifyTimer(ws);
    this.unidentified.delete(ws);
    // Commands in flight on this socket can no longer be answered.
    for (const [requestId, entry] of this.pending) {
      if (entry.ws !== ws) continue;
      this.pending.delete(requestId);
      entry.reject(new Error(`Worker "${ws.data.workerId ?? "unidentified"}" disconnected`));
    }
    this.forget(ws);
  }

  /**
   * Drop the socket's worker-id entry and announce the disconnect — only
   * while the entry still points at this socket: a reconnect that beat
   * the close event keeps its own.
   */
  private forget(ws: ServerWebSocket<WorkerWsData>): void {
    const workerId = ws.data.workerId;
    if (!workerId || this.workers.get(workerId) !== ws) return;
    this.workers.delete(workerId);
    for (const sub of this.connectionSubs) {
      try {
        sub({
          workerId,
          connected: false,
          claimsStarts: ws.data.claimsStarts === true,
        });
      } catch {
        /* swallow */
      }
    }
  }

  /** The socket answered a ping recently: its worker is still there. */
  private isLive(ws: ServerWebSocket<WorkerWsData>): boolean {
    return this.clock.currentTimeMs() - ws.data.lastPongAt <= 2 * this.pingIntervalMs;
  }

  private handleInbound(ws: ServerWebSocket<WorkerWsData>, msg: WorkerWsInbound): void {
    switch (msg.kind) {
      case "identify": {
        if (ws.data.expectedWorkerId && ws.data.expectedWorkerId !== msg.workerId) {
          this.reject(ws, {
            error: "protocol_error",
            message: "Worker identity does not match the authenticated credential",
          });
          return;
        }
        this.clearIdentifyTimer(ws);
        this.unidentified.delete(ws);
        const prior = this.workers.get(msg.workerId);
        if (prior && prior !== ws && this.isLive(prior)) {
          // Another socket for this id still answers pings: two worker
          // processes share the id. Replacing it would have each evict
          // the other in a loop; refuse the newcomer instead.
          this.report(
            `[worker-ws] refused a second socket for worker "${msg.workerId}": ` +
              "another live socket already uses this id (give each worker process its own workerId)",
            undefined,
          );
          this.forget(ws);
          this.closeQuietly(ws, CLOSE_DUPLICATE_WORKER_ID, "duplicate_worker_id");
          return;
        }
        // The same socket identifying again under another id: its old
        // entry goes, so the old id stops routing here.
        if (ws.data.workerId !== undefined && ws.data.workerId !== msg.workerId) this.forget(ws);
        ws.data.workerId = msg.workerId;
        ws.data.claimsStarts = msg.claimsStarts === true;
        if (msg.freeSlots === undefined) delete ws.data.freeSlots;
        else ws.data.freeSlots = msg.freeSlots;
        // Replace a prior socket that went quiet (the worker reconnected
        // before the old one's close arrived). It hits its close handler
        // later but won't evict the new entry: that checks `existing === ws`.
        if (prior && prior !== ws) {
          try {
            prior.close(4000, "replaced");
          } catch {
            /* swallow */
          }
        }
        this.workers.set(msg.workerId, ws);
        for (const sub of this.connectionSubs) {
          try {
            sub({
              workerId: msg.workerId,
              connected: true,
              claimsStarts: msg.claimsStarts === true,
            });
          } catch {
            /* swallow */
          }
        }
        return;
      }
      case "pong":
        ws.data.lastPongAt = this.clock.currentTimeMs();
        return;
      case "slots":
        if (ws.data.workerId !== undefined) ws.data.freeSlots = msg.free;
        return;
      case "frame": {
        if (!ws.data.workerId) return; // unidentified frame — ignore
        for (const sub of this.frameSubs) {
          try {
            sub(ws.data.workerId, msg.streamId, msg.payload);
          } catch {
            /* swallow */
          }
        }
        return;
      }
      case "reply": {
        const pending = this.pending.get(msg.requestId);
        // Stale, unknown, or answered by a socket the command didn't go to.
        if (!pending || pending.ws !== ws) return;
        this.pending.delete(msg.requestId);
        if (msg.ok) pending.resolve(msg.result);
        else pending.reject(new Error(msg.error));
        return;
      }
    }
  }

  private tickHeartbeat(): void {
    const now = this.clock.currentTimeMs();
    const ping: WorkerWsOutbound = { kind: "ping" };
    for (const ws of [...this.workers.values()]) {
      if (now - ws.data.lastPongAt > this.pongTimeoutMs) {
        // Worker hasn't pong'd in too long — close, the worker will
        // reconnect.
        try {
          ws.close(4001, "heartbeat_timeout");
        } catch {
          /* swallow */
        }
        continue;
      }
      try {
        ws.send(JSON.stringify(ping));
      } catch {
        /* swallow — close handler will clean up */
      }
    }
  }
}
