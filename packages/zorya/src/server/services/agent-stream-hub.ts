// ---------------------------------------------------------------------------
// AgentStreamHub — bridges WS frames from workers to SSE clients on the
// dashboard side.
//
// Architecture:
//
//   browser ──SSE── ZoryaServer ──WS── worker
//        GET /api/runs/:id/agent-stream         agent turn events
//
// On SSE connect:
//   1. Mint a streamId: a random UUID, so an id is never handed out twice —
//      not by another instance, and not by this one after a restart. A
//      worker still sending frames of a stream some other instance opened
//      cannot land them on a stream here.
//   2. Ask every connected worker authorized for the run namespace
//      `cmd: agent-stream-start { streamId, workflowId }`. The one hosting it answers `hosted: true`
//      and starts forwarding session events as `frame { streamId, payload }`
//      over the existing WS. A worker that connects while the stream is
//      open is asked too.
//   3. A frame is forwarded to the stream's SSE sinks only when it comes
//      from a worker that answered `hosted: true` for that stream on its
//      current connection (multiple browser tabs on the same run all fan
//      out from one worker source).
//   4. Once every connected worker has answered and none hosts the run,
//      the sinks get a `no-host` event with the reason — `no-workers`
//      (none connected to this instance), `not-hosted` (each said no: the
//      run is on a worker attached to another instance, on none, or the
//      worker has not registered its stream yet), `unanswered` (some did
//      not answer in time) — so a client can fall back (poll, reconnect,
//      retry on another instance). A `hosted` event follows if a host
//      shows up later (a worker connecting to this instance). A sink that
//      joins a stream already decided gets the decision at once.
//
// On SSE disconnect:
//   1. Broadcast `cmd: agent-stream-stop { streamId }` so the hosting
//      worker tears down its bus subscription.
//   2. Drop the SSE sink.
//
// The hub is generic — payloads are `unknown`; the wire schema for a
// specific stream type (agent SessionEvent, future workflow lifecycle
// stream, etc.) is the producer's contract with its consumer. This keeps
// the hub free of @promin/agent imports.
// ---------------------------------------------------------------------------

import type { WorkerWebSocketServer } from "./worker-ws-server.ts";

/** A single SSE client subscribed to a stream. */
export interface StreamSink {
  /** Push one event to the client. */
  push(event: { type: string; data: unknown }): void;
  /** Close the SSE connection. */
  close(): void;
}

/** How long a worker has to answer whether it hosts a stream's workflow. */
const HOSTED_REPLY_TIMEOUT_MS = 10_000;

/** Why no worker on this instance hosts a stream's run (the `no-host` event). */
export type AgentStreamNoHostReason = "no-workers" | "not-hosted" | "unanswered";

/** Whether a stream has a host: still asking, found one, or found none (and why). */
type HostState =
  | { readonly kind: "asking" }
  | { readonly kind: "hosted" }
  | { readonly kind: "no-host"; readonly reason: AgentStreamNoHostReason };

/** One worker's answer to `agent-stream-start`. */
type HostAnswer = "hosted" | "not-hosted" | "unanswered";

export class AgentStreamHub {
  /** streamId → workflow identity. Stable for the life of an SSE connection. */
  private streams = new Map<string, { workflowId: string; namespace?: string }>();
  /** streamId → set of subscribed SSE sinks. */
  private sinks = new Map<string, Set<StreamSink>>();
  /** streamId → workers that said they host its workflow, on their current connection. */
  private sources = new Map<string, Set<string>>();
  /** streamId → whether it has a host. */
  private hostStates = new Map<string, HostState>();
  private unsubFrame?: () => void;
  private unsubConnection?: () => void;

  constructor(private readonly workerWs: WorkerWebSocketServer) {}

  /**
   * Wire the hub to the WS frame stream. Idempotent — safe to call from
   * `ZoryaServer.listen`.
   */
  start(): void {
    if (this.unsubFrame) return;
    this.unsubFrame = this.workerWs.onFrame((workerId, streamId, payload) => {
      // Only the worker that hosts the stream's workflow may feed it.
      if (!this.sources.get(streamId)?.has(workerId)) return;
      const subs = this.sinks.get(streamId);
      if (!subs || subs.size === 0) return;
      for (const sink of subs) {
        try {
          sink.push({ type: "agent-event", data: payload });
        } catch {
          // Drop misbehaving sink — preserves the rest.
          subs.delete(sink);
        }
      }
    });
    this.unsubConnection = this.workerWs.onConnection(({ workerId, connected }) => {
      // A new connection starts with no streams: what the worker said on
      // its previous socket no longer counts, and it is asked again.
      for (const hosts of this.sources.values()) hosts.delete(workerId);
      if (!connected) return;
      for (const [streamId, stream] of this.streams) {
        if (!this.workerWs.workersForNamespace(stream.namespace).includes(workerId)) continue;
        void this.askWorker({ workerId, streamId, ...stream });
      }
    });
  }

  stop(): void {
    if (this.unsubFrame) {
      this.unsubFrame();
      this.unsubFrame = undefined;
    }
    if (this.unsubConnection) {
      this.unsubConnection();
      this.unsubConnection = undefined;
    }
    for (const subs of this.sinks.values()) {
      for (const sink of subs) {
        try {
          sink.close();
        } catch {
          /* swallow */
        }
      }
    }
    this.sinks.clear();
    this.streams.clear();
    this.sources.clear();
    this.hostStates.clear();
  }

  /**
   * Subscribe an SSE sink to a workflow's agent stream. Returns an
   * unsubscribe function. On first subscriber for a workflow, the hub
   * asks every connected worker to start the stream; subsequent
   * subscribers reuse the existing stream.
   */
  subscribe(params: { workflowId: string; namespace?: string; sink: StreamSink }): () => void {
    const { workflowId, namespace, sink } = params;
    const streamId =
      this.findExistingStreamId(workflowId) ?? this.openStream({ workflowId, namespace });
    let subs = this.sinks.get(streamId);
    if (!subs) {
      subs = new Set();
      this.sinks.set(streamId, subs);
    }
    subs.add(sink);
    // Joining a stream already decided: tell this sink at once.
    const state = this.hostStates.get(streamId);
    if (state && state.kind !== "asking") {
      this.pushTo({ sink, event: hostEvent({ workflowId, state }) });
    }

    return () => {
      const set = this.sinks.get(streamId);
      if (!set) return;
      set.delete(sink);
      if (set.size === 0) {
        this.sinks.delete(streamId);
        const stream = this.streams.get(streamId);
        this.streams.delete(streamId);
        this.sources.delete(streamId);
        this.hostStates.delete(streamId);
        for (const workerId of this.workerWs.workersForNamespace(stream?.namespace)) {
          this.workerWs.send({
            workerId,
            message: {
              kind: "cmd",
              requestId: "fire-and-forget",
              cmd: "agent-stream-stop",
              args: { streamId },
            },
          });
        }
      }
    };
  }

  // -------------------------------------------------------------------------
  // Internal
  // -------------------------------------------------------------------------

  private findExistingStreamId(workflowId: string): string | undefined {
    for (const [sid, stream] of this.streams) {
      if (stream.workflowId === workflowId) return sid;
    }
    return undefined;
  }

  private openStream(params: { workflowId: string; namespace?: string }): string {
    const streamId = crypto.randomUUID();
    this.streams.set(streamId, params);
    this.sources.set(streamId, new Set());
    const workers = this.workerWs.workersForNamespace(params.namespace);
    if (workers.length === 0) {
      this.hostStates.set(streamId, { kind: "no-host", reason: "no-workers" });
      return streamId;
    }
    this.hostStates.set(streamId, { kind: "asking" });
    void Promise.all(
      workers.map((workerId) => this.askWorker({ workerId, streamId, ...params })),
    ).then((answers) => {
      if (this.hostStates.get(streamId)?.kind !== "asking") return; // closed, or hosted
      this.decide({
        streamId,
        state: {
          kind: "no-host",
          reason: answers.includes("unanswered") ? "unanswered" : "not-hosted",
        },
      });
    });
    return streamId;
  }

  /**
   * Ask one worker to start the stream. A worker that answers
   * `hosted: true` becomes a source of it (and the stream's sinks hear
   * `hosted` the first time); anything else (not hosted, no answer, gone)
   * leaves it out.
   */
  private async askWorker(params: {
    workerId: string;
    streamId: string;
    workflowId: string;
    namespace?: string;
  }): Promise<HostAnswer> {
    const { workerId, streamId, workflowId, namespace } = params;
    let reply: { hosted?: unknown } | undefined;
    try {
      reply = await this.workerWs.request<{ hosted?: unknown }>({
        workerId,
        cmd: "agent-stream-start",
        args: { streamId, workflowId },
        timeoutMs: HOSTED_REPLY_TIMEOUT_MS,
      });
    } catch {
      return "unanswered"; // not connected, timed out or failed
    }
    if (reply?.hosted !== true) return "not-hosted";
    // The stream may have closed, or the worker reconnected, meanwhile.
    const sources = this.sources.get(streamId);
    if (!sources || !this.workerWs.workersForNamespace(namespace).includes(workerId)) {
      return "unanswered";
    }
    sources.add(workerId);
    if (this.hostStates.get(streamId)?.kind !== "hosted") {
      this.decide({ streamId, state: { kind: "hosted" } });
    }
    return "hosted";
  }

  /** Record whether `streamId` has a host and tell its sinks. */
  private decide(params: { streamId: string; state: HostState }): void {
    const { streamId, state } = params;
    const workflowId = this.streams.get(streamId)?.workflowId;
    if (!workflowId) return;
    this.hostStates.set(streamId, state);
    const event = hostEvent({ workflowId, state });
    for (const sink of this.sinks.get(streamId) ?? []) this.pushTo({ sink, event });
  }

  private pushTo(params: { sink: StreamSink; event: { type: string; data: unknown } }): void {
    try {
      params.sink.push(params.event);
    } catch {
      // A misbehaving sink must not break the others.
    }
  }
}

/** The SSE event telling a client whether the run has a host. */
function hostEvent(params: { workflowId: string; state: HostState }): {
  type: string;
  data: unknown;
} {
  const { workflowId, state } = params;
  return state.kind === "no-host"
    ? { type: "no-host", data: { workflowId, reason: state.reason } }
    : { type: "hosted", data: { workflowId } };
}
