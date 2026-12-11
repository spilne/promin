// ---------------------------------------------------------------------------
// Agent event streaming — end-to-end through ZoryaServer.
//
// Browser ──SSE── Server ──WS── Worker
//   /api/runs/:id/agent-stream         worker.streams[workflowId]
//
// Boots a ZoryaServer on a real port, opens a worker WS, registers a
// stream source on the worker (a tiny event emitter standing in for
// SessionEventBus), then opens an SSE connection from a "browser" via
// fetch + ReadableStream parsing (the shape ChatGPT / Claude.ai use).
//
// Pins:
//   - The hub broadcasts `agent-stream-start` to workers when the SSE
//     opens. The worker subscribes to its registered stream.
//   - Events emitted on the source land on the SSE client as
//     `event: agent-event` lines.
//   - Disconnecting the SSE client triggers `agent-stream-stop` to the
//     worker, which tears down the source subscription.
//   - The client hears `hosted` once a worker hosts the run, or `no-host`
//     with the reason once none does.
// ---------------------------------------------------------------------------

import { describe, it, expect } from "bun:test";
import { InMemoryWorkflowStorage, createWorkflowRunner } from "@promin/workflow";
import { WorkerControlSocket, ZoryaClient, ZoryaWorker } from "@promin/zorya-client";
import { ZoryaServer } from "../../server/server.ts";
import { LocalWorkflows } from "../../index.ts";

function listenServer(storage = new InMemoryWorkflowStorage()): {
  server: ZoryaServer;
  url: string;
  close: () => void;
} {
  const server = new ZoryaServer({
    insecure: true,
    sseIntervalMs: 10,
    workflows: new LocalWorkflows({
      storage,
      runner: createWorkflowRunner({ storage }),
      definitions: {},
      sleepScanIntervalMs: 0,
    }),
  });
  const handle = server.listen({ port: 0, hostname: "127.0.0.1" });
  return {
    server,
    url: `http://127.0.0.1:${handle.port}`,
    close: () => handle.stop(),
  };
}

async function waitFor<T>(
  fn: () => T | Promise<T>,
  predicate: (v: T) => boolean,
  timeoutMs = 2_000,
): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    const v = await fn();
    if (predicate(v)) return v;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`waitFor timed out after ${timeoutMs}ms`);
}

/** Tiny stand-in for SessionEventBus — same subscribe/emit shape. */
function makeBus<T>(): {
  emit: (event: T) => void;
  subscribe: (observer: (event: T) => void) => () => void;
} {
  const subs = new Set<(event: T) => void>();
  return {
    emit: (event) => {
      for (const fn of subs) fn(event);
    },
    subscribe: (fn) => {
      subs.add(fn);
      return () => subs.delete(fn);
    },
  };
}

/** Parse a `text/event-stream` body, yielding `{ event, data }` per record. */
async function* readSSE(
  body: ReadableStream<Uint8Array>,
): AsyncGenerator<{ event: string; data: string }> {
  const reader = body.getReader();
  const dec = new TextDecoder();
  let buf = "";
  while (true) {
    const { done, value } = await reader.read();
    if (done) return;
    buf += dec.decode(value, { stream: true });
    // SSE records are separated by a blank line. Loop while we have one.
    let sep = buf.indexOf("\n\n");
    while (sep !== -1) {
      const record = buf.slice(0, sep);
      buf = buf.slice(sep + 2);
      sep = buf.indexOf("\n\n");
      let event = "message";
      let data = "";
      for (const line of record.split("\n")) {
        if (line.startsWith("event: ")) event = line.slice(7);
        else if (line.startsWith("data: "))
          data = data ? data + "\n" + line.slice(6) : line.slice(6);
      }
      yield { event, data };
    }
  }
}

describe("Agent event streaming — server SSE relayed from worker WS frames", () => {
  it("broadcasts stream-start, fans events through, tears down on disconnect", async () => {
    const { server, url, close } = listenServer();
    try {
      // 1. Worker connects + registers a stream for workflow "wf-stream-1".
      const ws = new WorkerControlSocket({
        url,
        workerId: "w-stream-1",
        reconnectDelayMs: 50,
      });
      ws.start();
      await waitFor(
        () => server.workerWs.connectedWorkers(),
        (xs) => xs.includes("w-stream-1"),
      );

      // Stream source — when the server sends `agent-stream-start`, the
      // worker subscribes here and forwards each emit as a WS frame.
      const bus = makeBus<{ type: string; payload?: unknown }>();
      const subs = new Set<(event: unknown) => void>();
      ws.onCommand("agent-stream-start", (args) => {
        const { streamId, workflowId } = args as {
          streamId: string;
          workflowId: string;
        };
        if (workflowId !== "wf-stream-1") return { hosted: false };
        const observer = (event: unknown) => {
          ws.sendFrame(streamId, event);
        };
        subs.add(observer);
        const unsub = bus.subscribe((e) => observer(e));
        // Map the server-assigned streamId to the unsub for stop.
        cleanups.set(streamId, () => {
          unsub();
          subs.delete(observer);
        });
        return { hosted: true };
      });
      const cleanups = new Map<string, () => void>();
      ws.onCommand("agent-stream-stop", (args) => {
        const { streamId } = args as { streamId: string };
        cleanups.get(streamId)?.();
        cleanups.delete(streamId);
        return { ok: true };
      });

      // 2. Browser-side: open the SSE endpoint via fetch + ReadableStream
      // parsing (same pattern ChatGPT / Claude.ai use to consume their
      // chat streams).
      const ac = new AbortController();
      const sseRes = await fetch(`${url}/api/runs/wf-stream-1/agent-stream`, {
        signal: ac.signal,
      });
      expect(sseRes.ok).toBe(true);
      expect(sseRes.headers.get("content-type")).toContain("text/event-stream");

      const events: Array<{ event: string; data: string }> = [];
      const sseIter = readSSE(sseRes.body!);

      // First record: the immediate `ready` event so proxies don't buffer.
      const ready = await sseIter.next();
      expect(ready.done).toBe(false);
      events.push(ready.value!);
      expect(ready.value!.event).toBe("ready");
      expect(JSON.parse(ready.value!.data)).toEqual({
        workflowId: "wf-stream-1",
      });

      // 3. The server should have broadcasted stream-start by now. Emit
      // events on the bus and watch them arrive over SSE.
      // Brief wait so the WS reply path settles.
      await waitFor(
        () => subs.size,
        (n) => n >= 1,
      );
      const hosted = await sseIter.next();
      expect(hosted.value!.event).toBe("hosted");
      expect(JSON.parse(hosted.value!.data)).toEqual({
        workflowId: "wf-stream-1",
      });

      bus.emit({ type: "token.delta", payload: { delta: "Hello" } });
      bus.emit({ type: "token.delta", payload: { delta: " world" } });
      bus.emit({ type: "turn.end", payload: { answer: "Hello world" } });

      for (let i = 0; i < 3; i++) {
        const next = await sseIter.next();
        expect(next.done).toBe(false);
        events.push(next.value!);
        expect(next.value!.event).toBe("agent-event");
      }
      expect(events.slice(1).map((e) => JSON.parse(e.data))).toEqual([
        { type: "token.delta", payload: { delta: "Hello" } },
        { type: "token.delta", payload: { delta: " world" } },
        { type: "turn.end", payload: { answer: "Hello world" } },
      ]);

      // 4. Disconnect the SSE — server should fire stream-stop, worker
      // tears down the bus subscription.
      // Release the reader so the ReadableStream isn't locked, then
      // cancel — same pattern as `EventSource.close()`.
      ac.abort();
      await waitFor(
        () => subs.size,
        (n) => n === 0,
        3_000,
      );
      expect(subs.size).toBe(0);

      await ws.stop();
    } finally {
      close();
    }
  });

  it("drops frames from a worker that does not host the run: a viewer never sees another run's events", async () => {
    const { server, url, close } = listenServer();
    try {
      // The worker hosts run X only. It still carries a stream of X from an
      // earlier connection (to an instance that has since restarted), and
      // keeps sending its frames under the id that instance gave it.
      const ws = new WorkerControlSocket({
        url,
        workerId: "w-other",
        reconnectDelayMs: 50,
      });
      const asked: Array<{ streamId: string; workflowId: string }> = [];
      ws.onCommand("agent-stream-start", (args) => {
        asked.push(args as { streamId: string; workflowId: string });
        return { hosted: false };
      });
      ws.onCommand("agent-stream-stop", () => ({ ok: true }));
      ws.start();
      await waitFor(
        () => server.workerWs.connectedWorkers(),
        (xs) => xs.includes("w-other"),
      );

      const ac = new AbortController();
      const viewer = await fetch(`${url}/api/runs/run-Y/agent-stream`, {
        signal: ac.signal,
      });
      const iter = readSSE(viewer.body!);
      expect((await iter.next()).value!.event).toBe("ready");
      await waitFor(
        () => asked.length,
        (n) => n === 1,
      );
      const streamOfY = asked[0]!.streamId;

      // Stale ids of the form a restarted instance would hand out again, and
      // even run Y's own stream id: this worker said it does not host Y.
      for (const streamId of ["s-1", "s-2", streamOfY]) {
        ws.sendFrame(streamId, {
          type: "token.delta",
          payload: { delta: "secret of run X" },
        });
      }
      // A second worker that does host Y delivers; its frame is the first thing the viewer gets.
      const host = new WorkerControlSocket({
        url,
        workerId: "w-host",
        reconnectDelayMs: 50,
      });
      let hostStream: string | undefined;
      host.onCommand("agent-stream-start", (args) => {
        const { streamId, workflowId } = args as {
          streamId: string;
          workflowId: string;
        };
        if (workflowId !== "run-Y") return { hosted: false };
        hostStream = streamId;
        return { hosted: true };
      });
      host.onCommand("agent-stream-stop", () => ({ ok: true }));
      host.start();
      // A worker that connects while a stream is open is asked for it too.
      await waitFor(
        () => hostStream,
        (id) => id !== undefined,
      );
      await waitFor(
        () =>
          host.sendFrame(hostStream!, {
            type: "token.delta",
            payload: { delta: "from Y" },
          }),
        (sent) => sent,
      );
      // Told no worker here hosts it, then that one does.
      const noHost = await iter.next();
      expect(noHost.value!.event).toBe("no-host");
      expect(JSON.parse(noHost.value!.data)).toEqual({
        workflowId: "run-Y",
        reason: "not-hosted",
      });
      expect((await iter.next()).value!.event).toBe("hosted");
      const first = await iter.next();
      expect(first.value!.event).toBe("agent-event");
      expect(JSON.parse(first.value!.data)).toEqual({
        type: "token.delta",
        payload: { delta: "from Y" },
      });

      ac.abort();
      await ws.stop();
      await host.stop();
    } finally {
      close();
    }
  });

  it("a worker drops its stream subscriptions when its socket goes away", async () => {
    const storage = new InMemoryWorkflowStorage();
    const server = new ZoryaServer({
      insecure: true,
      workflows: new LocalWorkflows({
        storage,
        runner: createWorkflowRunner({ storage }),
        definitions: {},
        sleepScanIntervalMs: 0,
      }),
      remoteWorkers: {},
      logger: { log: () => {}, warn: () => {}, error: () => {} },
    });
    const handle = server.listen({ port: 0, hostname: "127.0.0.1" });
    const url = `http://127.0.0.1:${handle.port}`;
    const worker = new ZoryaWorker({
      client: new ZoryaClient({ url, retry: { maxElapsedMs: 200 } }),
      workflows: [],
      workerId: "w-drops",
      pollWorkflowStarts: false,
      onError: () => {},
    });
    try {
      const bus = makeBus<unknown>();
      let subscribed = 0;
      worker.registerStream("run-X", (observer) => {
        subscribed++;
        const unsubscribe = bus.subscribe(observer);
        return () => {
          subscribed--;
          unsubscribe();
        };
      });
      worker.start();
      await waitFor(
        () => server.workerWs.connectedWorkers(),
        (xs) => xs.includes("w-drops"),
      );
      // A viewer that never unsubscribes: no agent-stream-stop is ever sent.
      server.agentStreamHub.subscribe({
        workflowId: "run-X",
        sink: { push: () => {}, close: () => {} },
      });
      await waitFor(
        () => subscribed,
        (n) => n === 1,
      );

      // The instance goes away; the worker is left holding the stream.
      await server.stop();
      await waitFor(
        () => subscribed,
        (n) => n === 0,
        5_000,
      );
      expect(subscribed).toBe(0);
    } finally {
      await worker.stop({ timeoutMs: 0 }).catch(() => {});
      await server.stop().catch(() => {});
    }
  });

  it("gives every stream an id no other instance or restart will hand out", async () => {
    const a = listenServer();
    const b = listenServer();
    try {
      const ids: string[] = [];
      for (const { server, url } of [a, b]) {
        const ws = new WorkerControlSocket({
          url,
          workerId: "w-ids",
          reconnectDelayMs: 50,
        });
        ws.onCommand("agent-stream-start", (args) => {
          ids.push((args as { streamId: string }).streamId);
          return { hosted: false };
        });
        ws.start();
        await waitFor(
          () => server.workerWs.connectedWorkers(),
          (xs) => xs.includes("w-ids"),
        );
        const ac = new AbortController();
        const res = await fetch(`${url}/api/runs/run-1/agent-stream`, {
          signal: ac.signal,
        });
        await readSSE(res.body!).next();
        await waitFor(
          () => ids.length,
          (n) => n === (server === a.server ? 1 : 2),
        );
        ac.abort();
        await ws.stop();
      }
      // Two fresh instances, each opening its first stream.
      expect(ids[0]).not.toBe(ids[1]);
      for (const id of ids) expect(id.length).toBeGreaterThanOrEqual(32);
    } finally {
      a.close();
      b.close();
    }
  });

  it("tells a client that no worker is connected to host the run", async () => {
    const { url, close } = listenServer();
    try {
      const ac = new AbortController();
      const sseRes = await fetch(`${url}/api/runs/no-such-workflow/agent-stream`, {
        signal: ac.signal,
      });
      expect(sseRes.ok).toBe(true);
      const iter = readSSE(sseRes.body!);
      // Should still get the `ready` event.
      const first = await iter.next();
      expect(first.done).toBe(false);
      expect(first.value!.event).toBe("ready");
      const noHost = await iter.next();
      expect(noHost.value!.event).toBe("no-host");
      expect(JSON.parse(noHost.value!.data)).toEqual({
        workflowId: "no-such-workflow",
        reason: "no-workers",
      });
      // A second viewer of the same run hears the decision at once.
      const second = await fetch(`${url}/api/runs/no-such-workflow/agent-stream`, {
        signal: ac.signal,
      });
      const iter2 = readSSE(second.body!);
      expect((await iter2.next()).value!.event).toBe("ready");
      expect((await iter2.next()).value!.event).toBe("no-host");
      ac.abort();
    } finally {
      close();
    }
  });

  it("tells a client its run is unanswered when a worker fails to reply", async () => {
    const { server, url, close } = listenServer();
    try {
      const ws = new WorkerControlSocket({
        url,
        workerId: "w-fails",
        reconnectDelayMs: 50,
      });
      ws.onCommand("agent-stream-start", () => {
        throw new Error("boom");
      });
      ws.onCommand("agent-stream-stop", () => ({ ok: true }));
      ws.start();
      await waitFor(
        () => server.workerWs.connectedWorkers(),
        (xs) => xs.includes("w-fails"),
      );
      const ac = new AbortController();
      const res = await fetch(`${url}/api/runs/run-Z/agent-stream`, {
        signal: ac.signal,
      });
      const iter = readSSE(res.body!);
      expect((await iter.next()).value!.event).toBe("ready");
      const noHost = await iter.next();
      expect(JSON.parse(noHost.value!.data)).toEqual({
        workflowId: "run-Z",
        reason: "unanswered",
      });
      ac.abort();
      await ws.stop();
    } finally {
      close();
    }
  });

  it("replays and resumes worker events from shared storage without a local worker socket", async () => {
    const storage = new InMemoryWorkflowStorage();
    await storage.createWorkflow({
      workflowId: "remote-agent-run",
      workflowName: "remote-agent",
      input: {},
      runSource: "agent",
      runSourceId: "worker-a",
      metadata: {
        "promin.agentStreamProtocol": 1,
        "promin.agentStreamBytes": 200,
      },
    });
    await storage.appendStreamChunk({
      workflowId: "remote-agent-run",
      streamId: "worker-agent-events",
      appendedBy: "external",
      payload: {
        protocol: 1,
        events: [
          { type: "token.delta", delta: "hello" },
          { type: "turn.end", answer: "hello" },
        ],
        bytes: 200,
      },
    });
    await storage.completeWorkflow({
      workflowId: "remote-agent-run",
      result: { ok: true },
    });
    const { url, close } = listenServer(storage);
    try {
      const initial = await fetch(`${url}/api/runs/remote-agent-run/agent-stream`);
      const events = readSSE(initial.body!);
      expect((await events.next()).value?.event).toBe("ready");
      const first = (await events.next()).value!;
      const second = (await events.next()).value!;
      expect(first).toMatchObject({ event: "agent-event" });
      expect(JSON.parse(first.data)).toMatchObject({
        type: "token.delta",
        delta: "hello",
      });
      expect(JSON.parse(second.data)).toMatchObject({
        type: "turn.end",
        answer: "hello",
      });
      expect((await events.next()).done).toBe(true);

      const resumed = await fetch(`${url}/api/runs/remote-agent-run/agent-stream`, {
        headers: { "last-event-id": "remote-agent-run:0:0" },
      });
      const replay = readSSE(resumed.body!);
      expect((await replay.next()).value?.event).toBe("ready");
      const only = (await replay.next()).value!;
      expect(JSON.parse(only.data)).toMatchObject({ type: "turn.end" });
      expect((await replay.next()).done).toBe(true);

      const from = await fetch(`${url}/api/runs/remote-agent-run/agent-stream?from=0:1`);
      const inclusive = readSSE(from.body!);
      expect((await inclusive.next()).value?.event).toBe("ready");
      expect(JSON.parse((await inclusive.next()).value!.data)).toMatchObject({
        type: "turn.end",
      });
      expect((await inclusive.next()).done).toBe(true);
    } finally {
      close();
    }
  });

  it("follows durable worker events written after a viewer connects", async () => {
    const storage = new InMemoryWorkflowStorage();
    await storage.createWorkflow({
      workflowId: "live-remote-agent-run",
      workflowName: "remote-agent",
      input: {},
      runSource: "agent",
      runSourceId: "worker-a",
      metadata: {
        "promin.agentStreamProtocol": 1,
        "promin.agentStreamBytes": 0,
      },
    });
    const { url, close } = listenServer(storage);
    try {
      const response = await fetch(`${url}/api/runs/live-remote-agent-run/agent-stream`);
      const events = readSSE(response.body!);
      expect((await events.next()).value?.event).toBe("ready");
      await storage.appendStreamChunk({
        workflowId: "live-remote-agent-run",
        streamId: "worker-agent-events",
        appendedBy: "external",
        payload: {
          protocol: 1,
          events: [{ type: "token.delta", delta: "live" }],
          bytes: 48,
        },
      });
      const live = (await events.next()).value!;
      expect(JSON.parse(live.data)).toMatchObject({
        type: "token.delta",
        delta: "live",
      });
      await storage.completeWorkflow({
        workflowId: "live-remote-agent-run",
        result: { ok: true },
      });
      expect((await events.next()).done).toBe(true);
    } finally {
      close();
    }
  });

  it("keeps a stored legacy agent run on the worker relay", async () => {
    const storage = new InMemoryWorkflowStorage();
    await storage.createWorkflow({
      workflowId: "legacy-agent-run",
      workflowName: "legacy-agent",
      input: {},
      runSource: "agent",
      runSourceId: "old-worker",
    });
    const { url, close } = listenServer(storage);
    try {
      const abort = new AbortController();
      const response = await fetch(`${url}/api/runs/legacy-agent-run/agent-stream`, {
        signal: abort.signal,
      });
      const events = readSSE(response.body!);
      const ready = (await events.next()).value!;
      expect(JSON.parse(ready.data)).toEqual({
        workflowId: "legacy-agent-run",
      });
      abort.abort();
    } finally {
      close();
    }
  });

  for (const failureState of ["failed", undefined] as const) {
    it(`reports replay_unavailable for a terminal durable run with no events${
      failureState ? " and a persisted failure" : ""
    }`, async () => {
      const storage = new InMemoryWorkflowStorage();
      await storage.createWorkflow({
        workflowId: `empty-durable-${failureState ?? "missing-state"}`,
        workflowName: "remote-agent",
        input: {},
        runSource: "agent",
        metadata: {
          "promin.agentStreamProtocol": 1,
          "promin.agentStreamBytes": 0,
          ...(failureState && { "promin.agentStreamState": failureState }),
        },
      });
      await storage.completeWorkflow({
        workflowId: `empty-durable-${failureState ?? "missing-state"}`,
        result: { ok: true },
      });
      const { url, close } = listenServer(storage);
      try {
        const response = await fetch(
          `${url}/api/runs/empty-durable-${failureState ?? "missing-state"}/agent-stream`,
        );
        const events = readSSE(response.body!);
        expect((await events.next()).value?.event).toBe("ready");
        const error = (await events.next()).value!;
        expect(error.event).toBe("error");
        expect(JSON.parse(error.data)).toEqual({ error: "replay_unavailable" });
        expect((await events.next()).done).toBe(true);
      } finally {
        close();
      }
    });
  }

  it("fails closed when durable storage returns a non-contiguous chunk", async () => {
    const storage = new InMemoryWorkflowStorage();
    await storage.createWorkflow({
      workflowId: "gapped-agent-run",
      workflowName: "remote-agent",
      input: {},
      metadata: {
        "promin.agentStreamProtocol": 1,
        "promin.agentStreamBytes": 10,
      },
    });
    await storage.appendStreamChunk({
      workflowId: "gapped-agent-run",
      streamId: "worker-agent-events",
      appendedBy: "external",
      payload: { protocol: 1, events: [{ type: "turn.start" }], bytes: 10 },
    });
    const read = storage.readStreamChunks.bind(storage);
    storage.readStreamChunks = async (params) => {
      const chunks = await read(params);
      if (params.streamId !== "worker-agent-events") return chunks;
      return chunks.map((chunk) => ({
        ...chunk,
        chunkIndex: chunk.chunkIndex + 1,
      }));
    };
    const { url, close } = listenServer(storage);
    try {
      const response = await fetch(`${url}/api/runs/gapped-agent-run/agent-stream`);
      const events = readSSE(response.body!);
      expect((await events.next()).value?.event).toBe("ready");
      const error = (await events.next()).value!;
      expect(error.event).toBe("error");
      expect(JSON.parse(error.data)).toEqual({ error: "replay_unavailable" });
      expect((await events.next()).done).toBe(true);
    } finally {
      close();
    }
  });

  it("fails closed when a terminal replay cursor is beyond the stored log", async () => {
    const storage = new InMemoryWorkflowStorage();
    await storage.createWorkflow({
      workflowId: "future-cursor-agent-run",
      workflowName: "remote-agent",
      input: {},
      metadata: {
        "promin.agentStreamProtocol": 1,
        "promin.agentStreamBytes": 10,
      },
    });
    await storage.appendStreamChunk({
      workflowId: "future-cursor-agent-run",
      streamId: "worker-agent-events",
      appendedBy: "external",
      payload: { protocol: 1, events: [{ type: "turn.start" }], bytes: 10 },
    });
    await storage.completeWorkflow({
      workflowId: "future-cursor-agent-run",
      result: {},
    });
    const { url, close } = listenServer(storage);
    try {
      const response = await fetch(
        `${url}/api/runs/future-cursor-agent-run/agent-stream?from=100:0`,
      );
      const events = readSSE(response.body!);
      expect((await events.next()).value?.event).toBe("ready");
      const error = (await events.next()).value!;
      expect(error.event).toBe("error");
      expect(JSON.parse(error.data)).toEqual({ error: "replay_unavailable" });
      expect((await events.next()).done).toBe(true);
    } finally {
      close();
    }
  });

  it("fails closed when a failed run's durable stream ends without turn.failed", async () => {
    const storage = new InMemoryWorkflowStorage();
    await storage.createWorkflow({
      workflowId: "partial-failed-agent-run",
      workflowName: "remote-agent",
      input: {},
      metadata: {
        "promin.agentStreamProtocol": 1,
        "promin.agentStreamBytes": 0,
      },
    });
    await storage.appendStreamChunk({
      workflowId: "partial-failed-agent-run",
      streamId: "worker-agent-events",
      appendedBy: "external",
      payload: {
        protocol: 1,
        events: [
          { type: "stream.reset", segment: "think-0", attempt: "lost" },
          { type: "token.delta", delta: "partial" },
        ],
        bytes: 100,
      },
    });
    await storage.failWorkflow({
      workflowId: "partial-failed-agent-run",
      error: "stream storage unavailable",
    });
    const { url, close } = listenServer(storage);
    try {
      const response = await fetch(`${url}/api/runs/partial-failed-agent-run/agent-stream`);
      const events = readSSE(response.body!);
      expect((await events.next()).value?.event).toBe("ready");
      expect((await events.next()).value?.event).toBe("agent-event");
      expect((await events.next()).value?.event).toBe("agent-event");
      const error = (await events.next()).value!;
      expect(error.event).toBe("error");
      expect(JSON.parse(error.data)).toEqual({ error: "replay_unavailable" });
    } finally {
      close();
    }
  });
});
