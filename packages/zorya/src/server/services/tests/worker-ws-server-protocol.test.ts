// ---------------------------------------------------------------------------
// WorkerWebSocketServer — inbound frame validation and the handler crash
// barrier, driven with in-memory socket doubles.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import type { ServerWebSocket } from "bun";
import { FakeWallClock } from "@promin/workflow";
import { WorkerWebSocketServer } from "../worker-ws-server.ts";

interface SocketDouble {
  data: {
    workerId?: string;
    credentialNamespaces?: readonly string[];
    lastPongAt: number;
    lastSeenAt: number;
  };
  sent: Array<Record<string, unknown>>;
  closed: { code: number; reason: string } | null;
  send(text: string): void;
  close(code: number, reason: string): void;
}

function open(server: WorkerWebSocketServer): SocketDouble {
  const handlers = server.websocketHandlers();
  const ws: SocketDouble = {
    data: { lastPongAt: 0, lastSeenAt: 0 },
    sent: [],
    closed: null,
    send(text) {
      ws.sent.push(JSON.parse(text));
    },
    close(code, reason) {
      if (ws.closed) return;
      ws.closed = { code, reason };
      handlers.close?.(asBun(ws), code, reason);
    },
  };
  handlers.open?.(asBun(ws));
  return ws;
}

function raw(
  server: WorkerWebSocketServer,
  ws: SocketDouble,
  frame: string | Buffer<ArrayBuffer>,
): void {
  server.websocketHandlers().message?.(asBun(ws), frame);
}

function asBun(ws: SocketDouble): ServerWebSocket<any> {
  return ws as unknown as ServerWebSocket<any>;
}

describe("WorkerWebSocketServer — inbound validation", () => {
  const hostile: Array<[string, string]> = [
    ["null", "null"],
    ["a number", "5"],
    ["a string", '"x"'],
    ["an array", "[]"],
    ["invalid JSON", "{"],
    ["an unknown kind", '{"kind":"nope"}'],
    ["identify with a numeric workerId", '{"kind":"identify","workerId":5}'],
    ["frame without streamId", '{"kind":"frame","payload":1}'],
    ["reply with ok:false and no error", '{"kind":"reply","requestId":"r-1","ok":false}'],
  ];

  for (const [label, frame] of hostile) {
    it(`rejects ${label} with a protocol error and closes without throwing`, () => {
      const server = new WorkerWebSocketServer({
        clock: FakeWallClock.create(0),
      });
      const ws = open(server);
      expect(() => raw(server, ws, frame)).not.toThrow();
      expect(ws.sent).toEqual([
        { kind: "error", error: "protocol_error", message: expect.any(String) },
      ]);
      expect(ws.closed?.code).toBe(1008);
      expect(server.connectedWorkers()).toEqual([]);
    });
  }

  it("rejects a frame over maxFrameBytes with frame_too_large / 1009", () => {
    const server = new WorkerWebSocketServer({
      clock: FakeWallClock.create(0),
      maxFrameBytes: 64,
    });
    const ws = open(server);
    raw(
      server,
      ws,
      Buffer.from(
        JSON.stringify({
          kind: "frame",
          streamId: "s",
          payload: "x".repeat(100),
        }),
      ),
    );
    expect(ws.sent[0]).toMatchObject({
      kind: "error",
      error: "frame_too_large",
    });
    expect(ws.closed?.code).toBe(1009);
  });

  it("advertises maxFrameBytes to Bun as maxPayloadLength", () => {
    const server = new WorkerWebSocketServer({ maxFrameBytes: 4_096 });
    expect(server.websocketHandlers().maxPayloadLength).toBe(4_096);
  });

  it("accepts binary frames that decode to a valid message", () => {
    const server = new WorkerWebSocketServer({
      clock: FakeWallClock.create(0),
    });
    const ws = open(server);
    raw(server, ws, Buffer.from(JSON.stringify({ kind: "identify", workerId: "w-1" })));
    expect(ws.closed).toBeNull();
    expect(server.isConnected("w-1")).toBe(true);
  });

  it("lists as claiming only sockets that identified with claimsStarts", () => {
    const server = new WorkerWebSocketServer({
      clock: FakeWallClock.create(0),
    });
    const events: unknown[] = [];
    server.onConnection((e) => events.push(e));
    raw(server, open(server), '{"kind":"identify","workerId":"claimer","claimsStarts":true}');
    raw(server, open(server), '{"kind":"identify","workerId":"agent-only"}');
    expect(server.connectedWorkers().sort()).toEqual(["agent-only", "claimer"]);
    expect(server.claimingWorkers()).toEqual(["claimer"]);
    expect(events).toEqual([
      { workerId: "claimer", connected: true, claimsStarts: true },
      { workerId: "agent-only", connected: true, claimsStarts: false },
    ]);
  });

  it("keeps the free slots a worker reports on identify and in slots messages", () => {
    const server = new WorkerWebSocketServer({
      clock: FakeWallClock.create(0),
    });
    const ws = open(server);
    // Before identify, a slots message names no worker: ignored.
    raw(server, ws, '{"kind":"slots","free":9}');
    raw(server, ws, '{"kind":"identify","workerId":"w1","claimsStarts":true,"freeSlots":4}');
    expect(server.freeSlots("w1")).toBe(4);
    raw(server, ws, '{"kind":"slots","free":0}');
    expect(server.freeSlots("w1")).toBe(0);
    raw(server, open(server), '{"kind":"identify","workerId":"silent","claimsStarts":true}');
    expect(server.freeSlots("silent")).toBeUndefined();
    expect(server.freeSlots("gone")).toBeUndefined();
  });

  it("rejects a slots message with a negative or fractional count", () => {
    for (const frame of ['{"kind":"slots","free":-1}', '{"kind":"slots","free":1.5}']) {
      const server = new WorkerWebSocketServer({
        clock: FakeWallClock.create(0),
      });
      const ws = open(server);
      raw(server, ws, '{"kind":"identify","workerId":"w1"}');
      raw(server, ws, frame);
      expect(ws.closed?.code).toBe(1008);
    }
  });

  it("routes only to workers whose credential covers the run namespace", () => {
    const server = new WorkerWebSocketServer({
      clock: FakeWallClock.create(0),
    });
    const tenantA = open(server);
    tenantA.data.credentialNamespaces = ["tenant-a"];
    raw(server, tenantA, '{"kind":"identify","workerId":"a"}');
    const wildcard = open(server);
    wildcard.data.credentialNamespaces = ["*"];
    raw(server, wildcard, '{"kind":"identify","workerId":"wildcard"}');
    const legacy = open(server);
    raw(server, legacy, '{"kind":"identify","workerId":"legacy"}');

    expect(server.workersForNamespace("tenant-a").sort()).toEqual(["a", "legacy", "wildcard"]);
    expect(server.workersForNamespace("tenant-b").sort()).toEqual(["legacy", "wildcard"]);
    expect(server.workersForNamespace(undefined).sort()).toEqual(["legacy", "wildcard"]);
    expect(server.connectedWorkers().sort()).toEqual(["a", "legacy", "wildcard"]);
  });

  it("contains a throwing subscriber and reports nothing fatal", () => {
    const errors: unknown[] = [];
    const server = new WorkerWebSocketServer({
      clock: FakeWallClock.create(0),
      onError: (_m, err) => errors.push(err),
    });
    server.onConnection(() => {
      throw new Error("subscriber bug");
    });
    const ws = open(server);
    expect(() => raw(server, ws, '{"kind":"identify","workerId":"w-1"}')).not.toThrow();
    expect(server.isConnected("w-1")).toBe(true);
  });
});

describe("WorkerWebSocketServer — replies", () => {
  it("accepts a reply only from the socket the command went to", async () => {
    const clock = FakeWallClock.create(0);
    const server = new WorkerWebSocketServer({ clock });
    const worker = open(server);
    raw(server, worker, '{"kind":"identify","workerId":"w-1"}');
    const intruder = open(server);
    raw(server, intruder, '{"kind":"identify","workerId":"w-2"}');

    const result = server.request({
      workerId: "w-1",
      cmd: "echo",
      timeoutMs: 1_000,
    });
    const cmd = worker.sent.find((m) => m.kind === "cmd")!;

    raw(
      server,
      intruder,
      JSON.stringify({
        kind: "reply",
        requestId: cmd.requestId,
        ok: true,
        result: "spoofed",
      }),
    );
    raw(
      server,
      worker,
      JSON.stringify({
        kind: "reply",
        requestId: cmd.requestId,
        ok: true,
        result: "real",
      }),
    );
    expect(await result).toBe("real");
  });

  it("rejects in-flight commands when their socket closes", async () => {
    const clock = FakeWallClock.create(0);
    const server = new WorkerWebSocketServer({ clock });
    const worker = open(server);
    raw(server, worker, '{"kind":"identify","workerId":"w-1"}');
    const result = server.request({
      workerId: "w-1",
      cmd: "echo",
      timeoutMs: 60_000,
    });
    worker.close(1000, "bye");
    await expect(result).rejects.toThrow('Worker "w-1" disconnected');
    expect(clock.pendingCount()).toBe(0);
  });

  it("requestEach sends each worker the same command and settles each reply apart", async () => {
    const clock = FakeWallClock.create(0);
    const server = new WorkerWebSocketServer({ clock });
    const a = open(server);
    raw(server, a, '{"kind":"identify","workerId":"w-a"}');
    const b = open(server);
    raw(server, b, '{"kind":"identify","workerId":"w-b"}');

    const args = { name: "status", nested: { quote: 'a"b', list: [1, 2] } };
    const replies = server.requestEach<string>({
      workerIds: ["w-a", "w-b", "w-gone"],
      cmd: "query",
      args,
      timeoutMs: 1_000,
    });
    expect(replies.map((r) => r.workerId)).toEqual(["w-a", "w-b", "w-gone"]);
    const cmdA = a.sent.find((m) => m.kind === "cmd")!;
    const cmdB = b.sent.find((m) => m.kind === "cmd")!;
    expect(cmdA).toEqual({
      kind: "cmd",
      requestId: expect.any(String),
      cmd: "query",
      args,
    });
    expect(cmdB).toEqual({
      kind: "cmd",
      requestId: expect.any(String),
      cmd: "query",
      args,
    });
    expect(cmdA.requestId).not.toBe(cmdB.requestId);

    raw(
      server,
      b,
      JSON.stringify({
        kind: "reply",
        requestId: cmdB.requestId,
        ok: true,
        result: "b",
      }),
    );
    raw(
      server,
      a,
      JSON.stringify({
        kind: "reply",
        requestId: cmdA.requestId,
        ok: true,
        result: "a",
      }),
    );
    expect(await replies[0]!.reply).toBe("a");
    expect(await replies[1]!.reply).toBe("b");
    await expect(replies[2]!.reply).rejects.toThrow('Worker "w-gone" is not connected');
    expect(clock.pendingCount()).toBe(0);
  });

  it("requestEach without args sends a command with no args field", () => {
    const server = new WorkerWebSocketServer({
      clock: FakeWallClock.create(0),
    });
    const a = open(server);
    raw(server, a, '{"kind":"identify","workerId":"w-a"}');
    void server.requestEach({
      workerIds: ["w-a"],
      cmd: "ping-me",
      timeoutMs: 1_000,
    });
    expect(a.sent.find((m) => m.kind === "cmd")).toEqual({
      kind: "cmd",
      requestId: expect.any(String),
      cmd: "ping-me",
    });
  });
});

describe("WorkerWebSocketServer — worker ids", () => {
  const identify = (server: WorkerWebSocketServer, ws: SocketDouble, workerId: string) =>
    raw(server, ws, JSON.stringify({ kind: "identify", workerId }));

  it("refuses a second live socket for a worker id, keeping the first", () => {
    const clock = FakeWallClock.create(0);
    const errors: string[] = [];
    const server = new WorkerWebSocketServer({
      clock,
      pingIntervalMs: 10_000,
      onError: (message) => errors.push(message),
    });
    const first = open(server);
    identify(server, first, "w1");
    clock.advance(5_000);
    const second = open(server);
    identify(server, second, "w1");
    expect(second.closed?.code).toBe(4009);
    expect(first.closed).toBeNull();
    expect(server.connectedWorkers()).toEqual(["w1"]);
    expect(server.send({ workerId: "w1", message: { kind: "work" } })).toBe(true);
    expect(first.sent.at(-1)).toEqual({ kind: "work" });
    expect(errors.some((m) => m.includes("w1"))).toBe(true);
  });

  it("lets a reconnect replace a socket that stopped answering pings", () => {
    const clock = FakeWallClock.create(0);
    const server = new WorkerWebSocketServer({ clock, pingIntervalMs: 10_000 });
    const stale = open(server);
    identify(server, stale, "w1");
    clock.advance(25_000); // no pong for over two ping intervals
    const fresh = open(server);
    identify(server, fresh, "w1");
    expect(fresh.closed).toBeNull();
    expect(stale.closed?.code).toBe(4000);
    expect(server.send({ workerId: "w1", message: { kind: "work" } })).toBe(true);
    expect(fresh.sent.at(-1)).toEqual({ kind: "work" });
  });

  it("a socket identifying again under another id stops routing the old one", () => {
    const server = new WorkerWebSocketServer({
      clock: FakeWallClock.create(0),
    });
    const events: string[] = [];
    server.onConnection((e) => events.push(`${e.workerId}:${e.connected}`));
    const ws = open(server);
    identify(server, ws, "old");
    identify(server, ws, "new");
    expect(server.connectedWorkers()).toEqual(["new"]);
    expect(server.send({ workerId: "old", message: { kind: "work" } })).toBe(false);
    expect(events).toEqual(["old:true", "old:false", "new:true"]);
  });

  it("a send the socket dropped counts as not sent", () => {
    const server = new WorkerWebSocketServer({
      clock: FakeWallClock.create(0),
    });
    const ws = open(server);
    identify(server, ws, "w1");
    (ws as unknown as { send: () => number }).send = () => 0;
    expect(server.send({ workerId: "w1", message: { kind: "work" } })).toBe(false);
  });
});
