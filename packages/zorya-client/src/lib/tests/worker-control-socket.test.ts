// ---------------------------------------------------------------------------
// WorkerControlSocket reconnects: the backoff resets only once the server
// answers (a server that closes right after identify is not hammered), and
// a socket the server has gone silent on is dropped and reconnected.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import { WorkerControlSocket } from "../worker-control-socket.ts";

type Listener = (event: { data?: unknown }) => void;

/** A WebSocket double the test opens, messages and closes by hand. */
class FakeSocket {
  static created: FakeSocket[] = [];
  readonly sent: unknown[] = [];
  closedWith: number | undefined;
  private readonly listeners = new Map<string, Listener[]>();

  constructor(readonly url: string) {
    FakeSocket.created.push(this);
  }

  addEventListener(type: string, listener: Listener): void {
    this.listeners.set(type, [...(this.listeners.get(type) ?? []), listener]);
  }

  send(text: string): void {
    this.sent.push(JSON.parse(text));
  }

  close(code?: number): void {
    this.closedWith = code ?? 1000;
  }

  emit(type: "open" | "close" | "message", data?: unknown): void {
    for (const listener of this.listeners.get(type) ?? []) {
      listener(data === undefined ? {} : { data: JSON.stringify(data) });
    }
  }
}

async function flush(): Promise<void> {
  for (let i = 0; i < 5; i++) await Promise.resolve();
}

function setup() {
  FakeSocket.created = [];
  const clock = FakeWallClock.create(0);
  const states: string[] = [];
  const socket = new WorkerControlSocket({
    url: "http://zorya.test",
    workerId: "w1",
    reconnectDelayMs: 100,
    maxReconnectDelayMs: 10_000,
    silenceTimeoutMs: 45_000,
    WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
    clock,
    onConnectionChange: (state) => states.push(state),
  });
  return { clock, socket, states };
}

/** Advance in small steps so every reconnect timer fires in turn. */
async function elapse(clock: FakeWallClock, ms: number): Promise<void> {
  for (let t = 0; t < ms; t += 10) {
    clock.advance(10);
    await flush();
  }
}

describe("WorkerControlSocket reconnects", () => {
  it("keeps backing off while the server closes every socket right after identify", async () => {
    const { clock, socket } = setup();
    socket.start();
    // Each socket opens, identifies, and is closed at once (a refused id).
    const refuse = () => {
      const latest = FakeSocket.created.at(-1)!;
      if (latest.closedWith !== undefined || latest.sent.length > 0) return;
      latest.emit("open");
      latest.closedWith = 4009;
      latest.emit("close");
    };
    for (let t = 0; t < 3_000; t += 10) {
      refuse();
      clock.advance(10);
      await flush();
    }
    // Delays 100, 200, 400, 800, 1600 (+ up to 25% jitter): about five
    // attempts in 3 s, not one every 100 ms.
    expect(FakeSocket.created.length).toBeGreaterThanOrEqual(4);
    expect(FakeSocket.created.length).toBeLessThanOrEqual(6);
    await socket.stop();
  });

  it("resets the backoff once the server answers", async () => {
    const { clock, socket } = setup();
    socket.start();
    // Fail twice so the delay has grown.
    for (let i = 0; i < 2; i++) {
      FakeSocket.created.at(-1)!.emit("close");
      await elapse(clock, 1_000);
    }
    const accepted = FakeSocket.created.at(-1)!;
    accepted.emit("open");
    accepted.emit("message", { kind: "ping" });
    expect(accepted.sent.at(-1)).toEqual({ kind: "pong" });
    const before = FakeSocket.created.length;
    accepted.emit("close");
    // Back to the initial 100 ms (+25%).
    await elapse(clock, 130);
    expect(FakeSocket.created.length).toBe(before + 1);
    await socket.stop();
  });

  it("drops and reconnects a socket the server has gone silent on", async () => {
    const { clock, socket, states } = setup();
    socket.start();
    const first = FakeSocket.created[0]!;
    first.emit("open");
    first.emit("message", { kind: "ping" });
    // Pings keep it alive...
    clock.advance(40_000);
    first.emit("message", { kind: "ping" });
    clock.advance(40_000);
    await flush();
    expect(first.closedWith).toBeUndefined();
    expect(FakeSocket.created).toHaveLength(1);
    // ...then nothing for the silence timeout: dropped, reconnecting.
    clock.advance(5_000);
    await flush();
    expect(first.closedWith).toBe(4001);
    expect(states.slice(-2)).toEqual(["closed", "reconnecting"]);
    await elapse(clock, 200);
    expect(FakeSocket.created).toHaveLength(2);
    // A late close event of the dropped socket changes nothing.
    first.emit("close");
    expect(states.filter((s) => s === "reconnecting")).toHaveLength(1);
    await socket.stop();
    expect(clock.pendingCount()).toBe(0);
  });
});

describe("WorkerControlSocket free slots", () => {
  it("sends free slots on identify, then only when they change, and afresh after a reconnect", async () => {
    FakeSocket.created = [];
    const clock = FakeWallClock.create(0);
    let free = 3;
    const socket = new WorkerControlSocket({
      url: "http://zorya.test",
      workerId: "w1",
      claimsStarts: true,
      freeSlots: () => free,
      reconnectDelayMs: 100,
      WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
      clock,
    });
    // Not open yet: nothing to send on.
    expect(socket.reportFreeSlots(2)).toBe(false);
    socket.start();
    const first = FakeSocket.created[0]!;
    first.emit("open");
    expect(first.sent[0]).toEqual({
      kind: "identify",
      workerId: "w1",
      claimsStarts: true,
      freeSlots: 3,
    });
    expect(socket.reportFreeSlots(3)).toBe(false);
    expect(socket.reportFreeSlots(0)).toBe(true);
    expect(socket.reportFreeSlots(0)).toBe(false);
    expect(first.sent.slice(1)).toEqual([{ kind: "slots", free: 0 }]);

    free = 1;
    first.emit("close");
    await elapse(clock, 200);
    const second = FakeSocket.created[1]!;
    second.emit("open");
    expect(second.sent[0]).toMatchObject({ kind: "identify", freeSlots: 1 });
    expect(socket.reportFreeSlots(1)).toBe(false);
    await socket.stop();
  });
});

describe("WorkerControlSocket poll cadence", () => {
  it("passes on the cadence the server names, ignoring malformed ones", async () => {
    FakeSocket.created = [];
    const clock = FakeWallClock.create(0);
    const told: number[] = [];
    const socket = new WorkerControlSocket({
      url: "http://zorya.test",
      workerId: "w1",
      claimsStarts: true,
      WebSocketImpl: FakeSocket as unknown as typeof WebSocket,
      clock,
      onPollInterval: (ms) => told.push(ms),
    });
    socket.start();
    const ws = FakeSocket.created[0]!;
    ws.emit("open");
    ws.emit("message", { kind: "poll", intervalMs: 30_000 });
    ws.emit("message", { kind: "poll", intervalMs: -1 });
    ws.emit("message", { kind: "poll", intervalMs: "soon" });
    ws.emit("message", { kind: "poll" });
    expect(told).toEqual([30_000]);
    await socket.stop();
  });
});
