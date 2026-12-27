import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import type { SlackInbound } from "../slack-inbound.ts";
import { SlackSocket, connectWebSocket, type SlackWebSocket } from "../slack-socket.ts";
import { fakeSlack, settle } from "./fake-slack.ts";

function setup(options: { onInbound?: (inbound: SlackInbound) => Promise<void> } = {}) {
  const clock = FakeWallClock.create(0);
  const sockets: Array<SlackWebSocket & { sent: string[]; closed: boolean; pings: number }> = [];
  const errors: unknown[] = [];
  let refuse: string | undefined;
  const slack = fakeSlack({
    clock,
    reply: () =>
      Response.json(refuse ? { ok: false, error: refuse } : { ok: true, url: "wss://slack.test" }),
  });
  const socket = new SlackSocket({
    client: slack.client,
    clock,
    onInbound: options.onInbound ?? (async () => {}),
    onError: (error) => errors.push(error),
    connect: () => {
      const sent: string[] = [];
      const fake: (typeof sockets)[number] = {
        sent,
        closed: false,
        pings: 0,
        ping: () => void fake.pings++,
        onalive: null,
        send: (data: string) => void sent.push(data),
        close: () => void (fake.closed = true),
        onmessage: null,
        onclose: null,
      };
      sockets.push(fake);
      return fake;
    },
  });
  const say = (index: number, message: unknown) =>
    sockets[index]!.onmessage!({ data: JSON.stringify(message) });
  return { clock, socket, sockets, errors, say, refuse: (code: string) => (refuse = code) };
}

const ENVELOPE = {
  envelope_id: "E1",
  type: "events_api",
  payload: {
    type: "event_callback",
    event_id: "Ev1",
    team_id: "T1",
    event: { type: "app_mention", channel: "C1", user: "U1", text: "hi", ts: "1.0" },
  },
};

describe("SlackSocket", () => {
  it("confirms an event only after it is stored", async () => {
    let store = () => {};
    const { socket, sockets, say } = setup({
      onInbound: () => new Promise<void>((resolve) => (store = resolve)),
    });
    await socket.start();
    expect(socket.connected).toBe(false);
    say(0, { type: "hello" });
    expect(socket.connected).toBe(true);
    say(0, ENVELOPE);
    await Promise.resolve();
    expect(sockets[0]!.sent).toEqual([]);
    store();
    await settle(() => sockets[0]!.sent.length === 1);
    expect(sockets[0]!.sent).toEqual(['{"envelope_id":"E1"}']);
  });

  it("does not confirm an event it could not store", async () => {
    const { socket, sockets, errors, say } = setup({
      onInbound: () => Promise.reject(new Error("database is down")),
    });
    await socket.start();
    say(0, ENVELOPE);
    await settle(() => errors.length === 1);
    expect(sockets[0]!.sent).toEqual([]);
  });

  it("opens the next connection before the old one closes", async () => {
    const { clock, socket, sockets, say } = setup();
    await socket.start();
    say(0, { type: "hello" });
    say(0, { type: "disconnect", reason: "refresh_requested" });
    clock.advance(0);
    await settle(() => sockets.length === 2);
    say(1, { type: "hello" });
    say(0, ENVELOPE);
    await settle(() => sockets[0]!.sent.length === 1);
    sockets[0]!.onclose!();
    expect(socket.connected).toBe(true);
    clock.advance(0);
    expect(sockets).toHaveLength(2);
    await socket.stop();
    expect(clock.pendingCount()).toBe(0);
  });

  it("backs off between failed connections, and stops for good", async () => {
    const { clock, socket, sockets } = setup();
    await socket.start();
    sockets[0]!.onclose!();
    clock.advance(0);
    await settle(() => sockets.length === 2);
    sockets[1]!.onclose!();
    clock.advance(999);
    await Bun.sleep(0);
    expect(sockets).toHaveLength(2);
    clock.advance(1);
    await settle(() => sockets.length === 3);
    await socket.stop();
    expect(sockets[2]!.closed).toBe(true);
    sockets[2]!.onclose!();
    expect(clock.pendingCount()).toBe(0);
  });

  it("fails at once when Slack refuses the token", async () => {
    const { socket, refuse } = setup();
    refuse("invalid_auth");
    await expect(socket.start()).rejects.toThrow("invalid_auth");
  });

  it("replaces a connection that went silent", async () => {
    const { clock, socket, sockets, say } = setup();
    await socket.start();
    say(0, { type: "hello" });
    for (let i = 0; i < 10; i++) {
      clock.advance(30_000);
      sockets[0]!.onalive!();
    }
    expect(sockets[0]!.pings).toBeGreaterThan(5);
    expect(socket.connected).toBe(true);
    for (let i = 0; i < 4; i++) clock.advance(30_000);
    expect(socket.connected).toBe(false);
    expect(sockets[0]!.closed).toBe(true);
    clock.advance(0);
    await settle(() => sockets.length === 2);
    await socket.stop();
  });

  it("replaces a connection that Slack never confirms", async () => {
    const { clock, socket, sockets } = setup();
    await socket.start();
    for (let i = 0; i < 4; i++) clock.advance(30_000);
    clock.advance(0);
    await settle(() => sockets.length === 2);
    expect(sockets[0]!.closed).toBe(true);
    await socket.stop();
  });

  it("hears the answers to its pings on a real connection", async () => {
    let pings = 0;
    const server = Bun.serve({
      port: 0,
      fetch: (request, server) => (server.upgrade(request) ? undefined : new Response()),
      websocket: { message: () => {}, ping: () => void pings++ },
    });
    const alive = new Promise<void>((resolve) => {
      const socket = connectWebSocket(`ws://127.0.0.1:${server.port}`);
      socket.onalive = () => {
        socket.close();
        resolve();
      };
      const timer = setInterval(() => socket.ping?.(), 10);
      socket.onclose = () => clearInterval(timer);
    });
    await alive;
    expect(pings).toBeGreaterThan(0);
    await server.stop(true);
  });
});
