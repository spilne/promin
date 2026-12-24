import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import type { SlackInbound } from "../slack-inbound.ts";
import { SlackSocket, type SlackWebSocket } from "../slack-socket.ts";
import { fakeSlack, settle } from "./fake-slack.ts";

function setup(options: { onInbound?: (inbound: SlackInbound) => Promise<void> } = {}) {
  const clock = FakeWallClock.create(0);
  const sockets: Array<SlackWebSocket & { sent: string[]; closed: boolean }> = [];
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
      const fake = {
        sent,
        closed: false,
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
    expect(clock.pendingCount()).toBe(1);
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
});
