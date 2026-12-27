import { describe, expect, it } from "bun:test";
import { createHmac } from "node:crypto";
import { FakeWallClock } from "@promin/workflow";
import { parseSlackPayload, readSlackRequest } from "../slack-inbound.ts";

const callback = (event: Record<string, unknown>) => ({
  type: "event_callback",
  event_id: "Ev1",
  team_id: "T1",
  event,
});
const MENTION = {
  type: "app_mention",
  channel: "C1",
  user: "U1",
  text: "<@UBOT> fix it",
  ts: "5.0",
};

describe("parseSlackPayload", () => {
  it("reads a mention, in a thread or starting one", () => {
    expect(parseSlackPayload(callback(MENTION))).toEqual({
      kind: "message",
      eventId: "Ev1",
      teamId: "T1",
      thread: { channel: "C1", threadTs: "5.0" },
      ts: "5.0",
      userId: "U1",
      text: "fix it",
      direct: false,
    });
    expect(parseSlackPayload(callback({ ...MENTION, thread_ts: "1.0" }))).toMatchObject({
      thread: { threadTs: "1.0" },
    });
  });

  it("answers direct messages, and stays out of everything else", () => {
    const message = { ...MENTION, type: "message", text: "hi" };
    const parse = (extra: Record<string, unknown>) =>
      parseSlackPayload(callback({ ...message, ...extra }));
    expect(parse({ channel_type: "im" })).toMatchObject({ kind: "message", direct: true });
    expect(parse({ channel_type: "channel" })).toBeUndefined();
    expect(parse({ channel_type: "im", bot_id: "B1" })).toBeUndefined();
    expect(parse({ channel_type: "im", subtype: "message_changed" })).toBeUndefined();
    expect(parseSlackPayload({ type: "other" })).toBeUndefined();
  });

  it("reads the Stop button and a clicked action", () => {
    const stop = { type: "agent_session_stopped", channel: "C1", thread_ts: "1.0", user: "U1" };
    expect(parseSlackPayload(callback(stop))).toMatchObject({
      kind: "stop",
      thread: { channel: "C1", threadTs: "1.0" },
    });
    expect(
      parseSlackPayload({
        type: "block_actions",
        team: { id: "T1" },
        user: { id: "U1" },
        channel: { id: "C1" },
        message: { ts: "7.0", thread_ts: "1.0" },
        actions: [{ action_id: "promin_approve", action_ts: "8.0", value: "id1" }],
      }),
    ).toMatchObject({ kind: "action", actionId: "promin_approve", value: "id1", messageTs: "7.0" });
  });
});

describe("readSlackRequest", () => {
  const clock = FakeWallClock.create(1_000_000_000);
  const request = (body: string, options: { secret?: string; at?: number; type?: string } = {}) => {
    const at = String(options.at ?? 1_000_000);
    const signed = createHmac("sha256", options.secret ?? "s").update(`v0:${at}:${body}`);
    return readSlackRequest({
      headers: new Headers({
        "x-slack-request-timestamp": at,
        "x-slack-signature": `v0=${signed.digest("hex")}`,
        "content-type": options.type ?? "application/json",
      }),
      body,
      signingSecret: "s",
      clock,
    });
  };

  it("accepts a signed request, and rejects a wrong key or an old one", () => {
    const body = JSON.stringify(callback(MENTION));
    expect(request(body).kind).toBe("inbound");
    expect(request(body, { secret: "other" }).kind).toBe("rejected");
    expect(request(body, { at: 1_000_000 - 301 }).kind).toBe("rejected");
    expect(readSlackRequest({ headers: new Headers(), body, signingSecret: "s", clock }).kind).toBe(
      "rejected",
    );
  });

  it("answers the URL check and reads form-encoded interactions", () => {
    const check = JSON.stringify({ type: "url_verification", challenge: "abc" });
    expect(request(check)).toEqual({ kind: "challenge", challenge: "abc" });
    const form = new URLSearchParams({ payload: JSON.stringify(callback(MENTION)) }).toString();
    expect(request(form, { type: "application/x-www-form-urlencoded" }).kind).toBe("inbound");
    expect(request("not json").kind).toBe("ignored");
  });
});
