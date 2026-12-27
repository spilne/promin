import { createHmac, timingSafeEqual } from "node:crypto";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import { z } from "zod";
import type { SlackThread } from "./slack-client.ts";

const MAX_REQUEST_AGE_SECONDS = 5 * 60;

/** A file that came with a message. `SlackClient.downloadFile` reads it. */
export interface SlackSharedFile {
  readonly id: string;
  readonly name: string;
  readonly mimetype: string;
  readonly size: number;
  readonly url: string;
}

/** Something a person did in Slack that is meant for the agent. */
export type SlackInbound =
  | {
      readonly kind: "message";
      /** The same on every redelivery: use it to start the work only once. */
      readonly eventId: string;
      readonly teamId: string;
      readonly thread: SlackThread;
      readonly ts: string;
      readonly userId: string;
      readonly text: string;
      readonly files?: ReadonlyArray<SlackSharedFile>;
      /** A direct message, not a mention in a channel. */
      readonly direct: boolean;
    }
  | {
      readonly kind: "stop";
      readonly eventId: string;
      readonly teamId: string;
      readonly thread: SlackThread;
      readonly userId: string;
    }
  | {
      readonly kind: "action";
      readonly eventId: string;
      readonly teamId: string;
      readonly thread: SlackThread;
      readonly messageTs: string;
      readonly userId: string;
      readonly actionId: string;
      readonly value: string;
    };

const MessageSchema = z.object({
  type: z.enum(["app_mention", "message"]),
  channel: z.string(),
  channel_type: z.string().optional(),
  user: z.string(),
  text: z.string().default(""),
  ts: z.string(),
  thread_ts: z.string().optional(),
  subtype: z.string().optional(),
  bot_id: z.string().optional(),
  files: z.array(z.unknown()).default([]),
});

/** Files Slack hides or keeps elsewhere have no download URL, and are left out. */
const FileSchema = z.object({
  id: z.string(),
  name: z.string(),
  mimetype: z.string().default("application/octet-stream"),
  size: z.number(),
  url_private_download: z.string(),
});

const StoppedSchema = z.object({
  type: z.literal("agent_session_stopped"),
  channel: z.string(),
  thread_ts: z.string(),
  user: z.string(),
});

const EventCallbackSchema = z.object({
  type: z.literal("event_callback"),
  event_id: z.string(),
  team_id: z.string(),
  event: z.unknown(),
});

const BlockActionsSchema = z.object({
  type: z.literal("block_actions"),
  team: z.object({ id: z.string() }),
  user: z.object({ id: z.string() }),
  channel: z.object({ id: z.string() }),
  message: z.object({ ts: z.string(), thread_ts: z.string().optional() }),
  actions: z
    .array(z.object({ action_id: z.string(), action_ts: z.string(), value: z.string().optional() }))
    .min(1),
});

/**
 * Read an Events API or interaction payload.
 *
 * `undefined` for everything that is not addressed to the agent: messages of
 * bots (its own too), edits, joins, and channel messages that do not mention it.
 */
export function parseSlackPayload(payload: unknown): SlackInbound | undefined {
  const actions = BlockActionsSchema.safeParse(payload);
  if (actions.success) {
    const { team, user, channel, message } = actions.data;
    const action = actions.data.actions[0]!;
    return {
      kind: "action",
      eventId: `${channel.id}:${message.ts}:${action.action_ts}`,
      teamId: team.id,
      thread: { channel: channel.id, threadTs: message.thread_ts ?? message.ts },
      messageTs: message.ts,
      userId: user.id,
      actionId: action.action_id,
      value: action.value ?? "",
    };
  }
  const callback = EventCallbackSchema.safeParse(payload);
  if (!callback.success) return undefined;
  const { event_id: eventId, team_id: teamId, event } = callback.data;

  const stopped = StoppedSchema.safeParse(event);
  if (stopped.success) {
    const { channel, thread_ts: threadTs, user } = stopped.data;
    return { kind: "stop", eventId, teamId, thread: { channel, threadTs }, userId: user };
  }

  const message = MessageSchema.safeParse(event);
  if (!message.success) return undefined;
  const { type, channel, channel_type, user, text, ts, thread_ts, subtype, bot_id, files } =
    message.data;
  const shared = readSharedFiles(files);
  if (bot_id !== undefined || (subtype !== undefined && subtype !== "file_share")) return undefined;
  const direct = type === "message" && channel_type === "im";
  if (type === "message" && !direct) return undefined;
  return {
    kind: "message",
    eventId,
    teamId,
    thread: { channel, threadTs: thread_ts ?? ts },
    ts,
    userId: user,
    // The mention that starts the message says who is asked, not what.
    text: text.replace(/^\s*<@[A-Z0-9]+(\|[^>]*)?>[\s,:]*/, "").trim(),
    direct,
    ...(shared.length > 0 && { files: shared }),
  };
}

/** The files of a message that can be downloaded. */
export function readSharedFiles(files: unknown): SlackSharedFile[] {
  if (!Array.isArray(files)) return [];
  return files.flatMap((raw): SlackSharedFile[] => {
    const file = FileSchema.safeParse(raw);
    if (!file.success) return [];
    const { url_private_download: url, ...rest } = file.data;
    return [{ ...rest, url }];
  });
}

export type SlackRequestResult =
  | { readonly kind: "rejected" }
  /** Answer with this text: Slack checks that the URL is yours. */
  | { readonly kind: "challenge"; readonly challenge: string }
  | { readonly kind: "ignored" }
  | { readonly kind: "inbound"; readonly inbound: SlackInbound };

/** Verify and read a request Slack sent over HTTP. `body` is the untouched request body. */
export function readSlackRequest(params: {
  readonly headers: Headers;
  readonly body: string;
  readonly signingSecret: string;
  readonly clock?: WallClock;
}): SlackRequestResult {
  const { headers, body, signingSecret, clock = SystemWallClock } = params;
  const timestamp = headers.get("x-slack-request-timestamp") ?? "";
  const signature = Buffer.from(headers.get("x-slack-signature") ?? "");
  const age = Math.abs(clock.currentTimeMs() / 1000 - Number(timestamp));
  if (!/^\d+$/.test(timestamp) || age > MAX_REQUEST_AGE_SECONDS) return { kind: "rejected" };
  const expected = Buffer.from(
    `v0=${createHmac("sha256", signingSecret).update(`v0:${timestamp}:${body}`).digest("hex")}`,
  );
  if (signature.length !== expected.length || !timingSafeEqual(signature, expected)) {
    return { kind: "rejected" };
  }
  let payload: unknown;
  try {
    const form = headers.get("content-type")?.startsWith("application/x-www-form-urlencoded");
    payload = JSON.parse(form ? (new URLSearchParams(body).get("payload") ?? "") : body);
  } catch {
    return { kind: "ignored" };
  }
  const check = z
    .object({ type: z.literal("url_verification"), challenge: z.string() })
    .safeParse(payload);
  if (check.success) return { kind: "challenge", challenge: check.data.challenge };
  const inbound = parseSlackPayload(payload);
  return inbound ? { kind: "inbound", inbound } : { kind: "ignored" };
}
