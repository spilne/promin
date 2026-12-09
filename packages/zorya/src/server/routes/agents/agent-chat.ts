// ---------------------------------------------------------------------------
// `POST /api/agents/:id/chat` — a thread turn for chat UIs built on the AI
// SDK (`useChat` and its framework-agnostic `Chat`).
//
// The request is the AI SDK chat transport's body: `{ id, messages,
// trigger, messageId }` plus the scope fields (`namespaceId`, `resourceId |
// ownerId`) the transport's `body` option adds. The chat `id` is the Zorya
// thread id. Zorya owns the history, so only the last message is read (a
// transport may send just that one as `message`):
//
//   - a user message is the turn's task (its text and file parts become
//     content parts) and its id the turn key, so a retried request attaches
//     to the turn it started instead of running it twice;
//   - an assistant message (`sendMessage()` with no message, after an
//     approval was decided through `POST .../threads/:threadId/approve`)
//     continues the thread's latest turn: the frames its approval resume
//     produced, the approvals it still waits for, or nothing.
//
// The answer is the turn's stream as a UI message stream (see
// `ui-message-stream.ts`). The turn runs through the same code path as
// `POST .../threads/:threadId/stream` — scope, ownership, turn lease,
// approval and budget refusals, turn keys, detach and cross-replica replay
// all behave the same. A client that goes away detaches: the turn runs on;
// cancel it with `POST .../threads/:threadId/cancel`.
// ---------------------------------------------------------------------------

import type { ContentPart, MessageContent } from "@promin/agent";
import { z } from "zod";
import { jsonError, readJson } from "../../router.ts";
import type { AgentGatewayDeps } from "./agent-gateway-deps.ts";
import {
  openThreadFromBody,
  parseInvokeBody,
  parseTurnKey,
  refusalResponse,
  type RequestRefusal,
} from "./agent-scope.ts";
import {
  approvalContinuationFrames,
  serveTurnFrames,
  startThreadTurnStream,
  type TurnFrames,
} from "./agent-turns.ts";
import {
  approvalRequiredChunk,
  staticUiMessageStream,
  toUiMessageStream,
  UI_MESSAGE_STREAM_HEADERS,
} from "./ui-message-stream.ts";

/** One part of an AI SDK UI message; only text and file parts are read. */
const UiPartSchema = z.looseObject({ type: z.string() });

const UiTextPartSchema = z.looseObject({ type: z.literal("text"), text: z.string() });

const UiFilePartSchema = z.looseObject({
  type: z.literal("file"),
  mediaType: z.string(),
  url: z.string(),
  filename: z.string().optional(),
});

/** An AI SDK UI message, as much of it as the chat route reads. */
const UiMessageSchema = z.looseObject({
  id: z.string().optional(),
  role: z.enum(["system", "user", "assistant"]),
  parts: z.array(UiPartSchema),
});

/** The AI SDK chat transport's request body plus the agent routes' scope fields. */
export interface AgentChatRequest {
  /** The chat id: the Zorya thread id. */
  readonly id?: unknown;
  /** The chat's messages; only the last is read. */
  readonly messages?: unknown;
  /** The new message alone, for a transport that sends only that. */
  readonly message?: unknown;
  /** `submit-message` (default) or `regenerate-message` (refused: Zorya owns the history). */
  readonly trigger?: unknown;
  readonly messageId?: unknown;
  readonly namespaceId?: unknown;
  readonly resourceId?: unknown;
  readonly ownerId?: unknown;
}

const DATA_URL = /^data:([^;,]+)?((?:;[^;,]+)*?);base64,(.*)$/s;

/**
 * A user message's text and file parts as a task: one text part is a plain
 * string; files become image (`image/*`) or file parts, inline from a
 * base64 `data:` URL or by `http(s)` URL. Other parts (reasoning, tools,
 * data) are not part of a task.
 */
export function uiMessageTask(
  parts: ReadonlyArray<z.infer<typeof UiPartSchema>>,
): { readonly task: MessageContent | undefined } | RequestRefusal {
  const content: ContentPart[] = [];
  for (const raw of parts) {
    if (raw.type === "text") {
      const part = UiTextPartSchema.safeParse(raw);
      if (!part.success)
        return { error: "invalid_message", status: 400, message: "malformed text part" };
      if (part.data.text !== "") content.push({ type: "text", text: part.data.text });
      continue;
    }
    if (raw.type !== "file") continue;
    const part = UiFilePartSchema.safeParse(raw);
    if (!part.success)
      return { error: "invalid_message", status: 400, message: "malformed file part" };
    const { mediaType, url, filename } = part.data;
    const inline = DATA_URL.exec(url);
    let source: Extract<ContentPart, { type: "file" }>["source"];
    if (inline) {
      source = { type: "base64", mediaType: inline[1] ?? mediaType, data: inline[3]! };
    } else if (/^https?:\/\//i.test(url)) {
      source = { type: "url", url, mediaType };
    } else {
      return {
        error: "invalid_message",
        status: 400,
        message: "a file part needs a base64 data: URL or an http(s) URL",
      };
    }
    content.push(
      mediaType.startsWith("image/")
        ? { type: "image", source }
        : { type: "file", source, ...(filename !== undefined && { filename }) },
    );
  }
  if (content.length === 0) return { task: undefined };
  if (content.length === 1 && content[0]!.type === "text") return { task: content[0]!.text };
  return { task: content };
}

/** Answer with a UI message stream. */
function uiStreamResponse(params: {
  readonly body: ReadableStream<Uint8Array>;
  readonly threadId: string;
  readonly turnId?: string | null;
}): Response {
  return new Response(params.body, {
    status: 200,
    headers: {
      ...UI_MESSAGE_STREAM_HEADERS,
      "x-thread-id": params.threadId,
      ...(params.turnId ? { "x-turn-id": params.turnId } : {}),
    },
  });
}

/** Serve a turn's frames as a UI message stream. */
function serveUiFrames(params: {
  readonly deps: AgentGatewayDeps;
  readonly frames: TurnFrames;
  readonly threadId: string;
  readonly continuation?: { readonly knownToolCalls: ReadonlySet<string> };
}): Response {
  const sse = serveTurnFrames({ deps: params.deps, frames: params.frames });
  return uiStreamResponse({
    body: toUiMessageStream({
      frames: sse.body!,
      ...(params.continuation !== undefined && { continuation: params.continuation }),
    }),
    threadId: params.threadId,
    turnId: sse.headers.get("x-turn-id"),
  });
}

/** Tool part states that carry the call's outcome. */
const SETTLED_TOOL_STATES = new Set(["output-available", "output-error", "output-denied"]);

/** The tool calls an assistant message shows, and those still without an outcome. */
function toolCallsOf(parts: ReadonlyArray<z.infer<typeof UiPartSchema>>): {
  readonly known: ReadonlySet<string>;
  readonly unsettled: ReadonlySet<string>;
} {
  const known = new Set<string>();
  const unsettled = new Set<string>();
  for (const part of parts) {
    if (part.type !== "dynamic-tool" && !part.type.startsWith("tool-")) continue;
    const toolCallId = part.toolCallId;
    if (typeof toolCallId !== "string") continue;
    known.add(toolCallId);
    if (!SETTLED_TOOL_STATES.has(String(part.state))) unsettled.add(toolCallId);
  }
  return { known, unsettled };
}

export function chatWithAgent(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const agentId = params.id;
    if (!agentId) return jsonError(400, "missing_id");
    const body = await readJson<AgentChatRequest>(req);
    if (!body) return jsonError(400, "missing_body");
    if (typeof body.id !== "string" || body.id.length === 0) {
      return jsonError(400, "missing_chat_id", "id (the chat id) names the thread.");
    }
    const threadId = body.id;
    if (body.trigger === "regenerate-message") {
      return jsonError(
        400,
        "regenerate_unsupported",
        "The thread's history is kept on the server; send a new message instead.",
      );
    }
    const candidate =
      body.message ?? (Array.isArray(body.messages) ? body.messages.at(-1) : undefined);
    if (candidate === undefined) return jsonError(400, "missing_message");
    const message = UiMessageSchema.safeParse(candidate);
    if (!message.success) {
      return jsonError(400, "invalid_message", z.prettifyError(message.error));
    }

    if (message.data.role === "assistant") {
      return continueChat({ deps, req, agentId, threadId, body, parts: message.data.parts });
    }
    if (message.data.role !== "user") {
      return jsonError(400, "invalid_message", "The last message must be a user message.");
    }
    const content = uiMessageTask(message.data.parts);
    if ("error" in content) return refusalResponse(content);
    const parsed = parseInvokeBody({
      req,
      body: {
        task: content.task,
        namespaceId: body.namespaceId,
        resourceId: body.resourceId,
        ownerId: body.ownerId,
      },
    });
    if ("error" in parsed) return refusalResponse(parsed);
    const turn = parseTurnKey({
      req,
      body: message.data.id !== undefined ? { turnKey: message.data.id } : null,
    });
    if ("error" in turn) return jsonError(400, turn.error);
    const started = await startThreadTurnStream({
      deps,
      req,
      agentId,
      threadId,
      invoke: parsed,
      ...(turn.turnKey !== undefined && { turnKey: turn.turnKey }),
    });
    if (started.kind === "refused") return started.response;
    return serveUiFrames({ deps, frames: started, threadId });
  };
}

/**
 * Continue the thread's latest turn after an approval: when the client's
 * last message has tool calls without an outcome, stream what the turn's
 * resume produced; else list the approvals the turn still waits for; else
 * answer an empty message.
 */
async function continueChat(params: {
  readonly deps: AgentGatewayDeps;
  readonly req: Request;
  readonly agentId: string;
  readonly threadId: string;
  readonly body: AgentChatRequest;
  readonly parts: ReadonlyArray<z.infer<typeof UiPartSchema>>;
}): Promise<Response> {
  const { deps, threadId } = params;
  const opened = await openThreadFromBody({
    deps,
    req: params.req,
    params: { id: params.agentId, threadId },
    body: params.body,
  });
  if (opened instanceof Response) return opened;
  const calls = toolCallsOf(params.parts);
  const frames =
    calls.unsettled.size > 0
      ? await approvalContinuationFrames({ deps, scoped: opened.scoped, threadId })
      : null;
  if (frames) {
    return serveUiFrames({
      deps,
      frames,
      threadId,
      continuation: { knownToolCalls: calls.known },
    });
  }
  const pending = (await opened.thread.pendingApprovals?.()) ?? [];
  if (pending.length === 0) {
    return uiStreamResponse({
      body: staticUiMessageStream([
        { type: "start", messageMetadata: { threadId } },
        { type: "finish", messageMetadata: { threadId } },
      ]),
      threadId,
    });
  }
  const turnId = pending[0]!.workflowId;
  return uiStreamResponse({
    body: staticUiMessageStream([
      { type: "start", messageMetadata: { threadId, turnId } },
      approvalRequiredChunk({
        threadId,
        turnId,
        approvals: pending.map((p) => ({
          toolCallId: p.toolCallId,
          toolName: p.toolName,
          input: p.input,
        })),
      }),
      { type: "finish", finishReason: "tool-calls", messageMetadata: { threadId, turnId } },
    ]),
    threadId,
    turnId,
  });
}
