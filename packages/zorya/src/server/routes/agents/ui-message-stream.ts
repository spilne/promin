// ---------------------------------------------------------------------------
// A turn's SSE frames as an AI SDK UI message stream.
//
// Chat UIs built on the AI SDK (`useChat`, its framework-agnostic `Chat`)
// read the "UI message stream" protocol: SSE whose every `data:` is one
// JSON chunk, ending with `data: [DONE]`, announced by the
// `x-vercel-ai-ui-message-stream: v1` response header. This module reads a
// turn's own frames (see `agent-sse.ts`) and writes those chunks, so the
// chat route serves the same turn streams — with the same backpressure,
// detach and cross-replica replay — in the protocol the UI expects:
//
//   thread               → start (messageId: the turn id; metadata: thread + turn)
//   text deltas          → start-step, text-start / text-delta / text-end
//   tool-call            → tool-input-available
//   tool-result          → tool-output-available (tool-output-error when it failed)
//   approval-requested   → tool-input-available, when the call was not announced yet
//   suspended            → data-approval-required, finish (finishReason tool-calls)
//   finish               → finish (usage and the turn's own finish reason in metadata)
//   error                → error (once), then finish (finishReason error) at the end
//   reset                → reset-step
//
// An AI SDK step is a model call plus the tool calls it made: a model
// step's text closes at its `step-end`, its tools stay in the step, and the
// next model text opens a new one. A turn answered from an earlier attempt
// (a retried turn key) streams no deltas; its `finish` text becomes one text
// part. A continuation (an approval resume appended to the client's last
// assistant message) clears the approval data part and puts the results of
// the tool calls that message shows into their existing parts. Heartbeat
// comments pass through.
// ---------------------------------------------------------------------------

/** Response header naming the UI message stream protocol version. */
export const UI_MESSAGE_STREAM_HEADER = "x-vercel-ai-ui-message-stream";
/** The UI message stream protocol version this server writes. */
export const UI_MESSAGE_STREAM_VERSION = "v1";
/** Data part type of the approvals a suspended turn waits for. */
export const APPROVAL_REQUIRED_PART = "data-approval-required";

/** Headers of a UI message stream response. */
export const UI_MESSAGE_STREAM_HEADERS = {
  "content-type": "text/event-stream",
  "cache-control": "no-cache, no-transform",
  connection: "keep-alive",
  "x-accel-buffering": "no",
  [UI_MESSAGE_STREAM_HEADER]: UI_MESSAGE_STREAM_VERSION,
} as const;

/** A tool approval a suspended turn waits for, as the approval-required data part lists it. */
export interface ChatPendingApproval {
  readonly toolCallId: string;
  readonly toolName: string;
  readonly input?: unknown;
}

/** `data` of the approval-required part. Decide each through `POST .../threads/:threadId/approve`. */
export interface ApprovalRequiredData {
  readonly threadId?: string;
  readonly turnId?: string;
  readonly approvals: ReadonlyArray<ChatPendingApproval>;
}

/** `messageMetadata` of the `start` and `finish` chunks. */
export interface ChatMessageMetadata {
  readonly threadId?: string;
  readonly turnId?: string;
  /** The turn's own finish reason (`finish` only), e.g. `max_steps` or `budget_exceeded`. */
  readonly finishReason?: string;
  readonly usage?: {
    readonly inputTokens: number;
    readonly outputTokens: number;
    readonly cacheReadTokens?: number;
    readonly cacheWriteTokens?: number;
  };
}

/** The UI message stream finish reasons. */
export type UiFinishReason =
  | "stop"
  | "length"
  | "content-filter"
  | "tool-calls"
  | "error"
  | "interrupted"
  | "other";

/** The UI message stream chunks this server writes (a subset of the protocol). */
export type UiMessageChunk =
  | {
      readonly type: "start";
      readonly messageId?: string;
      readonly messageMetadata?: ChatMessageMetadata;
    }
  | { readonly type: "start-step" }
  | { readonly type: "finish-step" }
  | { readonly type: "reset-step" }
  | { readonly type: "text-start"; readonly id: string }
  | { readonly type: "text-delta"; readonly id: string; readonly delta: string }
  | { readonly type: "text-end"; readonly id: string }
  | {
      readonly type: "tool-input-available";
      readonly toolCallId: string;
      readonly toolName: string;
      readonly input: unknown;
    }
  | {
      readonly type: "tool-output-available";
      readonly toolCallId: string;
      readonly output: unknown;
    }
  | { readonly type: "tool-output-error"; readonly toolCallId: string; readonly errorText: string }
  | {
      readonly type: typeof APPROVAL_REQUIRED_PART;
      readonly id?: string;
      readonly data: ApprovalRequiredData;
    }
  | { readonly type: "error"; readonly errorText: string }
  | {
      readonly type: "finish";
      readonly finishReason?: UiFinishReason;
      readonly messageMetadata?: ChatMessageMetadata;
    };

const encoder = new TextEncoder();

/** One chunk as an SSE event. */
export function encodeUiChunk(chunk: UiMessageChunk): Uint8Array {
  return encoder.encode(`data: ${JSON.stringify(chunk)}\n\n`);
}

const DONE = encoder.encode("data: [DONE]\n\n");
const HEARTBEAT = encoder.encode(": heartbeat\n\n");

/** A turn's finish reason in the UI protocol's terms. */
function uiFinishReason(reason: unknown): UiFinishReason {
  switch (reason) {
    case "stop":
      return "stop";
    case "tool_use":
      return "tool-calls";
    case "length":
      return "length";
    case "cancelled":
      return "interrupted";
    case "error":
      return "error";
    default:
      return "other";
  }
}

/**
 * A tool result for the UI: a JSON object or array (a tool's structured
 * output, stringified for the model) is parsed back; anything else stays
 * the text the model saw.
 */
function toolOutput(content: string): unknown {
  const trimmed = content.trimStart();
  if (!trimmed.startsWith("{") && !trimmed.startsWith("[")) return content;
  try {
    return JSON.parse(content) as unknown;
  } catch {
    return content;
  }
}

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

function str(value: unknown): string | undefined {
  return typeof value === "string" ? value : undefined;
}

/** A `finish` frame's usage, when it has one. */
function usageOf(value: unknown): ChatMessageMetadata["usage"] {
  const usage = record(value);
  const count = (v: unknown): number | undefined => (typeof v === "number" ? v : undefined);
  const inputTokens = count(usage.inputTokens);
  const outputTokens = count(usage.outputTokens);
  if (inputTokens === undefined || outputTokens === undefined) return undefined;
  const cacheReadTokens = count(usage.cacheReadTokens);
  const cacheWriteTokens = count(usage.cacheWriteTokens);
  return {
    inputTokens,
    outputTokens,
    ...(cacheReadTokens !== undefined && { cacheReadTokens }),
    ...(cacheWriteTokens !== undefined && { cacheWriteTokens }),
  };
}

/** The turn frames → UI chunks state machine. */
class UiChunkMapper {
  private started = false;
  private textId: string | null = null;
  private stepOpen = false;
  /** The open step's model call ended: its tools stay in it, the next text opens a new one. */
  private modelStepEnded = false;
  private errored = false;
  private finished = false;
  private threadId: string | undefined;
  private turnId: string | undefined;
  private sawText = false;
  private clearedApprovals = false;
  private readonly announced = new Set<string>();
  private readonly approvals = new Map<string, ChatPendingApproval>();
  /** Tool calls the client's message already shows: not announced again, their results join them. */
  private readonly known: ReadonlySet<string>;
  /** The frames continue a turn the client's last message shows (an approval resume). */
  private readonly continuation: boolean;

  constructor(params: {
    readonly knownToolCalls?: ReadonlySet<string>;
    readonly continuation?: boolean;
  }) {
    this.known = params.knownToolCalls ?? new Set();
    this.continuation = params.continuation === true;
  }

  /** True once a terminal frame (`finish` / `suspended`) was mapped. */
  get done(): boolean {
    return this.finished;
  }

  frame(params: {
    readonly event: string | null;
    readonly data: unknown;
    readonly seq: number | undefined;
  }): UiMessageChunk[] {
    if (this.finished) return [];
    const out: UiMessageChunk[] = [];
    const data = record(params.data);
    switch (params.event) {
      case null: {
        const delta = str(data.delta);
        if (delta === undefined) break;
        this.start(out);
        this.text({ out, delta, seq: params.seq });
        break;
      }
      case "thread":
        this.threadId = str(data.threadId) ?? this.threadId;
        this.turnId = str(data.turnId) ?? this.turnId;
        this.start(out);
        if (this.continuation && !this.clearedApprovals && this.turnId !== undefined) {
          // The approvals the client shows for this turn were decided.
          this.clearedApprovals = true;
          out.push(
            approvalRequiredChunk({
              ...(this.threadId !== undefined && { threadId: this.threadId }),
              turnId: this.turnId,
              approvals: [],
            }),
          );
        }
        break;
      case "step-end":
        if (record(data.step).type === "llm") {
          this.closeText(out);
          this.modelStepEnded = true;
        }
        break;
      case "tool-call": {
        const toolCallId = str(data.toolCallId);
        const toolName = str(data.toolName);
        if (toolCallId === undefined || toolName === undefined) break;
        if (this.known.has(toolCallId)) {
          this.start(out);
          this.closeText(out);
          this.announced.add(toolCallId);
          break;
        }
        this.toolPart(out);
        this.announce({ out, toolCallId, toolName, input: data.input });
        break;
      }
      case "tool-result": {
        const toolCallId = str(data.toolCallId);
        const toolName = str(data.toolName);
        const content = str(data.content);
        if (toolCallId === undefined || toolName === undefined || content === undefined) break;
        if (this.known.has(toolCallId)) {
          // The part is in an earlier step of the client's message: update it there.
          this.start(out);
          this.closeText(out);
        } else {
          this.toolPart(out);
        }
        if (!this.announced.has(toolCallId) && !this.known.has(toolCallId)) {
          this.announce({
            out,
            toolCallId,
            toolName,
            input: this.approvals.get(toolCallId)?.input ?? null,
          });
        }
        this.approvals.delete(toolCallId);
        // The model call that made it is over: the next text is the next step's.
        this.modelStepEnded = true;
        out.push(
          data.failed === true
            ? { type: "tool-output-error", toolCallId, errorText: content }
            : { type: "tool-output-available", toolCallId, output: toolOutput(content) },
        );
        break;
      }
      case "approval-requested": {
        const toolCallId = str(data.toolCallId);
        const toolName = str(data.toolName);
        if (toolCallId === undefined || toolName === undefined) break;
        if (!this.known.has(toolCallId)) {
          this.toolPart(out);
          if (!this.announced.has(toolCallId)) {
            this.announce({ out, toolCallId, toolName, input: data.input });
          }
        }
        this.approvals.set(toolCallId, { toolCallId, toolName, input: data.input });
        break;
      }
      case "reset":
        if (!this.stepOpen) break;
        this.textId = null;
        this.modelStepEnded = false;
        out.push({ type: "reset-step" });
        break;
      case "suspended": {
        this.start(out);
        this.closeStep(out);
        const toolCallId = str(data.toolCallId);
        const toolName = str(data.toolName);
        if (this.approvals.size === 0 && toolCallId !== undefined && toolName !== undefined) {
          this.approvals.set(toolCallId, { toolCallId, toolName });
        }
        out.push(
          approvalRequiredChunk({
            ...(this.threadId !== undefined && { threadId: this.threadId }),
            ...(this.turnId !== undefined && { turnId: this.turnId }),
            approvals: [...this.approvals.values()],
          }),
        );
        out.push({ type: "finish", finishReason: "tool-calls", messageMetadata: this.meta() });
        this.finished = true;
        break;
      }
      case "finish": {
        this.start(out);
        // A turn answered from an earlier attempt streams no deltas: its answer is here.
        const answer = str(data.text);
        if (!this.sawText && !this.errored && answer !== undefined && answer !== "") {
          this.text({ out, delta: answer, seq: params.seq });
        }
        this.closeStep(out);
        const finishReason = str(data.finishReason);
        const usage = usageOf(data.usage);
        out.push({
          type: "finish",
          finishReason: this.errored ? "error" : uiFinishReason(finishReason),
          messageMetadata: {
            ...this.meta(),
            ...(finishReason !== undefined && { finishReason }),
            ...(usage !== undefined && { usage }),
          },
        });
        this.finished = true;
        break;
      }
      case "error": {
        if (this.errored) break;
        this.start(out);
        this.closeText(out);
        this.errored = true;
        const code = str(data.error);
        const requestId = str(data.requestId);
        out.push({
          type: "error",
          errorText:
            str(data.message) ??
            (code !== undefined
              ? requestId !== undefined
                ? `${code} (request ${requestId})`
                : code
              : "stream_failed"),
        });
        break;
      }
      default:
        break;
    }
    return out;
  }

  /** Chunks that close the stream when the frames end without a terminal frame. */
  end(): UiMessageChunk[] {
    if (this.finished) return [];
    const out: UiMessageChunk[] = [];
    if (this.started) this.closeStep(out);
    if (this.errored) {
      this.start(out);
      out.push({ type: "finish", finishReason: "error", messageMetadata: this.meta() });
    }
    this.finished = true;
    return out;
  }

  private meta(): ChatMessageMetadata {
    return {
      ...(this.threadId !== undefined && { threadId: this.threadId }),
      ...(this.turnId !== undefined && { turnId: this.turnId }),
    };
  }

  private start(out: UiMessageChunk[]): void {
    if (this.started) return;
    this.started = true;
    out.push({
      type: "start",
      ...(this.turnId !== undefined && { messageId: this.turnId }),
      messageMetadata: this.meta(),
    });
  }

  private text(params: {
    readonly out: UiMessageChunk[];
    readonly delta: string;
    readonly seq: number | undefined;
  }): void {
    const { out } = params;
    this.sawText = true;
    if (this.modelStepEnded) this.closeStep(out);
    this.openStep(out);
    if (this.textId === null) {
      this.textId = `text-${params.seq ?? this.announced.size}`;
      out.push({ type: "text-start", id: this.textId });
    }
    out.push({ type: "text-delta", id: this.textId, delta: params.delta });
  }

  private openStep(out: UiMessageChunk[]): void {
    if (this.stepOpen) return;
    this.stepOpen = true;
    this.modelStepEnded = false;
    out.push({ type: "start-step" });
  }

  private closeText(out: UiMessageChunk[]): void {
    if (this.textId === null) return;
    out.push({ type: "text-end", id: this.textId });
    this.textId = null;
  }

  private closeStep(out: UiMessageChunk[]): void {
    this.closeText(out);
    if (!this.stepOpen) return;
    this.stepOpen = false;
    this.modelStepEnded = false;
    out.push({ type: "finish-step" });
  }

  /** Tool parts belong to the open step (the model call that made them). */
  private toolPart(out: UiMessageChunk[]): void {
    this.start(out);
    this.closeText(out);
    this.openStep(out);
  }

  private announce(params: {
    readonly out: UiMessageChunk[];
    readonly toolCallId: string;
    readonly toolName: string;
    readonly input: unknown;
  }): void {
    this.announced.add(params.toolCallId);
    params.out.push({
      type: "tool-input-available",
      toolCallId: params.toolCallId,
      toolName: params.toolName,
      input: params.input ?? null,
    });
  }
}

/** The approval-required data part. Its id names the turn, so a later one replaces it. */
export function approvalRequiredChunk(data: ApprovalRequiredData): UiMessageChunk {
  return {
    type: APPROVAL_REQUIRED_PART,
    ...(data.turnId !== undefined && { id: `approvals:${data.turnId}` }),
    data,
  };
}

/** One SSE frame's fields; null for a frame with no `data:` (a comment). */
function parseFrame(
  raw: string,
): { readonly event: string | null; readonly data: string; readonly id: string | null } | null {
  let event: string | null = null;
  let id: string | null = null;
  const data: string[] = [];
  for (const line of raw.split("\n")) {
    if (line.startsWith(":")) continue;
    if (line.startsWith("event:")) event = line.slice(6).trim();
    else if (line.startsWith("id:")) id = line.slice(3).trim();
    else if (line.startsWith("data:")) data.push(line.slice(5).replace(/^ /, ""));
  }
  return data.length === 0 ? null : { event, data: data.join("\n"), id };
}

/** The sequence number of an event id `<turnId>:<seq>`. */
function seqOf(id: string | null): number | undefined {
  if (id === null) return undefined;
  const seq = Number(id.slice(id.lastIndexOf(":") + 1));
  return Number.isSafeInteger(seq) && seq >= 0 ? seq : undefined;
}

/**
 * Read a turn's SSE frames (`frames`, a turn stream response body) and
 * write them as a UI message stream. Cancelling the result cancels the
 * frames' body (a turn stream detaches; the turn runs on).
 */
export function toUiMessageStream(params: {
  readonly frames: ReadableStream<Uint8Array>;
  /**
   * The frames continue the turn of the client's last message (an approval
   * resume): the approval data part is cleared, and the tool calls that
   * message already shows (`knownToolCalls`) get their results in place.
   */
  readonly continuation?: { readonly knownToolCalls: ReadonlySet<string> };
}): ReadableStream<Uint8Array> {
  const reader = params.frames.getReader();
  const decoder = new TextDecoder();
  const mapper = new UiChunkMapper(
    params.continuation
      ? { continuation: true, knownToolCalls: params.continuation.knownToolCalls }
      : {},
  );
  let buffer = "";
  let closed = false;
  const close = (controller: ReadableStreamDefaultController<Uint8Array>): void => {
    if (closed) return;
    closed = true;
    for (const chunk of mapper.end()) controller.enqueue(encodeUiChunk(chunk));
    controller.enqueue(DONE);
    controller.close();
    void reader.cancel().catch(() => {});
  };
  return new ReadableStream<Uint8Array>({
    pull: async (controller) => {
      while (!closed) {
        const sep = buffer.indexOf("\n\n");
        if (sep !== -1) {
          const raw = buffer.slice(0, sep);
          buffer = buffer.slice(sep + 2);
          const frame = parseFrame(raw);
          if (!frame) {
            if (raw.trim() !== "") {
              controller.enqueue(HEARTBEAT);
              return;
            }
            continue;
          }
          let data: unknown;
          try {
            data = JSON.parse(frame.data) as unknown;
          } catch {
            continue;
          }
          const chunks = mapper.frame({ event: frame.event, data, seq: seqOf(frame.id) });
          for (const chunk of chunks) controller.enqueue(encodeUiChunk(chunk));
          if (mapper.done) close(controller);
          if (chunks.length > 0) return;
          continue;
        }
        const { value, done } = await reader.read();
        if (done) {
          close(controller);
          return;
        }
        buffer += decoder.decode(value, { stream: true }).replace(/\r\n/g, "\n");
      }
    },
    cancel: async (reason) => {
      closed = true;
      await reader.cancel(reason).catch(() => {});
    },
  });
}

/** A UI message stream of fixed chunks (for answers that run no turn). */
export function staticUiMessageStream(
  chunks: ReadonlyArray<UiMessageChunk>,
): ReadableStream<Uint8Array> {
  return new ReadableStream<Uint8Array>({
    start(controller) {
      for (const chunk of chunks) controller.enqueue(encodeUiChunk(chunk));
      controller.enqueue(DONE);
      controller.close();
    },
  });
}
