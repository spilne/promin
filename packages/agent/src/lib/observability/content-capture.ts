// ---------------------------------------------------------------------------
// Opt-in content capture for agent spans: prompts, system instructions,
// responses and tool payloads, in the GenAI conventions' message shape.
//
// Off by default. When a trace exporter asks for content
// (`AgentTraceExporter.captureContent`), the engine hands it the turn's
// `TurnContent`; this module turns it into span attributes:
//
//   chat span          gen_ai.system_instructions  [{type:"text",content}]
//                      gen_ai.input.messages       [{role,parts:[...]}]
//                      gen_ai.output.messages      [{role:"assistant",parts,finish_reason}]
//   execute_tool span  gen_ai.tool.call.arguments  JSON
//                      gen_ai.tool.call.result     JSON or text
//
// Values are JSON strings (OpenTelemetry span attributes cannot hold
// structured maps), which the conventions allow on spans. Every text goes
// through `redact` and is then cut to `maxLength`; an input-messages
// attribute over `maxMessagesLength` drops its oldest messages and says how
// many in `promin.content.dropped_messages`.
//
// Results of tools that read vault secrets are never captured: the engine
// replaces them (in tool spans and in every later input message) with
// `SECRET_TOOL_RESULT_PLACEHOLDER` before content leaves the turn.
// ---------------------------------------------------------------------------

import { describeContent } from "../content-text.ts";
import type { AssistantMessage, Message } from "../message.ts";
import { GEN_AI_ATTRIBUTES, PROMIN_AGENT_ATTRIBUTES } from "./gen-ai-conventions.ts";

/** Which piece of content a text belongs to, for `redact`. */
export type CapturedContentKind =
  | "system_instructions"
  | "input"
  | "output"
  | "tool_arguments"
  | "tool_result";

export interface AgentContentCaptureOptions {
  /**
   * Rewrite (mask, hash, drop) each text before it is recorded. Runs on
   * every message text, every tool argument payload (as JSON) and every
   * tool result. Return `""` to drop the text's content.
   */
  readonly redact?: (part: { readonly kind: CapturedContentKind; readonly text: string }) => string;
  /** Longest text (characters) kept per message part or tool payload. Default 16 384. */
  readonly maxLength?: number;
  /**
   * Longest `gen_ai.input.messages` / `gen_ai.output.messages` value
   * (characters of JSON). Oldest input messages are dropped to fit.
   * Default 131 072.
   */
  readonly maxMessagesLength?: number;
}

export const DEFAULT_CONTENT_MAX_LENGTH = 16_384;
export const DEFAULT_CONTENT_MAX_MESSAGES_LENGTH = 131_072;

/** Recorded instead of the result of a tool that reads vault secrets. */
export const SECRET_TOOL_RESULT_PLACEHOLDER = "[omitted: the tool reads vault secrets]";

/** One LLM call of a turn: what was sent, and the assistant message that came back. */
export interface TurnLlmCallContent {
  readonly step: number;
  readonly input: ReadonlyArray<Message>;
  readonly output: AssistantMessage;
  readonly finishReason?: string;
}

/** One tool call's payloads. */
export interface TurnToolCallContent {
  readonly arguments: unknown;
  readonly result?: string;
  readonly isError?: boolean;
}

/**
 * The content of one turn, handed to a trace exporter that sets
 * `captureContent`. Results of tools that read vault secrets are already
 * replaced with `SECRET_TOOL_RESULT_PLACEHOLDER`.
 */
export interface TurnContent {
  /** One entry per think step, in order. */
  readonly llmCalls: ReadonlyArray<TurnLlmCallContent>;
  /** Payloads by tool call id. */
  readonly toolCalls: Readonly<Record<string, TurnToolCallContent>>;
}

type Part =
  | { readonly type: "text"; readonly content: string }
  | {
      readonly type: "tool_call";
      readonly id: string;
      readonly name: string;
      readonly arguments: unknown;
    }
  | { readonly type: "tool_call_response"; readonly id: string; readonly result: string };

interface ChatMessage {
  readonly role: Message["role"];
  readonly parts: ReadonlyArray<Part>;
  readonly finish_reason?: string;
}

type ContentAttributes = Record<string, string | number>;

/** The resolved capture settings. */
export class ContentRecorder {
  private readonly redactFn: AgentContentCaptureOptions["redact"];
  private readonly maxLength: number;
  private readonly maxMessagesLength: number;

  constructor(options: AgentContentCaptureOptions = {}) {
    this.redactFn = options.redact;
    this.maxLength = options.maxLength ?? DEFAULT_CONTENT_MAX_LENGTH;
    this.maxMessagesLength = options.maxMessagesLength ?? DEFAULT_CONTENT_MAX_MESSAGES_LENGTH;
  }

  /** Redact, then truncate, one text. */
  text(params: { readonly kind: CapturedContentKind; readonly text: string }): string {
    const redacted = this.redactFn ? this.redactFn(params) : params.text;
    if (redacted.length <= this.maxLength) return redacted;
    return `${redacted.slice(0, this.maxLength)}…[truncated ${redacted.length - this.maxLength} chars]`;
  }

  /** A JSON payload (tool arguments): redacted and truncated as text, kept structured when it still parses. */
  payload(params: { readonly kind: CapturedContentKind; readonly value: unknown }): unknown {
    const json = typeof params.value === "string" ? params.value : safeJson(params.value);
    const text = this.text({ kind: params.kind, text: json });
    if (text === json && typeof params.value !== "string") return params.value;
    try {
      return JSON.parse(text) as unknown;
    } catch {
      return text;
    }
  }

  /** `gen_ai.system_instructions`, `gen_ai.input.messages` and `gen_ai.output.messages` of a chat span. */
  llmCallAttributes(call: TurnLlmCallContent): ContentAttributes {
    const attrs: ContentAttributes = {};
    // Leading system messages are the instructions; later ones are part of the history.
    let start = 0;
    const instructions: Part[] = [];
    while (start < call.input.length && call.input[start]!.role === "system") {
      const content = this.text({
        kind: "system_instructions",
        text: describeContent(call.input[start]!.content ?? ""),
      });
      instructions.push({ type: "text", content });
      start++;
    }
    if (instructions.length > 0) {
      attrs[GEN_AI_ATTRIBUTES.systemInstructions] = JSON.stringify(instructions);
    }
    const input = call.input.slice(start).map((m) => this.message({ message: m, kind: "input" }));
    let dropped = 0;
    let json = JSON.stringify(input);
    while (json.length > this.maxMessagesLength && input.length > 1) {
      input.shift();
      dropped++;
      json = JSON.stringify(input);
    }
    attrs[GEN_AI_ATTRIBUTES.inputMessages] = json;
    if (dropped > 0) attrs[PROMIN_AGENT_ATTRIBUTES.contentDroppedMessages] = dropped;
    const output: ChatMessage = {
      ...this.message({ message: call.output, kind: "output" }),
      ...(call.finishReason !== undefined && { finish_reason: call.finishReason }),
    };
    attrs[GEN_AI_ATTRIBUTES.outputMessages] = JSON.stringify([output]);
    return attrs;
  }

  /** `gen_ai.tool.call.arguments` and `gen_ai.tool.call.result` of a tool span. */
  toolCallAttributes(call: TurnToolCallContent): ContentAttributes {
    const attrs: ContentAttributes = {};
    const args = this.payload({ kind: "tool_arguments", value: call.arguments ?? {} });
    attrs[GEN_AI_ATTRIBUTES.toolCallArguments] = typeof args === "string" ? args : safeJson(args);
    if (call.result !== undefined) {
      attrs[GEN_AI_ATTRIBUTES.toolCallResult] = this.text({
        kind: "tool_result",
        text: call.result,
      });
    }
    return attrs;
  }

  private message(params: {
    readonly message: Message;
    readonly kind: "input" | "output";
  }): ChatMessage {
    const { message, kind } = params;
    if (message.role === "tool") {
      return {
        role: "tool",
        parts: [
          {
            type: "tool_call_response",
            id: message.toolCallId,
            result: this.text({ kind: "tool_result", text: message.content }),
          },
        ],
      };
    }
    const parts: Part[] = [];
    if (message.content) {
      // Media parts are captured as placeholders: inline bytes never go on a span.
      parts.push({
        type: "text",
        content: this.text({ kind, text: describeContent(message.content) }),
      });
    }
    if (message.role === "assistant") {
      for (const call of message.toolCalls ?? []) {
        parts.push({
          type: "tool_call",
          id: call.id,
          name: call.name,
          arguments: this.payload({ kind: "tool_arguments", value: call.input ?? {} }),
        });
      }
    }
    return { role: message.role, parts };
  }
}

function safeJson(value: unknown): string {
  try {
    return JSON.stringify(value) ?? "null";
  } catch {
    return String(value);
  }
}

/**
 * Replace the results of the given tool calls — in `toolCalls` and in every
 * input message — with `SECRET_TOOL_RESULT_PLACEHOLDER`.
 */
export function withoutSecretResults(params: {
  readonly content: TurnContent;
  readonly secretCallIds: ReadonlySet<string>;
}): TurnContent {
  const { content, secretCallIds } = params;
  if (secretCallIds.size === 0) return content;
  const hide = (m: Message): Message =>
    m.role === "tool" && secretCallIds.has(m.toolCallId)
      ? { ...m, content: SECRET_TOOL_RESULT_PLACEHOLDER }
      : m;
  return {
    llmCalls: content.llmCalls.map((call) => ({ ...call, input: call.input.map(hide) })),
    toolCalls: Object.fromEntries(
      Object.entries(content.toolCalls).map(([id, call]) => [
        id,
        secretCallIds.has(id) && call.result !== undefined
          ? { ...call, result: SECRET_TOOL_RESULT_PLACEHOLDER }
          : call,
      ]),
    ),
  };
}
