import type { MediaPart, MessageContent } from "./content-part.ts";

export interface SystemMessage {
  role: "system";
  content: string;
}

export interface UserMessage {
  role: "user";
  /**
   * A plain string, or a non-empty list of text / image / file parts
   * (`content-part.ts`). Read the text of either with `contentText`.
   */
  content: MessageContent;
  /** Serialized source info stamped by the agent runtime for non-interactive triggers. */
  metadata?: Readonly<Record<string, unknown>>;
}

export interface ToolCall {
  id: string;
  name: string;
  input: unknown;
  /**
   * Set by the adapter when the model's tool arguments could not be parsed
   * (malformed or truncated JSON); `input` is then `{}`. The tool is not
   * run: the agent returns this message to the model as the tool result.
   */
  inputError?: string;
}

/**
 * Reasoning the model produced before its answer, kept so it can be sent
 * back on later calls of the same turn (providers need it to continue a
 * tool-calling turn with the same reasoning).
 *
 * `format` names the wire format the block came from. An adapter replays
 * only blocks of its own format and leaves the others out, so a turn that
 * moves between providers (failover, routing) never sends one provider's
 * opaque reasoning to another.
 */
export interface ThinkingBlock {
  /** Readable reasoning text (Anthropic's thinking, OpenAI's reasoning summary). May be empty. */
  thinking: string;
  /**
   * Opaque token the provider needs to replay the block: Anthropic's
   * signature, OpenAI's encrypted reasoning content. Empty when the
   * format carries its replay data in `data` instead.
   */
  signature: string;
  /**
   * Wire format of the block. Absent: Anthropic Messages. Others:
   * `"openai-responses"`, and `"ai-sdk:<provider>"` from `@promin/ai-sdk`.
   */
  format?: string;
  /**
   * JSON replay data the format needs besides `signature` (the reasoning
   * item id for `"openai-responses"`, provider metadata for AI SDK
   * providers). Stored with the message; never shown to the model as text.
   */
  data?: Readonly<Record<string, unknown>>;
}

export interface AssistantMessage {
  role: "assistant";
  content: string | null;
  toolCalls?: ToolCall[];
  /** Extended-thinking blocks emitted before the text response. Must be replayed verbatim on subsequent turns. */
  thinkingBlocks?: ThinkingBlock[];
  /**
   * Structured side-channel data, persisted with the message but never
   * sent to the LLM. The engine stamps a turn's final assistant message
   * with the turn's trace (`TURN_TRACE_META_KEY`).
   */
  metadata?: Readonly<Record<string, unknown>>;
}

export interface ToolResultMessage {
  role: "tool";
  toolCallId: string;
  content: string;
  /**
   * Pictures and files the model sees next to `content`, from
   * `AgentTool.toModelMedia`. An adapter leaves out what its provider does
   * not take, and says so in the text.
   */
  media?: ReadonlyArray<MediaPart>;
  /**
   * `true` when `content` reports a failure instead of the tool's output:
   * invalid input, a thrown error, a timeout, a cancellation, a rejected
   * approval, an unknown tool or an outcome lost to a crash. Adapters that
   * support it forward the flag to the model (Anthropic `is_error`);
   * consumers branch on it instead of sniffing the content text.
   */
  isError?: boolean;
  /**
   * Structured side-channel data, persisted with the message but NOT
   * shown to the LLM (only `content` reaches the model). A tool emits it
   * via `AgentTool.toResultMetadata`. Used by `callAgent` to carry the
   * sub-agent run's trace for the cross-thread graph view.
   */
  metadata?: Readonly<Record<string, unknown>>;
}

export type Message = SystemMessage | UserMessage | AssistantMessage | ToolResultMessage;
