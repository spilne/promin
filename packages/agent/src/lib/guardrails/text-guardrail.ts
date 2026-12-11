import type { LLMResponse } from "../llm-provider.ts";
import type { Message } from "../message.ts";
import type { MessageContent } from "../content-part.ts";
import type { GuardrailStage } from "./types.ts";

export type TextGuardrailValue<S extends GuardrailStage> = S extends "input"
  ? Message[]
  : S extends "output"
    ? LLMResponse
    : string;

/** Map text-bearing fields without touching media, tool calls, or response metadata. */
export function mapGuardrailText<S extends GuardrailStage>(
  value: TextGuardrailValue<S>,
  stage: S,
  map: (text: string) => string,
  options: { readonly inputRoles?: ReadonlySet<Message["role"]> } = {},
): TextGuardrailValue<S> {
  if (stage === "stream") return map(value as string) as TextGuardrailValue<S>;
  if (stage === "output") {
    const response = value as LLMResponse;
    if (response.content === null) return value;
    const content = map(response.content);
    return (
      content === response.content ? response : { ...response, content }
    ) as TextGuardrailValue<S>;
  }
  return mapMessages(value as Message[], map, options.inputRoles) as TextGuardrailValue<S>;
}

function mapMessages(
  messages: Message[],
  map: (text: string) => string,
  roles?: ReadonlySet<Message["role"]>,
): Message[] {
  let changed = false;
  const mapped = messages.map((message): Message => {
    if (roles && !roles.has(message.role)) return message;
    if (message.role === "user") {
      const content = mapContent(message.content, map);
      if (content === message.content) return message;
      changed = true;
      return { ...message, content };
    }
    const content = map(message.content ?? "");
    if (content === (message.content ?? "")) return message;
    changed = true;
    return { ...message, content } as Message;
  });
  return changed ? mapped : messages;
}

function mapContent(content: MessageContent, map: (text: string) => string): MessageContent {
  if (typeof content === "string") return map(content);
  let changed = false;
  const parts = content.map((part) => {
    if (part.type !== "text") return part;
    const text = map(part.text);
    if (text === part.text) return part;
    changed = true;
    return { ...part, text };
  });
  return changed ? parts : content;
}
