import type { MediaPart } from "../content-part.ts";
import type { Message, ToolResultMessage } from "../message.ts";
import {
  UnsupportedContentError,
  assertMediaSupported,
  type ContentSupport,
} from "./content-support.ts";

/**
 * A tool result with only the media the provider takes. The model reads in
 * the text which ones it cannot see. Unlike with a person's message this is
 * no error: the tool already ran, and its result stays in the history.
 */
export function withSendableMedia(params: {
  readonly message: ToolResultMessage;
  readonly provider: string;
  readonly support: ContentSupport;
}): { readonly content: string; readonly media: ReadonlyArray<MediaPart> } {
  const { message, provider, support } = params;
  const media: MediaPart[] = [];
  const lines = [message.content];
  for (const part of message.media ?? []) {
    try {
      assertMediaSupported({ provider, support, part });
      media.push(part);
    } catch (error) {
      if (!(error instanceof UnsupportedContentError)) throw error;
      const label = part.type === "image" ? part.alt : part.filename;
      lines.push(`[${part.type} not shown${label ? `: ${label}` : ""}: ${error.message}]`);
    }
  }
  return { content: lines.join("\n"), media };
}

/**
 * For providers whose tool results are only text: the media of each group of
 * tool results follows it as a user message.
 */
export function mediaAfterToolResults(params: {
  readonly messages: ReadonlyArray<Message>;
  readonly provider: string;
  readonly support: ContentSupport;
}): Message[] {
  const { messages, provider, support } = params;
  const result: Message[] = [];
  let waiting: MediaPart[] = [];
  const flush = () => {
    if (waiting.length === 0) return;
    const text = "What the tools above returned besides text:";
    result.push({ role: "user", content: [{ type: "text", text }, ...waiting] });
    waiting = [];
  };
  for (const message of messages) {
    if (message.role !== "tool") {
      flush();
      result.push(message);
      continue;
    }
    if (!message.media?.length) {
      result.push(message);
      continue;
    }
    const { media: _, ...rest } = message;
    const { content, media } = withSendableMedia({ message, provider, support });
    result.push({ ...rest, content });
    waiting.push(...media);
  }
  flush();
  return result;
}
