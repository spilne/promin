import { describe, expect, it } from "bun:test";
import { filePart, imagePart } from "../../content-text.ts";
import type { Message } from "../../message.ts";
import type { LLMProvider } from "../../llm-provider.ts";
import { anthropic } from "../anthropic.ts";
import { ollama } from "../ollama.ts";
import { openai } from "../openai.ts";
import { openaiResponses } from "../openai-responses.ts";
import { fakeFetch, jsonResponse } from "./fake-fetch.ts";

const image = imagePart({ data: "iVBORw0KGgo=", mediaType: "image/png", alt: "cat.png" });
const url = "data:image/png;base64,iVBORw0KGgo=";
const calls = ["c1", "c2"].map((id) => ({ id, name: "view_file", input: {} }));
const messages: Message[] = [
  { role: "user", content: "look" },
  { role: "assistant", content: null, toolCalls: calls },
  { role: "tool", toolCallId: "c1", content: "cat.png:", media: [image] },
  { role: "tool", toolCallId: "c2", content: "plain" },
];

/** What the provider is sent, whatever it answers. */
async function sent(
  create: (fetch: typeof globalThis.fetch) => LLMProvider,
  input: Message[] = messages,
): Promise<{ messages: unknown[]; input: unknown[] }> {
  const { fetch, requests } = fakeFetch(() => jsonResponse({}));
  await create(fetch as typeof globalThis.fetch)
    .chat({ messages: input })
    .catch(() => {});
  return requests[0]!.body as unknown as { messages: unknown[]; input: unknown[] };
}

describe("media of a tool result", () => {
  it("is part of the result for Anthropic", async () => {
    const body = await sent((fetch) => anthropic("claude", { apiKey: "k", fetch }));
    const source = { type: "base64", media_type: "image/png", data: "iVBORw0KGgo=" };
    expect(body.messages.at(-1)).toMatchObject({
      role: "user",
      content: [
        {
          type: "tool_result",
          tool_use_id: "c1",
          content: [
            { type: "text", text: "cat.png:" },
            { type: "image", source },
          ],
        },
        { type: "tool_result", tool_use_id: "c2" },
      ],
    });
  });

  it("is part of the result for the Responses API", async () => {
    const body = await sent((fetch) => openaiResponses("gpt", { apiKey: "k", fetch }));
    expect(body.input.slice(-2)).toEqual([
      {
        type: "function_call_output",
        call_id: "c1",
        output: [
          { type: "input_text", text: "cat.png:" },
          { type: "input_image", image_url: url, detail: "auto" },
        ],
      },
      { type: "function_call_output", call_id: "c2", output: "plain" },
    ]);
  });

  it("follows all results of the step for Chat Completions", async () => {
    const body = await sent((fetch) => openai("gpt", { apiKey: "k", fetch }));
    expect(body.messages.slice(-3)).toEqual([
      { role: "tool", tool_call_id: "c1", content: "cat.png:" },
      { role: "tool", tool_call_id: "c2", content: "plain" },
      {
        role: "user",
        content: [
          expect.objectContaining({ type: "text" }),
          { type: "image_url", image_url: { url } },
        ],
      },
    ]);
  });

  it("becomes a line of text where the provider cannot take it", async () => {
    const pdf = filePart({ data: "JVBERi0=", mediaType: "application/pdf", filename: "a.pdf" });
    const result: Message = { role: "tool", toolCallId: "c1", content: "a.pdf:", media: [pdf] };
    const body = await sent(
      (fetch) => ollama({ model: "llama", fetch }),
      [...messages.slice(0, 2), result],
    );
    const last = body.messages.at(-1) as { role: string; content: string };
    expect(last.role).toBe("tool");
    expect(last.content).toContain("[file not shown: a.pdf:");
  });
});
