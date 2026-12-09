// ---------------------------------------------------------------------------
// Image and file parts in each adapter's request: Anthropic image / document
// blocks, OpenAI image_url / file parts (and the Gemini and llama.cpp
// variants), Ollama's images array — and the typed, non-retryable error for
// a part a provider can't take, raised before any request is made.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { anthropic } from "../anthropic.ts";
import { openai } from "../openai.ts";
import { gemini } from "../gemini.ts";
import { llamacpp } from "../llamacpp.ts";
import { ollama } from "../ollama.ts";
import { resilientLLM } from "../resilient-llm.ts";
import { UnsupportedContentError } from "../content-support.ts";
import { classifyLLMError } from "../llm-error-classification.ts";
import { filePart, imagePart, textPart } from "../../content-text.ts";
import type { ContentPart } from "../../content-part.ts";
import type { Message } from "../../message.ts";
import type { LLMProvider } from "../../llm-provider.ts";
import { collect, fakeFetch, jsonResponse } from "./fake-fetch.ts";

const PNG = "iVBORw0KGgo=";
const PDF = "JVBERi0xLjQ=";

const IMAGE_INLINE = imagePart({ data: PNG, mediaType: "image/png", alt: "chart" });
const IMAGE_URL = imagePart({ url: "https://example.com/chart.png" });
const PDF_INLINE = filePart({ data: PDF, mediaType: "application/pdf", filename: "report.pdf" });
const PDF_URL = filePart({ url: "https://example.com/report.pdf", mediaType: "application/pdf" });

function userWith(...parts: ContentPart[]): Message {
  return { role: "user", content: parts };
}

const ANTHROPIC_OK = {
  content: [{ type: "text", text: "ok" }],
  stop_reason: "end_turn",
  usage: { input_tokens: 1, output_tokens: 1 },
};

const OPENAI_OK = {
  choices: [{ message: { content: "ok" }, finish_reason: "stop" }],
  usage: { prompt_tokens: 1, completion_tokens: 1 },
};

const OLLAMA_OK = { message: { role: "assistant", content: "ok" }, done: true };

/** Run `chat` and expect an `UnsupportedContentError` with no request sent. */
async function expectRefused(params: {
  llm: LLMProvider;
  requests: ReadonlyArray<unknown>;
  message: Message;
  partType: "image" | "file";
}): Promise<UnsupportedContentError> {
  const err = await params.llm.chat({ messages: [params.message] }).then(
    () => undefined,
    (e: unknown) => e,
  );
  expect(err).toBeInstanceOf(UnsupportedContentError);
  const refused = err as UnsupportedContentError;
  expect(refused.partType).toBe(params.partType);
  expect(classifyLLMError(refused)).toBe("permanent");
  expect(params.requests).toHaveLength(0);
  return refused;
}

describe("anthropic — content parts", () => {
  it("maps text, images and PDFs (inline and URL) to content blocks", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(ANTHROPIC_OK));
    await anthropic("claude", { apiKey: "k", fetch }).chat({
      messages: [
        userWith(textPart("What is in these?"), IMAGE_INLINE, IMAGE_URL, PDF_INLINE, PDF_URL),
      ],
    });
    expect(requests[0]!.body.messages).toEqual([
      {
        role: "user",
        content: [
          { type: "text", text: "What is in these?" },
          { type: "image", source: { type: "base64", media_type: "image/png", data: PNG } },
          { type: "image", source: { type: "url", url: "https://example.com/chart.png" } },
          {
            type: "document",
            source: { type: "base64", media_type: "application/pdf", data: PDF },
            title: "report.pdf",
          },
          { type: "document", source: { type: "url", url: "https://example.com/report.pdf" } },
        ],
      },
    ]);
  });

  it("keeps a plain-string user message a string", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(ANTHROPIC_OK));
    await anthropic("claude", { apiKey: "k", fetch }).chat({
      messages: [{ role: "user", content: "hi" }],
    });
    expect(requests[0]!.body.messages).toEqual([{ role: "user", content: "hi" }]);
  });

  it("never folds a tool result into a user message that has its own parts", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(ANTHROPIC_OK));
    await anthropic("claude", { apiKey: "k", fetch }).chat({
      messages: [
        { role: "user", content: "look" },
        { role: "assistant", content: null, toolCalls: [{ id: "c1", name: "t", input: {} }] },
        { role: "tool", toolCallId: "c1", content: "done" },
        { role: "tool", toolCallId: "c2", content: "also" },
        userWith(IMAGE_INLINE),
      ],
    });
    const messages = requests[0]!.body.messages as Array<{ role: string; content: unknown }>;
    expect(messages).toHaveLength(4);
    expect(messages[2]!.content).toEqual([
      { type: "tool_result", tool_use_id: "c1", content: "done" },
      { type: "tool_result", tool_use_id: "c2", content: "also" },
    ]);
    expect((messages[3]!.content as Array<{ type: string }>)[0]!.type).toBe("image");
  });

  it("refuses a non-PDF file before the request", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(ANTHROPIC_OK));
    const err = await expectRefused({
      llm: anthropic("claude", { apiKey: "k", fetch }),
      requests,
      message: userWith(filePart({ data: PDF, mediaType: "text/csv", filename: "a.csv" })),
      partType: "file",
    });
    expect(err.mediaType).toBe("text/csv");
    expect(err.message).toContain("text/csv");
  });

  it("refuses from the stream too", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(ANTHROPIC_OK));
    const llm = anthropic("claude", { apiKey: "k", fetch });
    const err = await collect(
      llm.chatStream!({ messages: [userWith(imagePart({ data: PNG, mediaType: "image/tiff" }))] }),
    ).then(
      () => undefined,
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(UnsupportedContentError);
    expect(requests).toHaveLength(0);
  });
});

describe("openai — content parts", () => {
  it("maps images to image_url (data URL or URL) and PDFs to file parts", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OPENAI_OK));
    await openai("gpt", { apiKey: "k", fetch }).chat({
      messages: [userWith(textPart("Summarize"), IMAGE_INLINE, IMAGE_URL, PDF_INLINE)],
    });
    expect(requests[0]!.body.messages).toEqual([
      {
        role: "user",
        content: [
          { type: "text", text: "Summarize" },
          { type: "image_url", image_url: { url: `data:image/png;base64,${PNG}` } },
          { type: "image_url", image_url: { url: "https://example.com/chart.png" } },
          {
            type: "file",
            file: { filename: "report.pdf", file_data: `data:application/pdf;base64,${PDF}` },
          },
        ],
      },
    ]);
  });

  it("refuses a file URL (Chat Completions has no file-URL part)", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OPENAI_OK));
    const err = await expectRefused({
      llm: openai("gpt", { apiKey: "k", fetch }),
      requests,
      message: userWith(PDF_URL),
      partType: "file",
    });
    expect(err.sourceType).toBe("url");
    expect(err.provider).toBe("openai");
  });

  it("honours a compatible server's contentSupport", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OPENAI_OK));
    await expectRefused({
      llm: openai("local", { apiKey: "k", fetch, contentSupport: {}, providerName: "vllm" }),
      requests,
      message: userWith(textPart("hi"), IMAGE_URL),
      partType: "image",
    });
  });
});

describe("gemini — content parts", () => {
  it("sends inline images as data URLs", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OPENAI_OK));
    await gemini("gemini-2.5-flash", { apiKey: "k", fetch }).chat({
      messages: [userWith(textPart("Describe"), IMAGE_INLINE)],
    });
    expect(requests[0]!.body.messages).toEqual([
      {
        role: "user",
        content: [
          { type: "text", text: "Describe" },
          { type: "image_url", image_url: { url: `data:image/png;base64,${PNG}` } },
        ],
      },
    ]);
  });

  it("refuses image URLs and files", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OPENAI_OK));
    const llm = gemini("gemini-2.5-flash", { apiKey: "k", fetch });
    const byUrl = await expectRefused({
      llm,
      requests,
      message: userWith(IMAGE_URL),
      partType: "image",
    });
    expect(byUrl.provider).toBe("gemini");
    await expectRefused({ llm, requests, message: userWith(PDF_INLINE), partType: "file" });
  });
});

describe("llamacpp — content parts", () => {
  it("sends images inline or by URL as image_url parts", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OPENAI_OK));
    await llamacpp({ fetch }).chat({ messages: [userWith(IMAGE_INLINE, IMAGE_URL)] });
    expect(requests[0]!.body.messages).toEqual([
      {
        role: "user",
        content: [
          { type: "image_url", image_url: { url: `data:image/png;base64,${PNG}` } },
          { type: "image_url", image_url: { url: "https://example.com/chart.png" } },
        ],
      },
    ]);
  });

  it("refuses files, and images on a text-only server", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OPENAI_OK));
    const withVision = await expectRefused({
      llm: llamacpp({ fetch }),
      requests,
      message: userWith(PDF_INLINE),
      partType: "file",
    });
    expect(withVision.provider).toBe("llamacpp");
    await expectRefused({
      llm: llamacpp({ fetch, contentSupport: {} }),
      requests,
      message: userWith(IMAGE_INLINE),
      partType: "image",
    });
  });
});

describe("ollama — content parts", () => {
  it("joins the text parts and puts inline images in `images`", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OLLAMA_OK));
    await ollama({ model: "llava", fetch }).chat({
      messages: [userWith(textPart("What is this?"), IMAGE_INLINE, textPart("Be brief."))],
    });
    expect(requests[0]!.body.messages).toEqual([
      { role: "user", content: "What is this?\nBe brief.", images: [PNG] },
    ]);
  });

  it("refuses image URLs and files", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OLLAMA_OK));
    const llm = ollama({ model: "llava", fetch });
    await expectRefused({ llm, requests, message: userWith(IMAGE_URL), partType: "image" });
    await expectRefused({ llm, requests, message: userWith(PDF_INLINE), partType: "file" });
  });
});

describe("combinators", () => {
  it("resilientLLM does not retry or fail over on unsupported content", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(OLLAMA_OK));
    const primary = ollama({ model: "llava", fetch, contentSupport: {} });
    let fallbackCalls = 0;
    const fallback: LLMProvider = {
      chat: async () => {
        fallbackCalls++;
        return { content: "fallback", finishReason: "stop" };
      },
    };
    const llm = resilientLLM(primary, { fallback, backoffMs: () => 0 });
    const err = await llm.chat({ messages: [userWith(IMAGE_INLINE)] }).then(
      () => undefined,
      (e: unknown) => e,
    );
    expect(err).toBeInstanceOf(UnsupportedContentError);
    expect(requests).toHaveLength(0);
    expect(fallbackCalls).toBe(0);
  });
});
