// ---------------------------------------------------------------------------
// aiSdkEmbedding against the AI SDK's MockEmbeddingModelV4 — no network.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { APICallError } from "@ai-sdk/provider";
import { MockEmbeddingModelV4 } from "ai/test";
import { classifyLLMError, LLMHttpError } from "@promin/agent";
import { aiSdkEmbedding } from "../ai-sdk-embedding.ts";

describe("aiSdkEmbedding", () => {
  it("embeds one text and passes dimensions and provider options", async () => {
    const model = new MockEmbeddingModelV4({
      doEmbed: { embeddings: [[0.1, 0.2, 0.3]], warnings: [] },
    });
    const embedder = aiSdkEmbedding(model, {
      dimensions: 3,
      providerOptions: { openai: { user: "u-1" } },
    });
    expect(await embedder.embed("hello")).toEqual([0.1, 0.2, 0.3]);
    expect(model.doEmbedCalls[0]).toMatchObject({
      values: ["hello"],
      dimensions: 3,
      providerOptions: { openai: { user: "u-1" } },
    });
  });

  it("maps provider errors like the language model bridge", async () => {
    const model = new MockEmbeddingModelV4({
      doEmbed: async () => {
        throw new APICallError({
          message: "rate limited",
          url: "https://api.example.com/v1/embeddings",
          requestBodyValues: {},
          statusCode: 429,
        });
      },
    });
    const err = await aiSdkEmbedding(model)
      .embed("hello")
      .catch((e: unknown) => e);
    expect(err).toBeInstanceOf(LLMHttpError);
    expect(classifyLLMError(err)).toBe("rate_limit");
  });
});
