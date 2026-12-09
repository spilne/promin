// ---------------------------------------------------------------------------
// aiSdkEmbedding — a promin `EmbeddingProvider` over any AI SDK embedding
// model (the `@ai-sdk/provider` EmbeddingModelV4 specification).
// ---------------------------------------------------------------------------

import type { EmbeddingModelV4, SharedV4ProviderOptions } from "@ai-sdk/provider";
import type { EmbeddingProvider } from "@promin/agent";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import { mapAiSdkError } from "./ai-sdk-errors.ts";

export interface AiSdkEmbeddingOptions {
  /** Output dimensions, for models that can shorten their vectors. */
  dimensions?: number;
  /** Provider-specific options sent on every call. */
  providerOptions?: SharedV4ProviderOptions;
  /** Extra HTTP headers sent on every call. */
  headers?: Record<string, string>;
  /** Name on errors. Default: the model's `provider`. */
  providerName?: string;
  /** Time source for Retry-After dates on errors. Default: `SystemWallClock`. */
  clock?: WallClock;
}

/**
 * Wrap an AI SDK embedding model as a promin `EmbeddingProvider` (for
 * retrievers and knowledge bases). Errors map like `aiSdkLLM`'s.
 *
 * @example
 * ```ts
 * import { openai } from "@ai-sdk/openai";
 * import { aiSdkEmbedding } from "@promin/ai-sdk";
 *
 * const embedder = aiSdkEmbedding(openai.embedding("text-embedding-3-small"));
 * ```
 */
export function aiSdkEmbedding(
  model: EmbeddingModelV4,
  options: AiSdkEmbeddingOptions = {},
): EmbeddingProvider {
  const provider = options.providerName ?? model.provider;
  const clock = options.clock ?? SystemWallClock;
  return {
    async embed(text: string): Promise<number[]> {
      let embeddings: number[][];
      try {
        ({ embeddings } = await model.doEmbed({
          values: [text],
          ...(options.dimensions !== undefined && { dimensions: options.dimensions }),
          ...(options.providerOptions && { providerOptions: options.providerOptions }),
          ...(options.headers && { headers: options.headers }),
        }));
      } catch (error) {
        throw mapAiSdkError({ error, provider, nowMs: clock.currentTimeMs() });
      }
      const [vector] = embeddings;
      if (!vector) throw new Error(`${provider} returned no embedding`);
      return vector;
    },
  };
}
