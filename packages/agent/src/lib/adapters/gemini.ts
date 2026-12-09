import { openai } from "./openai.ts";
import type { LLMProvider } from "../llm-provider.ts";
import type { LLMHttpOptions } from "./llm-http.ts";
import type { ContentSupport } from "./content-support.ts";

export interface GeminiOptions extends LLMHttpOptions {
  apiKey?: string;
  /** Default: Google's OpenAI-compatible endpoint, `https://generativelanguage.googleapis.com/v1beta/openai`. */
  baseUrl?: string;
}

/**
 * What Gemini's OpenAI-compatible endpoint is documented to accept: inline
 * images as `data:` URLs. Image URLs and file (PDF) parts are refused with
 * `UnsupportedContentError`.
 */
export const GEMINI_CONTENT_SUPPORT: ContentSupport = {
  image: {
    base64: true,
    url: false,
    mediaTypes: ["image/png", "image/jpeg", "image/webp", "image/heic", "image/heif"],
  },
};

/**
 * Google Gemini adapter via the OpenAI-compatible endpoint
 * (`POST https://generativelanguage.googleapis.com/v1beta/openai/chat/completions`).
 * Supports all models accessible through the Gemini API (e.g. "gemini-2.5-flash").
 * Takes inline image parts ({@link GEMINI_CONTENT_SUPPORT}).
 *
 * Set GEMINI_API_KEY in the environment or pass `apiKey` explicitly.
 */
export function gemini(model: string, options: GeminiOptions = {}): LLMProvider {
  const { apiKey, baseUrl, ...http } = options;
  return openai(model, {
    ...http,
    apiKey: apiKey ?? process.env["GEMINI_API_KEY"],
    baseUrl: baseUrl ?? "https://generativelanguage.googleapis.com/v1beta/openai",
    providerName: "gemini",
    contentSupport: GEMINI_CONTENT_SUPPORT,
  });
}
