// ---------------------------------------------------------------------------
// AI SDK provider errors → promin's typed LLM errors, so `classifyLLMError`
// (and through it `resilientLLM`, `routerLLM`, `rotatingLLM`) treats a
// bridged provider exactly like a native adapter:
//
//   APICallError with a status  → LLMHttpError (status, body, Retry-After)
//   APICallError without status → LLMConnectionError when retryable (the
//                                 request never got an answer), else as is
//   streamed error payloads     → LLMHttpError with the status the error
//                                 type stands for (rate limit 429,
//                                 overloaded 529, server errors 500)
//
// Everything else (aborts, unsupported functionality, missing API keys)
// passes through unchanged: the classifier reports it as permanent.
// ---------------------------------------------------------------------------

import { APICallError } from "@ai-sdk/provider";
import { LLMConnectionError, LLMHttpError, parseRetryAfterMs } from "@promin/agent";

/**
 * Map an error thrown by (or streamed from) an AI SDK model into the
 * error a native promin adapter would throw for the same failure.
 * `nowMs` anchors a Retry-After given as an HTTP date.
 */
export function mapAiSdkError(params: {
  error: unknown;
  provider: string;
  nowMs: number;
}): unknown {
  const { error, provider } = params;
  if (APICallError.isInstance(error)) {
    if (error.statusCode !== undefined) {
      const retryAfterMs = error.responseHeaders
        ? parseRetryAfterMs({ headers: new Headers(error.responseHeaders), nowMs: params.nowMs })
        : undefined;
      return new LLMHttpError({
        status: error.statusCode,
        provider,
        body: error.responseBody ?? error.message,
        ...(retryAfterMs !== undefined && { retryAfterMs }),
      });
    }
    if (error.isRetryable) {
      return new LLMConnectionError({ provider, detail: error.message, cause: error });
    }
    return error;
  }
  if (error instanceof Error) return error;
  // A provider's own error payload, streamed as a `{ type: "error" }` part.
  return new LLMHttpError({ status: streamedErrorStatus(error), provider, body: describe(error) });
}

/** The HTTP status a streamed error payload stands for. */
function streamedErrorStatus(payload: unknown): number {
  const text = describe(payload).toLowerCase();
  if (text.includes("rate_limit") || text.includes("rate limit") || text.includes("quota")) {
    return 429;
  }
  if (text.includes("overloaded")) return 529;
  if (
    text.includes("context_length") ||
    text.includes("invalid_request") ||
    text.includes("authentication") ||
    text.includes("permission")
  ) {
    return 400;
  }
  // An unknown failure after the provider accepted the request.
  return 500;
}

function describe(payload: unknown): string {
  if (typeof payload === "string") return payload;
  try {
    return JSON.stringify(payload) ?? String(payload);
  } catch {
    return String(payload);
  }
}
