import { retryAsync, type WallClock } from "@promin/workflow";

import { classifyLLMError } from "../adapters/llm-error-classification.ts";
import { LLMHttpError } from "../adapters/llm-http.ts";
import {
  DecisionAnswerError,
  type DecisionProvider,
  type DecisionRequest,
  type DecisionResult,
  type DecisionUsage,
} from "./types.ts";

/** What every call of one decision spent together. */
export interface DecisionCalls {
  /** Provider calls made, retries included. */
  readonly calls: number;
  /** Tokens the calls reported, summed. Unset when none reported any. */
  readonly usage?: DecisionUsage;
}

/** A decision that failed after `calls` provider calls; `cause` is the last call's error. */
export class DecisionFailedError extends Error implements DecisionCalls {
  readonly _tag = "DecisionFailedError";
  readonly calls: number;
  readonly usage?: DecisionUsage;

  constructor(params: { readonly cause: unknown } & DecisionCalls) {
    super(params.cause instanceof Error ? params.cause.message : String(params.cause), {
      cause: params.cause,
    });
    this.name = "DecisionFailedError";
    this.calls = params.calls;
    if (params.usage !== undefined) this.usage = params.usage;
  }
}

function addUsage(total: DecisionUsage | undefined, usage: DecisionUsage | undefined) {
  if (usage === undefined) return total;
  if (total === undefined) return usage;
  return {
    inputTokens: total.inputTokens + usage.inputTokens,
    outputTokens: (total.outputTokens ?? 0) + (usage.outputTokens ?? 0),
  };
}

/** Whether a failed decision call is worth trying again. */
function retryable(error: unknown): boolean {
  // An answer that failed its checks would fail them again.
  if (error instanceof DecisionAnswerError) return false;
  const classification = classifyLLMError(error);
  return classification === "transient" || classification === "rate_limit";
}

/**
 * Call `provider.decide`, trying again on transient and rate-limit errors
 * with exponential backoff from `baseDelayMs` (waiting at least as long as
 * an HTTP `Retry-After` asks). Returns the result with what every call
 * spent; a final failure is a `DecisionFailedError` carrying the same. An
 * aborted request makes no further call and rejects with its reason.
 */
export async function decideWithRetry(params: {
  readonly provider: DecisionProvider;
  readonly request: DecisionRequest;
  readonly clock: WallClock;
  /** Calls at most, the first included. Default 3. */
  readonly attempts?: number;
  readonly baseDelayMs?: number;
}): Promise<DecisionResult & DecisionCalls> {
  const signal = params.request.signal;
  const attempts = Math.max(1, Math.trunc(params.attempts ?? 3));
  if (signal?.aborted) throw signal.reason ?? new Error("aborted");

  let calls = 0;
  let usage: DecisionUsage | undefined;
  try {
    const result = await retryAsync({
      policy: {
        maxRetries: attempts - 1,
        baseDelayMs: params.baseDelayMs ?? 250,
        when: retryable,
      },
      clock: params.clock,
      ...(signal !== undefined && { signal }),
      delayHint: (error) => (error instanceof LLMHttpError ? error.retryAfterMs : undefined),
      run: async () => {
        calls++;
        try {
          return await params.provider.decide(params.request);
        } catch (error) {
          if (error instanceof DecisionAnswerError) usage = addUsage(usage, error.usage);
          throw error;
        }
      },
    });
    usage = addUsage(usage, result.usage);
    return { ...result, calls, ...(usage !== undefined && { usage }) };
  } catch (error) {
    if (signal?.aborted) throw signal.reason ?? error;
    throw new DecisionFailedError({ cause: error, calls, ...(usage !== undefined && { usage }) });
  }
}
