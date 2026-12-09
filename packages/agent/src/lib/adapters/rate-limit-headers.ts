// ---------------------------------------------------------------------------
// Rate-limit response headers → `RateLimitHint`, for adapters that see a
// provider's HTTP headers. Understands the two common families:
//
//   x-ratelimit-remaining-tokens / -requests and x-ratelimit-reset-tokens /
//   -requests (OpenAI and many compatible servers; the reset is a duration
//   such as `6m0s`, `1.5s` or `20ms`, or an RFC 3339 timestamp)
//
//   anthropic-ratelimit-tokens-remaining / -requests-remaining and
//   anthropic-ratelimit-tokens-reset / -requests-reset (RFC 3339)
// ---------------------------------------------------------------------------

import type { RateLimitHint } from "../llm-provider.ts";

/** Headers as a `Headers` object or a plain (any-case) name → value record. */
export type HeaderSource = Headers | Readonly<Record<string, string | undefined>>;

/**
 * Read a provider's rate-limit headers into a `RateLimitHint`, or
 * `undefined` when none are present (so callers never act on spurious
 * zero hints). `nowMs` anchors a duration-style reset (`6m0s`) as a
 * unix-ms `resetsAt`.
 */
export function rateLimitHintFromHeaders(params: {
  headers: HeaderSource;
  nowMs: number;
}): RateLimitHint | undefined {
  const get = headerReader(params.headers);
  const remainingTokens = parseCount(
    get("x-ratelimit-remaining-tokens") ?? get("anthropic-ratelimit-tokens-remaining"),
  );
  const remainingRequests = parseCount(
    get("x-ratelimit-remaining-requests") ?? get("anthropic-ratelimit-requests-remaining"),
  );
  const resetsAt = parseReset({
    value:
      get("x-ratelimit-reset-tokens") ??
      get("anthropic-ratelimit-tokens-reset") ??
      get("x-ratelimit-reset-requests") ??
      get("anthropic-ratelimit-requests-reset"),
    nowMs: params.nowMs,
  });
  if (remainingTokens === undefined && remainingRequests === undefined && resetsAt === undefined) {
    return undefined;
  }
  return {
    ...(remainingTokens !== undefined && { remainingTokens }),
    ...(remainingRequests !== undefined && { remainingRequests }),
    ...(resetsAt !== undefined && { resetsAt }),
  };
}

function headerReader(headers: HeaderSource): (name: string) => string | undefined {
  if (headers instanceof Headers) return (name) => headers.get(name) ?? undefined;
  const lower = new Map<string, string>();
  for (const [k, v] of Object.entries(headers)) {
    if (v !== undefined) lower.set(k.toLowerCase(), v);
  }
  return (name) => lower.get(name);
}

function parseCount(value: string | undefined): number | undefined {
  if (value === undefined || value.trim() === "") return undefined;
  const n = Number.parseInt(value, 10);
  return Number.isFinite(n) ? n : undefined;
}

const DURATION_PART = /(\d+(?:\.\d+)?)(ms|h|m|s)/g;
const DURATION = /^(?:\d+(?:\.\d+)?(?:ms|h|m|s))+$/;
const UNIT_MS: Record<string, number> = { h: 3_600_000, m: 60_000, s: 1_000, ms: 1 };

/** A reset given as a duration (`1m30s`, `250ms`, bare seconds) or a date. */
function parseReset(params: { value: string | undefined; nowMs: number }): number | undefined {
  const value = params.value?.trim();
  if (!value) return undefined;
  if (DURATION.test(value)) {
    let ms = 0;
    for (const [, amount, unit] of value.matchAll(DURATION_PART)) {
      ms += Number(amount) * UNIT_MS[unit!]!;
    }
    return params.nowMs + Math.ceil(ms);
  }
  if (/^\d+(?:\.\d+)?$/.test(value)) return params.nowMs + Math.ceil(Number(value) * 1_000);
  const at = Date.parse(value);
  return Number.isFinite(at) ? at : undefined;
}
