import type { WallClock } from "@promin/workflow";
import {
  isRetrySafeStorageCall,
  isRetrySafeWorkerCall,
  type FetchLike,
} from "@promin/workflow-remote";

export const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;

export class RequestTimeoutError extends Error {
  readonly code = "ETIMEDOUT";
  constructor(params: { readonly url: string; readonly timeoutMs: number }) {
    super(`request to ${params.url} timed out after ${params.timeoutMs} ms`);
    this.name = "RequestTimeoutError";
  }
}

export function createTransportFetch(params: {
  fetch: FetchLike;
  clock: WallClock;
  timeoutMs: number;
  maxElapsedMs: number;
  initialDelayMs: number;
  maxDelayMs: number;
}): FetchLike {
  const timed = timedFetch({
    fetch: params.fetch,
    clock: params.clock,
    timeoutMs: params.timeoutMs,
  });
  return retryingFetch({
    fetch: timed,
    clock: params.clock,
    maxElapsedMs: params.maxElapsedMs,
    initialDelayMs: params.initialDelayMs,
    maxDelayMs: params.maxDelayMs,
  });
}

/**
 * Wrap `fetch` so a request the server never handled — the connection was
 * refused, the server answered 503 while shutting down, or 429 — is sent
 * again with capped exponential backoff, for at most `maxElapsedMs` in
 * total. A request cut off mid-flight, or answered with a transient 5xx, is
 * resent only when `isRetrySafeRequest` holds for it. A `Retry-After` wait
 * replaces the backoff delay when it is longer.
 */
function retryingFetch(params: {
  fetch: FetchLike;
  clock: WallClock;
  maxElapsedMs: number;
  initialDelayMs: number;
  maxDelayMs: number;
}): FetchLike {
  const { fetch, clock, maxElapsedMs, initialDelayMs, maxDelayMs } = params;
  if (maxElapsedMs <= 0) return fetch;
  return async (req) => {
    const startedAt = clock.currentTimeMs();
    let delayMs = initialDelayMs;
    let safe: boolean | undefined;
    const retrySafe = async (): Promise<boolean> =>
      (safe ??= await isRetrySafeRequest(req.clone() as Request));
    for (;;) {
      const attempt = req.clone() as Request;
      let res: Response | undefined;
      let error: unknown;
      try {
        res = await fetch(attempt);
      } catch (err) {
        if (isConnectRefused(err)) {
          error = err;
        } else if (isDroppedMidFlight(err)) {
          if (!(await retrySafe())) throw err;
          error = err;
        } else {
          throw err;
        }
      }
      if (res && !(await shouldResend({ res, retrySafe }))) return res;
      const waitMs = Math.max(delayMs, res ? retryAfterMs({ res, clock }) : 0);
      const elapsed = clock.currentTimeMs() - startedAt;
      if (elapsed + waitMs > maxElapsedMs) {
        if (res) return res;
        throw error;
      }
      await new Promise<void>((resolve) => clock.setTimeout(resolve, waitMs));
      delayMs = Math.min(delayMs * 2, maxDelayMs);
    }
  };
}

/**
 * Wrap `fetch` so each attempt is aborted after `timeoutMs` (on `clock`),
 * rejecting with `RequestTimeoutError`. `timeoutMs <= 0` leaves it as is.
 */
function timedFetch(params: { fetch: FetchLike; clock: WallClock; timeoutMs: number }): FetchLike {
  const { fetch, clock, timeoutMs } = params;
  if (!(timeoutMs > 0)) return fetch;
  return async (req) => {
    const controller = new AbortController();
    let timedOut = false;
    const timer = clock.setTimeout(() => {
      timedOut = true;
      controller.abort();
    }, timeoutMs);
    const onAbort = () => controller.abort();
    req.signal?.addEventListener("abort", onAbort, { once: true });
    try {
      const attempt = fetch(new Request(req, { signal: controller.signal }));
      const timeout = new Promise<never>((_, reject) => {
        controller.signal.addEventListener(
          "abort",
          () => {
            if (timedOut) reject(new RequestTimeoutError({ url: req.url, timeoutMs }));
          },
          { once: true },
        );
      });
      timeout.catch(() => {});
      return await Promise.race([attempt, timeout]);
    } catch (error) {
      if (timedOut) throw new RequestTimeoutError({ url: req.url, timeoutMs });
      throw error;
    } finally {
      timer.clear();
      req.signal?.removeEventListener("abort", onAbort);
    }
  };
}

/** The connection was refused: the request never reached the server. */
function isConnectRefused(err: unknown): boolean {
  const code = (err as { code?: unknown } | null)?.code;
  if (code === "ConnectionRefused" || code === "ECONNREFUSED") return true;
  const message = (err as { message?: unknown } | null)?.message;
  return typeof message === "string" && /unable to connect|connection refused/i.test(message);
}

/** The connection dropped mid-request: the server may have applied it. */
function isDroppedMidFlight(err: unknown): boolean {
  // A timed-out attempt may or may not have been applied, like a dropped one.
  if (err instanceof RequestTimeoutError) return true;
  const code = (err as { code?: unknown } | null)?.code;
  if (code === "ECONNRESET" || code === "ConnectionClosed") return true;
  const message = (err as { message?: unknown } | null)?.message;
  return (
    typeof message === "string" && /socket connection was closed|connection reset/i.test(message)
  );
}

/** Paths of the start-queue protocol: every call is idempotent (see the route). */
const START_PROTOCOL_PATH =
  /\/api\/worker-protocol\/(heartbeat-start|complete-start|release-start|presence)\//;

/**
 * True when resending `req` after it may already have been applied is
 * harmless (see the header).
 */
async function isRetrySafeRequest(req: Request): Promise<boolean> {
  const path = new URL(req.url).pathname;
  let body: Record<string, unknown> = {};
  try {
    const text = await req.text();
    body = text ? (JSON.parse(text) as Record<string, unknown>) : {};
  } catch {
    return false;
  }
  if (path.endsWith("/rpc/storage")) {
    return isRetrySafeStorageCall({ method: String(body.method), params: body.params });
  }
  if (path.endsWith("/rpc/worker")) return isRetrySafeWorkerCall({ method: String(body.method) });
  if (path.endsWith("/api/worker-protocol/claim-starts")) return typeof body.claimId === "string";
  if (path.endsWith("/api/worker-protocol/start-run")) return true;
  if (path.endsWith("/api/worker-protocol/start-local-run")) return true;
  if (START_PROTOCOL_PATH.test(path)) return true;
  if (path.endsWith("/api/advertisements") || path.includes("/api/advertisements/")) return true;
  if (/\/api\/workflows\/[^/]+\/runs$/.test(path)) return typeof body.workflowId === "string";
  return false;
}

/** Transient server answers: the request may have been applied, so resend only a retry-safe one. */
const TRANSIENT_STATUSES: ReadonlySet<number> = new Set([500, 502, 503, 504]);

/** Whether an answered request should be sent again (see `retryingFetch`). */
async function shouldResend(params: {
  res: Response;
  retrySafe: () => Promise<boolean>;
}): Promise<boolean> {
  const { status } = params.res;
  if (status === 429) return true;
  if (status === 503 && (await isShuttingDown(params.res))) return true;
  if (TRANSIENT_STATUSES.has(status)) return params.retrySafe();
  return false;
}

/** The server's `Retry-After` (seconds or an HTTP date) as a wait in ms; 0 without one. */
function retryAfterMs(params: { res: Response; clock: WallClock }): number {
  const raw = params.res.headers.get("retry-after");
  if (raw === null) return 0;
  const seconds = Number(raw);
  if (Number.isFinite(seconds)) return Math.max(0, seconds * 1_000);
  const at = Date.parse(raw);
  return Number.isNaN(at) ? 0 : Math.max(0, at - params.clock.currentTimeMs());
}

/** True for Zorya's own 503 while it stops (no route ran). */
async function isShuttingDown(res: Response): Promise<boolean> {
  try {
    const body = (await res.clone().json()) as { error?: unknown };
    return body.error === "shutting_down";
  } catch {
    return false;
  }
}
