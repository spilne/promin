// ---------------------------------------------------------------------------
// Typed errors of the chat client: every non-2xx answer becomes a
// `ZoryaChatError` carrying the status and the server's stable `error`
// code; the refusals a chat UI reacts to get their own subclasses.
// ---------------------------------------------------------------------------

import type { ChatApproval } from "./chat-types.ts";

/** A Zorya API refusal or failure. */
export class ZoryaChatError extends Error {
  /** HTTP status. */
  readonly status: number;
  /** The server's stable error code (`thread_not_found`, `task_too_large`, …). */
  readonly code: string;
  /** The parsed error body, when it was JSON. */
  readonly body: unknown;
  /** Names the server log line of an unexpected failure (500). */
  readonly requestId?: string;

  constructor(params: {
    readonly status: number;
    readonly code: string;
    readonly message?: string;
    readonly body?: unknown;
    readonly requestId?: string;
  }) {
    super(params.message ?? `${params.code} (HTTP ${params.status})`);
    this.name = "ZoryaChatError";
    this.status = params.status;
    this.code = params.code;
    this.body = params.body;
    if (params.requestId !== undefined) this.requestId = params.requestId;
  }
}

/** 409 `approval_pending`: a turn of the thread waits for these approvals; decide them first. */
export class ZoryaApprovalPendingError extends ZoryaChatError {
  readonly approvals: ReadonlyArray<ChatApproval>;

  constructor(params: {
    readonly message?: string;
    readonly body: unknown;
    readonly approvals: ReadonlyArray<ChatApproval>;
  }) {
    super({ status: 409, code: "approval_pending", message: params.message, body: params.body });
    this.name = "ZoryaApprovalPendingError";
    this.approvals = params.approvals;
  }
}

/** 409 `turn_in_progress`: another turn holds the thread. */
export class ZoryaTurnInProgressError extends ZoryaChatError {
  /** The instance that holds the thread. */
  readonly currentOwner?: string;

  constructor(params: {
    readonly message?: string;
    readonly body: unknown;
    readonly currentOwner?: string;
  }) {
    super({ status: 409, code: "turn_in_progress", message: params.message, body: params.body });
    this.name = "ZoryaTurnInProgressError";
    if (params.currentOwner !== undefined) this.currentOwner = params.currentOwner;
  }
}

/** 429 `budget_exceeded`: the thread's or namespace's budget is used up. */
export class ZoryaBudgetExceededError extends ZoryaChatError {
  readonly scope?: "thread" | "namespace";
  /** The limit that was hit, e.g. `maxTotalTokens` or `maxCostUsd`. */
  readonly dimension?: string;
  readonly limit?: number;
  readonly used?: number;

  constructor(params: {
    readonly message?: string;
    readonly body: unknown;
    readonly scope?: "thread" | "namespace";
    readonly dimension?: string;
    readonly limit?: number;
    readonly used?: number;
  }) {
    super({ status: 429, code: "budget_exceeded", message: params.message, body: params.body });
    this.name = "ZoryaBudgetExceededError";
    if (params.scope !== undefined) this.scope = params.scope;
    if (params.dimension !== undefined) this.dimension = params.dimension;
    if (params.limit !== undefined) this.limit = params.limit;
    if (params.used !== undefined) this.used = params.used;
  }
}

function field(body: Record<string, unknown>, key: string): string | undefined {
  const value = body[key];
  return typeof value === "string" ? value : undefined;
}

function count(body: Record<string, unknown>, key: string): number | undefined {
  const value = body[key];
  return typeof value === "number" ? value : undefined;
}

/** The typed error of a non-2xx response. */
export async function chatErrorFromResponse(res: Response): Promise<ZoryaChatError> {
  const text = await res.text().catch(() => "");
  let parsed: unknown;
  try {
    parsed = text === "" ? undefined : (JSON.parse(text) as unknown);
  } catch {
    parsed = undefined;
  }
  const body =
    parsed !== null && typeof parsed === "object" && !Array.isArray(parsed)
      ? (parsed as Record<string, unknown>)
      : {};
  const code = field(body, "error") ?? `http_${res.status}`;
  const message = field(body, "message");
  if (res.status === 409 && code === "approval_pending") {
    const approvals = Array.isArray(body.approvals) ? (body.approvals as ChatApproval[]) : [];
    return new ZoryaApprovalPendingError({ message, body: parsed, approvals });
  }
  if (res.status === 409 && code === "turn_in_progress") {
    const currentOwner = field(body, "currentOwner");
    return new ZoryaTurnInProgressError({
      message,
      body: parsed,
      ...(currentOwner !== undefined && { currentOwner }),
    });
  }
  if (res.status === 429 && code === "budget_exceeded") {
    const scope = body.scope === "thread" || body.scope === "namespace" ? body.scope : undefined;
    const dimension = field(body, "dimension");
    const limit = count(body, "limit");
    const used = count(body, "used");
    return new ZoryaBudgetExceededError({
      message,
      body: parsed,
      ...(scope !== undefined && { scope }),
      ...(dimension !== undefined && { dimension }),
      ...(limit !== undefined && { limit }),
      ...(used !== undefined && { used }),
    });
  }
  const requestId = field(body, "requestId");
  return new ZoryaChatError({
    status: res.status,
    code,
    ...(message !== undefined && { message }),
    body: parsed ?? (text === "" ? undefined : text),
    ...(requestId !== undefined && { requestId }),
  });
}
