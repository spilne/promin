// ---------------------------------------------------------------------------
// Threads: create, and the reads and housekeeping — list, get, messages,
// trace, rename, distill, compact and archive. Reads and housekeeping are
// allowed on a disabled agent, so operators can inspect a kill-switched one.
// ---------------------------------------------------------------------------

import {
  buildAgentTrace,
  ConsolidatorRateLimitError,
  DEFAULT_THREAD_PAGE_SIZE,
  nextThreadCursor,
  NothingToConsolidateError,
  THREAD_AGENT_METADATA_KEY,
  type AgentThread,
} from "@promin/agent";
import { SystemWallClock } from "@promin/workflow";
import { z } from "zod";
import { json, jsonError, parseIntParam, readJson } from "../../router.ts";
import { requestPrincipal, requestSecurityContext } from "../../security/index.ts";
import { internalError } from "../agent-gateway-kit.ts";
import type {
  AgentGatewayDeps,
  AgentThreadResponse,
  AgentThreadsResponse,
  CreateThreadResponse,
  RenameThreadResponse,
  ThreadMessagesResponse,
} from "./agent-gateway-deps.ts";
import {
  deriveScope,
  loadScopedAgent,
  openOwnedThread,
  openThreadFromBody,
  openThreadFromQuery,
  parseLimitParam,
  refusalResponse,
  scopeFromQuery,
} from "./agent-scope.ts";
import { toPendingApprovalDto } from "./agent-turns.ts";

export function listAgentThreads(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const id = params.id;
    if (!id) return jsonError(400, "missing_id");
    const url = new URL(req.url);
    const scope = scopeFromQuery({ req, url });
    if ("error" in scope) return refusalResponse(scope);
    const scoped = await loadScopedAgent({ deps, req, id, scope, invoking: false });
    if (scoped instanceof Response) return scoped;

    const order = ThreadOrderSchema.safeParse(url.searchParams.get("order") ?? undefined);
    if (!order.success) return jsonError(400, "invalid_order");
    const metadata = parseMetadataFilter(url.searchParams.get("metadata"));
    if (metadata === null) return jsonError(400, "invalid_metadata");
    const limit = parseLimitParam(url.searchParams.get("limit")) ?? DEFAULT_THREAD_PAGE_SIZE;
    const threads = await scoped.agent.listThreads({
      resourceId: scoped.resourceId,
      // The caller's filter, never widening the gateway's own agent stamp.
      metadataFilter: {
        ...metadata,
        ...(scoped.recipe.backend.type === "local" && { [THREAD_AGENT_METADATA_KEY]: id }),
      },
      limit,
      cursor: url.searchParams.get("cursor") ?? undefined,
      q: url.searchParams.get("q") ?? undefined,
      ...(order.data !== undefined && { order: order.data }),
      // Active threads unless `archived=true` (only archived) or `archived=all`.
      ...archivedFilter(url.searchParams.get("archived")),
    });
    const last = threads.at(-1);
    const nextCursor =
      last && threads.length === limit
        ? nextThreadCursor({
            thread: {
              threadId: last.id,
              lastActiveAt: last.lastActiveAt,
              createdAt: last.createdAt,
            },
            ...(order.data !== undefined && { order: order.data }),
          })
        : undefined;
    return json(200, {
      threads,
      ...(nextCursor !== undefined && { nextCursor }),
    } satisfies AgentThreadsResponse);
  };
}

const ThreadOrderSchema = z.enum(["lastActiveDesc", "createdAsc", "createdDesc"]).optional();

function archivedFilter(raw: string | null): { archived?: boolean } {
  if (raw === "all") return {};
  return { archived: raw === "true" };
}

/** `?metadata=` as a JSON object (`{}` when absent); `null` when it is not one. */
function parseMetadataFilter(raw: string | null): Record<string, unknown> | null {
  if (raw === null) return {};
  try {
    const value: unknown = JSON.parse(raw);
    return value !== null && typeof value === "object" && !Array.isArray(value)
      ? (value as Record<string, unknown>)
      : null;
  } catch {
    return null;
  }
}

interface CreateThreadRequest {
  readonly namespaceId?: unknown;
  readonly resourceId?: unknown;
  readonly ownerId?: unknown;
  readonly threadId?: unknown;
  readonly title?: unknown;
}

/** Longest accepted client-chosen thread id. */
export const MAX_THREAD_ID_CHARS = 200;

/**
 * `POST /api/agents/:id/threads` — create a thread before its first message
 * (body scope; optional `threadId`, default a generated one, and `title`).
 * 201 when created; 200 when the caller already owns a thread of that id;
 * 404 when someone else does.
 */
export function createAgentThread(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const id = params.id;
    if (!id) return jsonError(400, "missing_id");
    const body = await readJson<CreateThreadRequest>(req);
    if (!body) return jsonError(400, "missing_body");
    if (
      body.threadId !== undefined &&
      (typeof body.threadId !== "string" ||
        body.threadId.length === 0 ||
        body.threadId.length > MAX_THREAD_ID_CHARS)
    ) {
      return jsonError(400, "invalid_threadId");
    }
    const parsedTitle = ThreadTitleSchema.safeParse(body.title);
    if (!parsedTitle.success) {
      return typeof body.title === "string"
        ? jsonError(400, "title_too_long", `title exceeds ${MAX_THREAD_TITLE_CHARS} characters.`)
        : jsonError(400, "invalid_title");
    }
    const scope = deriveScope({ principal: requestPrincipal(req), requested: body });
    if ("error" in scope) return refusalResponse(scope);
    const scoped = await loadScopedAgent({ deps, req, id, scope, invoking: true });
    if (scoped instanceof Response) return scoped;
    const thread = await openOwnedThread({
      scoped,
      threadId: typeof body.threadId === "string" ? body.threadId : crypto.randomUUID(),
      create: true,
      ...(requestSecurityContext(req) !== undefined && {
        securityContext: requestSecurityContext(req),
      }),
    });
    if (thread instanceof Response) return thread;
    if (parsedTitle.data) await thread.setTitle(parsedTitle.data);
    const response: CreateThreadResponse = {
      ...(await threadResponse(thread)),
      isNew: thread.isNew,
      ...(scoped.instanceId !== undefined && { instanceId: scoped.instanceId }),
    };
    return json(thread.isNew ? 201 : 200, response);
  };
}

/** `GET /api/agents/:id/threads/:threadId` — one of the caller's threads (query scope). */
export function getAgentThread(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const opened = await openThreadFromQuery({ deps, req, params });
    if (opened instanceof Response) return opened;
    return json(200, await threadResponse(opened.thread));
  };
}

async function threadResponse(thread: AgentThread): Promise<AgentThreadResponse> {
  const [title, metadata, pending] = await Promise.all([
    thread.title(),
    thread.metadata(),
    thread.pendingApprovals?.() ?? Promise.resolve([]),
  ]);
  return {
    threadId: thread.id,
    resourceId: thread.resourceId,
    title,
    metadata: { ...metadata },
    approvals: pending.map(toPendingApprovalDto),
  };
}

export function getThreadTrace(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const opened = await openThreadFromQuery({ deps, req, params });
    if (opened instanceof Response) return opened;
    const messages = await opened.thread.messages({ limit: TRACE_MESSAGE_LIMIT, order: "desc" });
    const trace = buildAgentTrace([...messages].reverse());
    const metadata = await opened.thread.metadata();
    return json(200, {
      threadId: opened.thread.id,
      trace,
      lineage: {
        parentThreadId: metadata.branchParentThreadId ?? null,
        branchAtSeq: metadata.branchAtSeq ?? null,
        branchDepth: metadata.branchDepth ?? 0,
      },
    });
  };
}

/** Newest messages a trace is built from. */
const TRACE_MESSAGE_LIMIT = 1_000;

export function listThreadMessages(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const opened = await openThreadFromQuery({ deps, req, params });
    if (opened instanceof Response) return opened;
    const { thread, url } = opened;
    const limit = parseLimitParam(url.searchParams.get("limit")) ?? DEFAULT_MESSAGE_PAGE;
    const fromSeq = parseIntParam({
      raw: url.searchParams.get("fromSeq"),
      min: 0,
      max: Number.MAX_SAFE_INTEGER,
    });
    const toSeq = parseIntParam({
      raw: url.searchParams.get("toSeq"),
      min: 0,
      max: Number.MAX_SAFE_INTEGER,
    });
    // From `fromSeq` forward when given; otherwise the newest `limit`
    // messages (up to `toSeq`). Either way oldest-first.
    const messages =
      fromSeq !== undefined
        ? await thread.messages({ limit, fromSeq, toSeq })
        : (await thread.messages({ limit, toSeq, order: "desc" })).reverse();
    return json(200, { threadId: thread.id, messages } satisfies ThreadMessagesResponse);
  };
}

/** Messages a thread-messages request returns without a `limit`. */
const DEFAULT_MESSAGE_PAGE = 500;

// ---------------------------------------------------------------------------
// Rename thread — sets the thread's first-class display title. The
// response carries the thread's metadata bag, which the title doesn't touch.
// ---------------------------------------------------------------------------

interface RenameThreadRequest {
  readonly namespaceId?: unknown;
  readonly resourceId?: unknown;
  readonly ownerId?: unknown;
  readonly title?: unknown;
}

/** Longest accepted thread title, in characters (after trimming). */
export const MAX_THREAD_TITLE_CHARS = 200;

/** A thread title: trimmed, at most `MAX_THREAD_TITLE_CHARS`; empty or null clears it. */
export const ThreadTitleSchema = z
  .string()
  .transform((t) => t.trim())
  .pipe(z.string().max(MAX_THREAD_TITLE_CHARS))
  .nullish();

export function renameAgentThread(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const body = await readJson<RenameThreadRequest>(req);
    if (!body) return jsonError(400, "missing_body");
    const parsedTitle = ThreadTitleSchema.safeParse(body.title);
    if (!parsedTitle.success) {
      return typeof body.title === "string"
        ? jsonError(400, "title_too_long", `title exceeds ${MAX_THREAD_TITLE_CHARS} characters.`)
        : jsonError(400, "invalid_title");
    }
    // Empty / null title clears the rename — back to the threadId default.
    const title = parsedTitle.data ? parsedTitle.data : null;
    const opened = await openThreadFromBody({ deps, req, params, body });
    if (opened instanceof Response) return opened;
    await opened.thread.setTitle(title);
    const metadata = { ...(await opened.thread.metadata()) };
    return json(200, {
      threadId: opened.thread.id,
      title,
      metadata,
    } satisfies RenameThreadResponse);
  };
}

// ---------------------------------------------------------------------------
// Memory consolidation — delegates to the agent's Consolidator.
// ---------------------------------------------------------------------------

interface ConsolidateRequest {
  readonly namespaceId?: unknown;
  readonly resourceId?: unknown;
  readonly ownerId?: unknown;
  readonly force?: unknown;
  readonly keepRecent?: unknown;
}

function nothingToConsolidate409(err: unknown): Response | null {
  if (err instanceof NothingToConsolidateError) {
    return json(409, {
      error: err.operation === "compact" ? "nothing_to_compact" : "nothing_to_distill",
      messageCount: err.messageCount,
    });
  }
  return null;
}

export function distillThread(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const body = (await readJson<ConsolidateRequest>(req)) ?? {};
    const opened = await openThreadFromBody({ deps, req, params, body });
    if (opened instanceof Response) return opened;

    try {
      const episode = await opened.scoped.agent.distillThread(opened.thread.id, {
        force: body.force === true,
      });
      return json(200, { episode });
    } catch (err) {
      if (err instanceof ConsolidatorRateLimitError) {
        const retryAfter = err.retryAfterSeconds();
        return new Response(
          JSON.stringify({
            error: "distill_rate_limited",
            message: err.message,
            scope: err.scope,
            windowMs: err.windowMs,
            max: err.max,
            seen: err.seen,
            retryAfterSeconds: retryAfter,
          }),
          {
            status: 429,
            headers: {
              "content-type": "application/json",
              "retry-after": String(retryAfter),
            },
          },
        );
      }
      const nothing = nothingToConsolidate409(err);
      if (nothing) return nothing;
      return internalError({ code: "distill_failed", err });
    }
  };
}

export function compactThread(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const body = (await readJson<ConsolidateRequest>(req)) ?? {};
    let keepRecent: number | undefined;
    if (body.keepRecent !== undefined) {
      if (
        typeof body.keepRecent !== "number" ||
        !Number.isInteger(body.keepRecent) ||
        body.keepRecent < 0
      ) {
        return jsonError(400, "invalid_keepRecent", "keepRecent must be a non-negative integer.");
      }
      keepRecent = body.keepRecent;
    }
    const opened = await openThreadFromBody({ deps, req, params, body });
    if (opened instanceof Response) return opened;

    try {
      const episode = await opened.scoped.agent.compactThread(opened.thread.id, { keepRecent });
      return json(200, { episode });
    } catch (err) {
      const nothing = nothingToConsolidate409(err);
      if (nothing) return nothing;
      return internalError({ code: "compact_failed", err });
    }
  };
}

// ---------------------------------------------------------------------------
// Archive / unarchive a thread — sets archivedAt on the thread row so
// the sidebar hides it from the default view without deleting it.
// ---------------------------------------------------------------------------

interface ArchiveThreadRequest {
  readonly namespaceId?: unknown;
  readonly resourceId?: unknown;
  readonly ownerId?: unknown;
  /** Unix ms timestamp to archive at, or null to restore. Defaults to the gateway clock's now when omitted. */
  readonly archivedAt?: unknown;
}

export function archiveAgentThread(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const body = (await readJson<ArchiveThreadRequest>(req)) ?? {};
    let archivedAt: number | null;
    if (body.archivedAt === null) {
      archivedAt = null;
    } else if (body.archivedAt === undefined) {
      archivedAt = (deps.clock ?? SystemWallClock).currentTimeMs();
    } else if (
      typeof body.archivedAt === "number" &&
      Number.isSafeInteger(body.archivedAt) &&
      body.archivedAt >= 0
    ) {
      archivedAt = body.archivedAt;
    } else {
      return jsonError(
        400,
        "invalid_archivedAt",
        "archivedAt must be a unix-ms timestamp, null, or omitted.",
      );
    }
    const opened = await openThreadFromBody({ deps, req, params, body });
    if (opened instanceof Response) return opened;
    await opened.thread.setArchived(archivedAt);
    return json(200, { threadId: opened.thread.id, archivedAt });
  };
}
