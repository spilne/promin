// ---------------------------------------------------------------------------
// Request scoping shared by every agent route: the `(namespaceId,
// resourceId | ownerId)` parser, the one place a request becomes a scoped
// Agent, thread ownership checks, turn leases and the common error answers.
// ---------------------------------------------------------------------------

import {
  ContentPartSchema,
  contentText,
  hasMediaParts,
  inlineMediaBytes,
  type Agent,
  type AgentThread,
  type MessageContent,
  type RegisteredAgent,
  type TurnFence,
} from "@promin/agent";
import {
  composeAgentInstanceId,
  THREAD_AGENT_METADATA_KEY,
  ThreadNotFoundError,
  TurnInProgressError,
} from "@promin/agent";
import type { RunSecurityContext } from "@promin/workflow";
import { z } from "zod";
import { json, jsonError, parseIntParam } from "../../router.ts";
import { requireActiveNamespace } from "../../namespace-guard.ts";
import { internalError } from "../agent-gateway-kit.ts";
import {
  requestPrincipal,
  requestSecurityContext,
  setRequestSecurityContext,
  type Principal,
  type SecurityContext,
} from "../../security/index.ts";
import type { AgentGatewayDeps } from "./agent-gateway-deps.ts";

/**
 * Reject invocations on disabled recipes with 410 Gone. Read and
 * housekeeping routes (list threads, messages, trace, rename, archive,
 * metadata edits, versions, clone) still work on disabled agents —
 * operators inspect and re-enable a kill-switched agent.
 */
export function disabled410(recipe: RegisteredAgent): Response | null {
  if (!recipe.enabled) {
    return jsonError(
      410,
      "agent_disabled",
      `Agent "${recipe.id}" is disabled. Re-enable it before invoking.`,
    );
  }
  return null;
}

export function agentNotFound(id: string): Response {
  return jsonError(404, "agent_not_found", `Agent "${id}" is not registered.`);
}

export function threadNotFound(): Response {
  return jsonError(404, "thread_not_found");
}

/**
 * Translate a TurnInProgressError into a 409 response with structured
 * body. Returns null when the error is something else.
 */
function turnInProgress409(err: unknown): Response | null {
  if (err instanceof TurnInProgressError) {
    return json(409, {
      error: "turn_in_progress",
      message: err.message,
      currentOwner: err.currentLease.ownerId,
      expiresAt: err.currentLease.expiresAt,
    });
  }
  return null;
}

/** Body shape for invoke / stream / thread send. */
export interface InvokeRequest {
  readonly task?: unknown;
  /** Thread sends only: idempotency key of the turn (see `parseTurnKey`). */
  readonly turnKey?: unknown;
  /** What the caller's UI shows: any JSON value (see `MAX_CLIENT_CONTEXT_CHARS`). */
  readonly clientContext?: unknown;
  readonly namespaceId?: unknown;
  readonly resourceId?: unknown;
  readonly ownerId?: unknown;
  readonly metadata?: unknown;
}

export interface ParsedInvoke extends ScopeFields {
  readonly task: MessageContent;
  /** The request's `clientContext`, when it sent one. */
  readonly clientContext?: unknown;
}

/** Longest accepted `clientContext`, as JSON text. It names what is on screen; it is not a payload. */
export const MAX_CLIENT_CONTEXT_CHARS = 16_384;

export interface ScopeFields {
  readonly namespaceId: string;
  readonly resourceId?: string;
  readonly ownerId?: string;
}

/**
 * Parse + validate the `(namespaceId, resourceId | ownerId)` scope
 * triple from any agent-invocation body or thread-route query. The parser
 * rejects input that omits the user-scope field, so a caller can never
 * act "as namespace acme" without saying "for which user" — there's no
 * implicit "default user."
 *
 * Errors:
 *   missing_namespaceId        — namespaceId absent or empty.
 *   missing_scope_identity     — neither resourceId nor ownerId set.
 *   conflicting_identity       — both resourceId and ownerId set.
 *
 * @internal — exported for tests; not part of the public route surface.
 */
export function parseScopeFields(body: {
  readonly namespaceId?: unknown;
  readonly resourceId?: unknown;
  readonly ownerId?: unknown;
}): ScopeFields | { error: string } {
  if (typeof body.namespaceId !== "string" || body.namespaceId.length === 0) {
    return { error: "missing_namespaceId" };
  }
  const resourceId =
    typeof body.resourceId === "string" && body.resourceId.length > 0 ? body.resourceId : undefined;
  const ownerId =
    typeof body.ownerId === "string" && body.ownerId.length > 0 ? body.ownerId : undefined;
  if (resourceId === undefined && ownerId === undefined) {
    return { error: "missing_scope_identity" };
  }
  if (resourceId !== undefined && ownerId !== undefined) {
    return { error: "conflicting_identity" };
  }
  return {
    namespaceId: body.namespaceId,
    ...(resourceId !== undefined && { resourceId }),
    ...(ownerId !== undefined && { ownerId }),
  };
}

/** Longest accepted invoke / send `task` text, in characters. */
export const MAX_AGENT_TASK_CHARS = 100_000;

/** Most content parts an invoke / send `task` may have. */
export const MAX_AGENT_TASK_PARTS = 16;

/**
 * Most inline image / file bytes (decoded) one invoke / send `task` may
 * carry: 10 MiB. The request body cap of the turn routes
 * (`ListenOptions.maxAgentTaskBodySize`) leaves room for their base64.
 */
export const MAX_AGENT_TASK_MEDIA_BYTES = 10 * 1_048_576;

const TaskPartsSchema = z
  .array(ContentPartSchema)
  .min(1)
  .max(MAX_AGENT_TASK_PARTS)
  .readonly()
  .refine((parts) => hasMediaParts(parts) || contentText(parts).trim() !== "", {
    message: "task parts carry no text, image or file",
  });

/**
 * An invoke / send `task`: a non-empty string of at most
 * `MAX_AGENT_TASK_CHARS`, or 1–`MAX_AGENT_TASK_PARTS` text / image / file
 * parts (`ContentPartSchema`). Size limits are checked by `parseInvokeBody`.
 */
export const AgentTaskSchema = z.union([
  z.string().min(1).max(MAX_AGENT_TASK_CHARS),
  TaskPartsSchema,
]);

/** Why a valid task is over the size limits, or `undefined` when it is within them. */
function taskSizeExcess(task: MessageContent): string | undefined {
  if (contentText(task).length > MAX_AGENT_TASK_CHARS) {
    return `task text exceeds ${MAX_AGENT_TASK_CHARS} characters.`;
  }
  if (inlineMediaBytes(task) > MAX_AGENT_TASK_MEDIA_BYTES) {
    return `task images and files exceed ${MAX_AGENT_TASK_MEDIA_BYTES} bytes.`;
  }
  return undefined;
}

/** A rejected request: the status and error code to answer with. */
export interface RequestRefusal {
  readonly error: string;
  readonly status: number;
  readonly message?: string;
}

/** Derive the scope a request may act in from its authenticated principal. */
export function deriveScope(params: {
  readonly principal: Principal | undefined;
  readonly requested: {
    readonly namespaceId?: unknown;
    readonly resourceId?: unknown;
    readonly ownerId?: unknown;
  };
}): ScopeFields | RequestRefusal {
  const { principal, requested } = params;
  if (!principal || principal.canActFor) {
    const scope = parseScopeFields(requested);
    return "error" in scope ? { error: scope.error, status: 400 } : scope;
  }
  if (typeof requested.namespaceId !== "string" || requested.namespaceId.length === 0) {
    return { error: "missing_namespaceId", status: 400 };
  }
  const ownerId =
    typeof requested.ownerId === "string" && requested.ownerId.length > 0
      ? requested.ownerId
      : undefined;
  const resourceId =
    typeof requested.resourceId === "string" && requested.resourceId.length > 0
      ? requested.resourceId
      : undefined;
  if (ownerId !== undefined || (resourceId !== undefined && resourceId !== principal.id)) {
    return { error: "identity_forbidden", status: 403 };
  }
  return { namespaceId: requested.namespaceId, resourceId: principal.id };
}

/** The JSON error answer of a refusal. */
export function refusalResponse(refusal: RequestRefusal): Response {
  return jsonError(refusal.status, refusal.error, refusal.message);
}

/**
 * Parse an invoke / send body. A missing or empty task answers 400
 * `missing_task`, malformed parts 400 `invalid_task`, and a task over
 * `MAX_AGENT_TASK_CHARS` of text or `MAX_AGENT_TASK_MEDIA_BYTES` of inline
 * media 413 `task_too_large`.
 */
export function parseInvokeBody(params: {
  readonly req: Request;
  readonly body: InvokeRequest | null;
}): ParsedInvoke | RequestRefusal {
  const { req, body } = params;
  if (!body) return { error: "missing_body", status: 400 };
  if (typeof body.task === "string" && body.task.length > MAX_AGENT_TASK_CHARS) {
    return {
      error: "task_too_large",
      status: 413,
      message: `task exceeds ${MAX_AGENT_TASK_CHARS} characters.`,
    };
  }
  const task = AgentTaskSchema.safeParse(body.task);
  if (!task.success) {
    return Array.isArray(body.task) && body.task.length > 0
      ? { error: "invalid_task", status: 400, message: z.prettifyError(task.error) }
      : { error: "missing_task", status: 400 };
  }
  const excess = taskSizeExcess(task.data);
  if (excess !== undefined) return { error: "task_too_large", status: 413, message: excess };
  const clientContext = body.clientContext ?? undefined;
  if (
    clientContext !== undefined &&
    JSON.stringify(clientContext).length > MAX_CLIENT_CONTEXT_CHARS
  ) {
    return {
      error: "client_context_too_large",
      status: 413,
      message: `clientContext exceeds ${MAX_CLIENT_CONTEXT_CHARS} characters of JSON.`,
    };
  }
  const scope = deriveScope({ principal: requestPrincipal(req), requested: body });
  if ("error" in scope) return scope;
  return { task: task.data, ...(clientContext !== undefined && { clientContext }), ...scope };
}

/** Longest accepted turn key. */
const MAX_TURN_KEY_LENGTH = 200;

/**
 * Idempotency key of a thread turn: the body's `turnKey`, else the
 * `Idempotency-Key` header. A send retried with the same key on the same
 * thread is the same turn — answered from (or continuing) the first
 * attempt instead of running the model again. Empty when neither is set
 * (every send is a new turn).
 */
export function parseTurnKey(params: {
  readonly req: Request;
  readonly body: { readonly turnKey?: unknown } | null;
}): { turnKey?: string } | { error: string } {
  const raw = params.body?.turnKey ?? params.req.headers.get("idempotency-key") ?? undefined;
  if (raw === undefined) return {};
  if (typeof raw !== "string" || raw.length === 0 || raw.length > MAX_TURN_KEY_LENGTH) {
    return { error: "invalid_turnKey" };
  }
  return { turnKey: raw };
}

/** Scope fields from a GET route's query string. */
export function scopeFromQuery(params: {
  readonly req: Request;
  readonly url: URL;
}): ScopeFields | RequestRefusal {
  return deriveScope({
    principal: requestPrincipal(params.req),
    requested: {
      namespaceId: params.url.searchParams.get("namespaceId") ?? undefined,
      resourceId: params.url.searchParams.get("resourceId") ?? undefined,
      ownerId: params.url.searchParams.get("ownerId") ?? undefined,
    },
  });
}

// ---------------------------------------------------------------------------
// loadScopedAgent — the one place a request turns into a scoped Agent:
// recipe lookup, kill switch, caller authorization, instance resolution,
// resolve + withScope.
// ---------------------------------------------------------------------------

export interface ScopedAgent {
  readonly recipe: RegisteredAgent;
  readonly agent: Agent;
  readonly namespaceId: string;
  readonly resourceId: string;
  /** Set when the scope was resolved from `ownerId`. */
  readonly instanceId?: string;
}

export async function loadScopedAgent(params: {
  readonly deps: AgentGatewayDeps;
  readonly req: Request;
  readonly id: string;
  /** Load this agent version. Default: the active one. */
  readonly version?: string;
  readonly scope: ScopeFields;
  /** Invocation routes reject a disabled recipe with 410. */
  readonly invoking: boolean;
  /** Pre-authorized stored scope used only after a dynamic protected-route guard. */
  readonly authoritativeScope?: boolean;
  /** Freshly resolved effective principal for an authoritative stored scope. */
  readonly effectivePrincipal?: Principal;
  /** Durable starter identity for an authoritative resume; never the approver. */
  readonly authoritativeSecurityContext?: RunSecurityContext;
}): Promise<ScopedAgent | Response> {
  const { deps, req, id, scope, invoking } = params;
  const recipe = await deps.registry.get({
    id,
    ...(params.version !== undefined && { version: params.version }),
  });
  if (!recipe) return agentNotFound(id);

  const actor = requestPrincipal(req);
  let effectivePrincipal = params.effectivePrincipal ?? actor;
  let securityContext: SecurityContext | undefined = requestSecurityContext(req);
  if (params.authoritativeScope) {
    // The central guard admitted a preloaded stored object. Do not replace
    // its starter identity with the current approver's identity.
  } else if (!securityContext && actor?.canActFor && scope.resourceId !== undefined) {
    if (!deps.security) return jsonError(403, "unknown_user");
    securityContext = await deps.security.resolveIdentity({
      actor,
      asserted: { kind: "user", id: scope.resourceId },
    });
    if (!securityContext) return jsonError(403, "unknown_user");
  } else if (!securityContext && actor?.kind === "service-account" && actor.canActFor) {
    return jsonError(403, "unknown_user");
  } else if (!securityContext && actor && deps.security) {
    securityContext = await deps.security.resolveIdentity({ actor });
    if (!securityContext) return jsonError(403, "unknown_user");
  }
  if (!params.authoritativeScope && deps.security && securityContext) {
    setRequestSecurityContext({ req, context: securityContext });
    const represented =
      securityContext.actor.kind === securityContext.effective.kind &&
      securityContext.actor.id === securityContext.effective.id
        ? securityContext.actor
        : await deps.security.resolvePrincipal(securityContext.effective);
    if (represented) effectivePrincipal = represented;
    else if (securityContext.actor.kind !== "operator") return jsonError(403, "unknown_user");
  }

  if (invoking) {
    const disabled = disabled410(recipe);
    if (disabled) return disabled;
  }
  if (deps.authorizeScope) {
    const allowed = await deps.authorizeScope({ req, scope: { ...scope, agentId: id } });
    if (!allowed) return jsonError(403, "scope_forbidden");
  }
  // Invocations write into the namespace (threads, memory, instances);
  // reads of an unknown or archived namespace just find nothing new.
  if (invoking) {
    await requireActiveNamespace({ registry: deps.namespaces, namespace: scope.namespaceId });
  }

  let resourceId: string;
  let instanceId: string | undefined;
  if (scope.ownerId !== undefined) {
    if (!deps.instanceRegistry) return jsonError(400, "ownerId_unsupported");
    if (invoking) {
      const instance = await deps.instanceRegistry.resolveOrCreate({
        registeredAgentId: id,
        namespaceId: scope.namespaceId,
        ownerId: scope.ownerId,
      });
      instanceId = instance.id;
    } else {
      // Read routes never create an instance row: the deterministic id
      // is enough to address the owner's threads (none, if it has none).
      instanceId = composeAgentInstanceId({
        namespaceId: scope.namespaceId,
        registeredAgentId: id,
        ownerId: scope.ownerId,
      });
    }
    resourceId = instanceId;
  } else {
    resourceId = scope.resourceId!;
  }

  let agent: Agent;
  try {
    const resolverSecurityContext = params.authoritativeScope
      ? params.authoritativeSecurityContext
      : securityContext !== undefined
        ? {
            actor: {
              kind: securityContext.actor.kind,
              id: securityContext.actor.id,
            },
            ...(securityContext.actor.kind !== securityContext.effective.kind ||
            securityContext.actor.id !== securityContext.effective.id
              ? { effective: securityContext.effective }
              : {}),
          }
        : undefined;
    const resolved = await deps.resolve(recipe, {
      namespaceId: scope.namespaceId,
      resourceId,
      ...(effectivePrincipal !== undefined && { principal: effectivePrincipal }),
      ...(resolverSecurityContext !== undefined && { securityContext: resolverSecurityContext }),
    });
    // The owner comes from the authorized request, never from parsing
    // the instance id, so peer delegation runs under the same owner.
    agent = resolved.withScope({
      namespaceId: scope.namespaceId,
      resourceId,
      ...(scope.ownerId !== undefined && { ownerId: scope.ownerId }),
    });
  } catch (err) {
    return internalError({ code: "resolve_failed", err });
  }
  return {
    recipe,
    agent,
    namespaceId: scope.namespaceId,
    resourceId,
    ...(instanceId !== undefined && { instanceId }),
  };
}

/**
 * Open a thread the caller owns. `create: true` creates a missing thread
 * (stamped with this agent's id); `false` requires it to exist. A thread
 * owned by another resource or agent answers like a missing one.
 */
export async function openOwnedThread(params: {
  readonly scoped: ScopedAgent;
  readonly threadId: string;
  readonly create: boolean;
  readonly securityContext?: SecurityContext | RunSecurityContext;
}): Promise<AgentThread | Response> {
  const { scoped, threadId, create } = params;
  const agentId = scoped.recipe.id;
  let thread: AgentThread;
  try {
    thread = await scoped.agent.thread(
      threadId,
      create
        ? {
            metadata: { [THREAD_AGENT_METADATA_KEY]: agentId },
            ...(params.securityContext !== undefined && {
              securityContext: threadSecurityContext(params.securityContext),
            }),
          }
        : {
            createIfMissing: false,
            ...(params.securityContext !== undefined && {
              securityContext: threadSecurityContext(params.securityContext),
            }),
          },
    );
  } catch (err) {
    if (err instanceof ThreadNotFoundError) return threadNotFound();
    throw err;
  }
  // Remote backends own their thread storage; the agent stamp
  // lives with local (memory-store) threads only.
  if (scoped.recipe.backend.type === "local" && !thread.isNew) {
    const metadata = await thread.metadata();
    if (metadata[THREAD_AGENT_METADATA_KEY] !== agentId) return threadNotFound();
  }
  return thread;
}

function threadSecurityContext(context: SecurityContext | RunSecurityContext): RunSecurityContext {
  const effective = "effective" in context ? context.effective : undefined;
  return {
    actor: { kind: context.actor.kind, id: context.actor.id },
    ...(effective !== undefined &&
    (context.actor.kind !== effective.kind || context.actor.id !== effective.id)
      ? { effective: { kind: effective.kind, id: effective.id } }
      : {}),
  };
}

// ---------------------------------------------------------------------------
// Turn leases
// ---------------------------------------------------------------------------

export interface HeldTurnLease {
  /**
   * What the turn run under this lease carries (`AgentInvokeOpts.fence`):
   * its signal aborts when the lease is lost, which cancels the turn and
   * stops its transcript writes. Absent when no gate is configured.
   */
  readonly fence?: TurnFence;
  /** Release the lease (idempotent) and stop renewing it. */
  release(): Promise<void>;
}

/**
 * Take the thread's turn lease when a gate is configured. While held, the
 * gate renews it so a long turn (or stream) keeps it; pass `fence` to the
 * turn so it stops if the lease is lost all the same. Returns a 409
 * response on contention.
 */
export async function acquireTurnLease(params: {
  readonly deps: AgentGatewayDeps;
  readonly key: { readonly namespaceId: string; readonly threadId: string };
}): Promise<HeldTurnLease | Response> {
  const { deps, key } = params;
  const gate = deps.turnGate;
  if (!gate) return { release: async () => {} };
  try {
    const held = await gate.hold({
      key,
      ownerId: deps.workerId ?? "gateway",
      policy: deps.defaultTurnPolicy ?? "strict",
    });
    return { fence: held.fence, release: () => held.release() };
  } catch (err) {
    const conflict = turnInProgress409(err);
    if (conflict) return conflict;
    throw err;
  }
}

/** Load the scoped agent and the caller's thread for a read route (query scope). */
export async function openThreadFromQuery(args: {
  readonly deps: AgentGatewayDeps;
  readonly req: Request;
  readonly params: Record<string, string>;
}): Promise<{ thread: AgentThread; scoped: ScopedAgent; url: URL } | Response> {
  const { deps, req, params } = args;
  const id = params.id;
  const threadId = params.threadId;
  if (!id) return jsonError(400, "missing_id");
  if (!threadId) return jsonError(400, "missing_threadId");
  const url = new URL(req.url);
  const scope = scopeFromQuery({ req, url });
  if ("error" in scope) return refusalResponse(scope);
  const scoped = await loadScopedAgent({ deps, req, id, scope, invoking: false });
  if (scoped instanceof Response) return scoped;
  const thread = await openOwnedThread({ scoped, threadId, create: false });
  if (thread instanceof Response) return thread;
  return { thread, scoped, url };
}

/** Scope + thread for a body-scoped route (rename / archive / distill / compact). */
export async function openThreadFromBody(args: {
  readonly deps: AgentGatewayDeps;
  readonly req: Request;
  readonly params: Record<string, string>;
  readonly body: {
    readonly namespaceId?: unknown;
    readonly resourceId?: unknown;
    readonly ownerId?: unknown;
  };
}): Promise<{ thread: AgentThread; scoped: ScopedAgent } | Response> {
  const { deps, req, params, body } = args;
  const id = params.id;
  const threadId = params.threadId;
  if (!id) return jsonError(400, "missing_id");
  if (!threadId) return jsonError(400, "missing_threadId");
  const scope = deriveScope({ principal: requestPrincipal(req), requested: body });
  if ("error" in scope) return refusalResponse(scope);
  const scoped = await loadScopedAgent({ deps, req, id, scope, invoking: false });
  if (scoped instanceof Response) return scoped;
  const thread = await openOwnedThread({ scoped, threadId, create: false });
  if (thread instanceof Response) return thread;
  return { thread, scoped };
}

/** Limit-style query parameter: an integer clamped to [1, 1000]. */
export function parseLimitParam(raw: string | null): number | undefined {
  return parseIntParam({ raw, min: 1, max: 1_000 });
}
