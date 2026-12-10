// ---------------------------------------------------------------------------
// Agent turns: one-shot invoke and stream, threaded send and stream,
// resuming a turn suspended on a tool approval, reattaching to a thread
// turn's event stream and cancelling a running turn. Thread-bound turns
// hold the thread's turn lease while they run. See `agent-sse.ts` for the
// event ids, reattach, backpressure and heartbeat rules of the streams.
// ---------------------------------------------------------------------------

import {
  admitTurn,
  AGENT_RUN_METADATA,
  agentInvokeWorkflowId,
  ApprovalAlreadyDecidedError,
  ApprovalBoundaryConflictError,
  ApprovalExpiredError,
  ApprovalNotFoundError,
  ApprovalNotReadyError,
  RemoteThreadSuspendedError,
  RemoteTurnNotRunningError,
  threadTurnOfRun,
  threadTurnWorkflowId,
  ThreadAwaitingApprovalError,
  THREAD_TURN_RUN_METADATA,
  TurnKeyConflictError,
  type AgentThread,
  type PendingApproval,
  type PendingApprovalBoundary,
  type MessageContent,
} from "@promin/agent";
import {
  SystemWallClock,
  WorkflowSuspendedError,
  type WorkflowState,
  type WorkflowStorage,
} from "@promin/workflow";
import { sameRunSecurityContext } from "@promin/workflow/storage-kit";
import { json, jsonError, readJson, type ResolvedRouteAccess } from "../../router.ts";
import { requestPrincipal, requestSecurityContext } from "../../security/index.ts";
import { isDraftId } from "../agent-drafts.ts";
import { internalError } from "../agent-gateway-kit.ts";
import type {
  AgentGatewayDeps,
  InvokeResponse,
  PendingApprovalDto,
  ThreadApprovalsResponse,
  ThreadInvokeResponse,
  ThreadSuspendedResponse,
} from "./agent-gateway-deps.ts";
import {
  acquireTurnLease,
  loadScopedAgent,
  openOwnedThread,
  openThreadFromBody,
  openThreadFromQuery,
  parseInvokeBody,
  parseScopeFields,
  parseTurnKey,
  refusalResponse,
  type InvokeRequest,
  type ParsedInvoke,
  type RequestRefusal,
  type ScopeFields,
  type ScopedAgent,
} from "./agent-scope.ts";
import {
  durableContinuationSeq,
  durableTurnMatchesTask,
  parseEventId,
  serveDurableTurnStream,
  type TurnStream,
  type TurnStreamOwner,
} from "./agent-sse.ts";
import { budgetRefusal } from "./agent-usage.ts";
import type { LiveTurnObserver } from "../../services/evals/live-scoring.ts";
import type {
  ApprovalRouteTargetValue,
  RemoteApprovalResumeUnsupported,
} from "../../mount/agent-route-security.ts";

/**
 * Refuse a turn whose thread or namespace budget is used up (429) before a
 * stream starts — the backend checks again when the turn starts. Null when
 * the turn may run. Remote-backend agents are not budgeted here.
 */
async function budgetPreflight(params: {
  readonly deps: AgentGatewayDeps;
  readonly scoped: ScopedAgent;
  readonly threadId?: string;
}): Promise<Response | null> {
  const { deps, scoped, threadId } = params;
  if (!deps.budgets || scoped.recipe.backend.type !== "local") return null;
  try {
    await admitTurn({
      budgets: deps.budgets,
      namespaceId: scoped.namespaceId,
      ...(threadId !== undefined && { threadId }),
    });
    return null;
  } catch (err) {
    const refused = budgetRefusal(err);
    if (refused) return refused;
    throw err;
  }
}

/**
 * The route guard authorizes an immutable approval identity snapshot before
 * the handler opens the thread. Refuse if the backend reports a different
 * approval at the same key: otherwise a replacement between those steps
 * could inherit the first row's permission decision.
 */
function sameApprovalSecurityBoundary(
  authorized: PendingApprovalBoundary,
  current: PendingApproval,
): boolean {
  return (
    authorized.namespaceId === current.namespaceId &&
    authorized.threadId === current.threadId &&
    authorized.toolCallId === current.toolCallId &&
    authorized.agentId === current.agentId &&
    authorized.resourceId === current.resourceId &&
    authorized.workflowId === current.workflowId &&
    authorized.elevated === current.elevated &&
    ((authorized.requestContext === null && current.requestContext === null) ||
      (authorized.requestContext !== null &&
        current.requestContext !== null &&
        sameRunSecurityContext(authorized.requestContext, current.requestContext)))
  );
}

/**
 * Start live scoring of a turn: the returned observer takes the turn's run
 * once the route has it. A no-op unless the recipe sets `backend.liveScoring`
 * and the host scores live turns; never throws, so a
 * scoring fault can never fail the turn.
 */
function beginLiveTurn(params: {
  readonly deps: AgentGatewayDeps;
  readonly scoped: ScopedAgent;
  readonly task: MessageContent;
  readonly threadId?: string;
  /** The turn's workflow id. */
  readonly runId?: string;
}): LiveTurnObserver {
  const hook = params.deps.liveScoring;
  const { scoped } = params;
  const backend = scoped.recipe.backend;
  // Live scoring is configured on the recipe (`backend.liveScoring`);
  // Designer drafts are previews, not production turns.
  if (
    hook === undefined ||
    backend.type !== "local" ||
    backend.liveScoring === undefined ||
    isDraftId(scoped.recipe.id)
  ) {
    return () => {};
  }
  try {
    return hook.begin({
      agentId: scoped.recipe.id,
      agentVersion: scoped.recipe.version,
      liveScoring: backend.liveScoring,
      namespaceId: scoped.namespaceId,
      resourceId: scoped.resourceId,
      ...(params.threadId !== undefined && { threadId: params.threadId }),
      ...(params.runId !== undefined && { runId: params.runId }),
      input: { task: params.task },
    });
  } catch {
    return () => {};
  }
}

// ---------------------------------------------------------------------------
// One-shot invoke + stream
// ---------------------------------------------------------------------------

export function invokeAgent(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const id = params.id;
    if (!id) return jsonError(400, "missing_id");

    const body = await readJson<InvokeRequest>(req);
    const parsed = parseInvokeBody({ req, body });
    if ("error" in parsed) return refusalResponse(parsed);
    const key = parseTurnKey({ req, body });
    if ("error" in key) return jsonError(400, key.error);
    const scoped = await loadScopedAgent({
      deps,
      req,
      id,
      scope: parsed,
      invoking: true,
    });
    if (scoped instanceof Response) return scoped;

    const runId = agentInvokeWorkflowId({
      namespaceId: scoped.namespaceId,
      agentId: id,
      runKey: key.turnKey ?? crypto.randomUUID(),
    });
    const observeLive = beginLiveTurn({ deps, scoped, task: parsed.task, runId });
    try {
      const out = await scoped.agent.invoke(
        {
          task: parsed.task,
          ...(parsed.clientContext !== undefined && { clientContext: parsed.clientContext }),
        },
        {
          runId,
          runMetadata: {
            [AGENT_RUN_METADATA.origin]: "invoke",
            [AGENT_RUN_METADATA.agentId]: id,
          },
        },
      );
      observeLive(out);
      const response: InvokeResponse = {
        text: await out.text,
        finishReason: await out.finishReason,
        usage: await out.usage,
      };
      if (scoped.instanceId !== undefined) response.instanceId = scoped.instanceId;
      return json(200, response);
    } catch (err) {
      return budgetRefusal(err) ?? internalError({ code: "invoke_failed", err });
    }
  };
}

/**
 * One-shot stream. Not durable across requests (there is no thread to
 * commit to), so a client that goes away cancels the run.
 */
export function streamAgent(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const id = params.id;
    if (!id) return jsonError(400, "missing_id");

    const body = await readJson<InvokeRequest>(req);
    const parsed = parseInvokeBody({ req, body });
    if ("error" in parsed) return refusalResponse(parsed);
    const key = parseTurnKey({ req, body });
    if ("error" in key) return jsonError(400, key.error);
    const scoped = await loadScopedAgent({
      deps,
      req,
      id,
      scope: parsed,
      invoking: true,
    });
    if (scoped instanceof Response) return scoped;
    const refused = await budgetPreflight({ deps, scoped });
    if (refused) return refused;

    const runId = agentInvokeWorkflowId({
      namespaceId: scoped.namespaceId,
      agentId: id,
      runKey: key.turnKey ?? crypto.randomUUID(),
    });
    const observeLive = beginLiveTurn({ deps, scoped, task: parsed.task, runId });
    const out = scoped.agent.stream(
      {
        task: parsed.task,
        ...(parsed.clientContext !== undefined && { clientContext: parsed.clientContext }),
      },
      {
        runId,
        runMetadata: {
          [AGENT_RUN_METADATA.origin]: "invoke",
          [AGENT_RUN_METADATA.agentId]: id,
        },
      },
    );
    observeLive(out);
    const stream = deps.turnStreams.start({
      id: `invoke-${crypto.randomUUID()}`,
      out,
      meta: scoped.instanceId !== undefined ? { instanceId: scoped.instanceId } : {},
      announce: false,
    });
    return deps.turnStreams.respond({
      stream,
      fromSeq: 0,
      onDisconnect: "cancel",
    });
  };
}

// ---------------------------------------------------------------------------
// Threaded conversation
// ---------------------------------------------------------------------------

export function sendThreadMessage(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const id = params.id;
    const threadId = params.threadId;
    if (!id) return jsonError(400, "missing_id");
    if (!threadId) return jsonError(400, "missing_threadId");

    const body = await readJson<InvokeRequest>(req);
    const parsed = parseInvokeBody({ req, body });
    if ("error" in parsed) return refusalResponse(parsed);
    const turn = parseTurnKey({ req, body });
    if ("error" in turn) return jsonError(400, turn.error);
    const outcome = await runThreadTurn({
      deps,
      req,
      agentId: id,
      threadId,
      scope: parsed,
      task: parsed.task,
      ...(parsed.clientContext !== undefined && { clientContext: parsed.clientContext }),
      ...(turn.turnKey !== undefined && { turnKey: turn.turnKey }),
    });
    if (outcome.kind === "refused") return outcome.response;
    return json(outcome.kind === "completed" ? 200 : 202, outcome.body);
  };
}

/** What a thread turn came to: its reply, the approvals it waits for, or a refusal. */
export type ThreadTurnOutcome =
  | { readonly kind: "completed"; readonly body: ThreadInvokeResponse }
  | { readonly kind: "suspended"; readonly body: ThreadSuspendedResponse }
  | { readonly kind: "refused"; readonly response: Response };

/**
 * One thread turn, as `POST /api/agents/:id/threads/:threadId` runs it:
 * load and authorize the scoped agent, hold the thread's turn lease, open
 * (or create) the caller's thread, send the task. A turn that suspends on a
 * tool approval answers with what it waits for instead of blocking. MCP
 * endpoints run exposed agents through this too.
 */
export async function runThreadTurn(params: {
  readonly deps: AgentGatewayDeps;
  readonly req: Request;
  readonly agentId: string;
  /** Run this agent version. Default: the active one. */
  readonly version?: string;
  readonly threadId: string;
  readonly scope: ScopeFields;
  readonly task: MessageContent;
  /** What the caller's UI shows, for the agent's `clientContext` resolver. */
  readonly clientContext?: unknown;
  readonly turnKey?: string;
}): Promise<ThreadTurnOutcome> {
  const { deps, req, threadId } = params;
  const refused = (response: Response): ThreadTurnOutcome => ({ kind: "refused", response });
  const scoped = await loadScopedAgent({
    deps,
    req,
    id: params.agentId,
    ...(params.version !== undefined && { version: params.version }),
    scope: params.scope,
    invoking: true,
  });
  if (scoped instanceof Response) return refused(scoped);

  const lease = await acquireTurnLease({
    deps,
    key: { namespaceId: scoped.namespaceId, threadId },
  });
  if (lease instanceof Response) return refused(lease);
  try {
    const thread = await openOwnedThread({
      scoped,
      threadId,
      create: true,
      ...(requestSecurityContext(req) !== undefined && {
        securityContext: requestSecurityContext(req),
      }),
    });
    if (thread instanceof Response) return refused(thread);
    // A key of our own when the client sent none (what the backend would
    // mint anyway), so live scoring knows the turn's workflow id.
    const turnKey = params.turnKey ?? crypto.randomUUID();
    const observeLive = beginLiveTurn({
      deps,
      scoped,
      task: params.task,
      threadId: thread.id,
      runId: threadTurnWorkflowId({ namespaceId: scoped.namespaceId, threadId, turnKey }),
    });
    const out = await thread.send(
      {
        task: params.task,
        ...(params.clientContext !== undefined && { clientContext: params.clientContext }),
      },
      { turnKey, ...(lease.fence !== undefined && { fence: lease.fence }) },
    );
    observeLive(out);
    const body: ThreadInvokeResponse = {
      threadId: thread.id,
      isNew: thread.isNew,
      text: await out.text,
      finishReason: await out.finishReason,
      usage: await out.usage,
    };
    if (scoped.instanceId !== undefined) body.instanceId = scoped.instanceId;
    return { kind: "completed", body };
  } catch (err) {
    if (err instanceof WorkflowSuspendedError || err instanceof RemoteThreadSuspendedError) {
      // The turn suspended on a tool approval: like the stream's
      // `suspended` frame, answer with what it waits for.
      let approvals: PendingApprovalDto[];
      if (err instanceof RemoteThreadSuspendedError) {
        approvals = [...err.approvals];
      } else {
        const thread = await openOwnedThread({
          scoped,
          threadId,
          create: false,
        });
        const pending = thread instanceof Response ? [] : await thread.pendingApprovals?.();
        approvals = (pending ?? []).map(toPendingApprovalDto);
      }
      const body: ThreadSuspendedResponse = {
        threadId,
        suspended: true,
        approvals,
        ...(scoped.instanceId !== undefined && {
          instanceId: scoped.instanceId,
        }),
      };
      return { kind: "suspended", body };
    }
    return refused(
      approvalError(err) ?? budgetRefusal(err) ?? internalError({ code: "send_failed", err }),
    );
  } finally {
    await lease.release();
  }
}

/**
 * `POST /api/agents/:id/threads/:threadId/stream` — run a thread turn and
 * stream its events. The turn's id is its workflow id (from the turn key;
 * one is generated when the client sends none) and every event carries
 * `<turnId>:<seq>`. A client that goes away detaches: the turn runs on,
 * commits, and stays reattachable (`GET .../stream`). Sending the same turn
 * key again while that turn runs here attaches to it (from `Last-Event-ID`
 * when it names this turn) instead of starting it twice; with a different
 * task it answers 422 `idempotency_key_mismatch`.
 */
export function streamThreadMessage(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const id = params.id;
    const threadId = params.threadId;
    if (!id) return jsonError(400, "missing_id");
    if (!threadId) return jsonError(400, "missing_threadId");

    const body = await readJson<InvokeRequest>(req);
    const parsed = parseInvokeBody({ req, body });
    if ("error" in parsed) return refusalResponse(parsed);
    const turn = parseTurnKey({ req, body });
    if ("error" in turn) return jsonError(400, turn.error);
    const started = await startThreadTurnStream({
      deps,
      req,
      agentId: id,
      threadId,
      invoke: parsed,
      ...(turn.turnKey !== undefined && { turnKey: turn.turnKey }),
    });
    if (started.kind === "refused") return started.response;
    return serveTurnFrames({ deps, frames: started });
  };
}

/**
 * Where a streamed thread turn's frames are read from: this process's turn
 * stream hub, or the persisted frame log of a run another replica (or an
 * earlier process) runs.
 */
export type TurnFrames =
  | { readonly kind: "local"; readonly stream: TurnStream; readonly fromSeq: number }
  | { readonly kind: "durable"; readonly runId: string; readonly fromSeq: number };

/** A started (or attached) thread turn stream, or the refusal to answer instead. */
export type ThreadTurnStreamOutcome =
  | TurnFrames
  | { readonly kind: "refused"; readonly response: Response };

/**
 * One streamed thread turn, as `POST /api/agents/:id/threads/:threadId/stream`
 * runs it: load and authorize the scoped agent, attach to the turn when its
 * turn key is already running (here or, with persisted frames, anywhere),
 * else hold the thread's turn lease, open (or create) the caller's thread,
 * refuse a thread waiting on an approval or over budget, and start the turn.
 * The chat route runs its turns through this too.
 */
export async function startThreadTurnStream(params: {
  readonly deps: AgentGatewayDeps;
  readonly req: Request;
  readonly agentId: string;
  readonly threadId: string;
  readonly invoke: ParsedInvoke;
  readonly turnKey?: string;
}): Promise<ThreadTurnStreamOutcome> {
  const { deps, req, threadId, invoke } = params;
  const refused = (response: Response): ThreadTurnStreamOutcome => ({ kind: "refused", response });
  const scoped = await loadScopedAgent({
    deps,
    req,
    id: params.agentId,
    scope: invoke,
    invoking: true,
  });
  if (scoped instanceof Response) return refused(scoped);

  const turnKey = params.turnKey ?? crypto.randomUUID();
  const turnId = threadTurnWorkflowId({
    namespaceId: scoped.namespaceId,
    threadId,
    turnKey,
  });
  const owner = turnOwner({ scoped, threadId });
  const running = deps.turnStreams.find({ id: turnId, owner });
  if (running && !running.done) {
    if (!running.isTask(invoke.task)) return refused(turnKeyConflict());
    return { kind: "local", stream: running, fromSeq: resumeSeq({ req, turnId }) };
  }
  if (deps.storage && deps.turnStreams.persistenceEnabled) {
    const durable = await findThreadTurnRun({
      storage: deps.storage,
      owner,
      turnId,
    });
    if (durable && (durable.status === "pending" || durable.status === "running")) {
      if (
        !(await durableTurnMatchesTask({
          storage: deps.storage,
          runId: durable.workflowId,
          task: invoke.task,
        }))
      ) {
        return refused(turnKeyConflict());
      }
      return {
        kind: "durable",
        runId: durable.workflowId,
        fromSeq: resumeSeq({ req, turnId: durable.workflowId }),
      };
    }
  }

  // The lease outlives this call: the turn runs after the response
  // returns. Every exit before the turn stream takes ownership of the
  // lease releases it here; afterwards the stream releases it when the
  // run settles, whether or not a client is still attached.
  const lease = await acquireTurnLease({
    deps,
    key: { namespaceId: scoped.namespaceId, threadId },
  });
  if (lease instanceof Response) return refused(lease);
  try {
    const thread = await openOwnedThread({
      scoped,
      threadId,
      create: true,
      ...(requestSecurityContext(req) !== undefined && {
        securityContext: requestSecurityContext(req),
      }),
    });
    if (thread instanceof Response) {
      await lease.release();
      return refused(thread);
    }
    // A turn waiting for approval blocks the thread: answer before
    // streaming. `prepareTurn` is the backend's own check (it also closes
    // approvals whose turn ended and finishes expired ones).
    try {
      await thread.prepareTurn?.();
    } catch (err) {
      await lease.release();
      const approval = approvalError(err);
      if (approval) return refused(approval);
      throw err;
    }
    const overBudget = await budgetPreflight({ deps, scoped, threadId });
    if (overBudget) {
      await lease.release();
      return refused(overBudget);
    }
    const observeLive = beginLiveTurn({
      deps,
      scoped,
      task: invoke.task,
      threadId: thread.id,
      runId: turnId,
    });
    const out = thread.stream(
      {
        task: invoke.task,
        ...(invoke.clientContext !== undefined && { clientContext: invoke.clientContext }),
      },
      { turnKey, ...(lease.fence !== undefined && { fence: lease.fence }) },
    );
    observeLive(out);
    const stream = deps.turnStreams.start({
      id: turnId,
      owner,
      out,
      meta: { ...threadMetaOf({ thread, scoped }), turnId },
      announce: true,
      task: invoke.task,
      runId: turnId,
      onSettled: () => lease.release(),
    });
    await stream.ready;
    return { kind: "local", stream, fromSeq: stream.firstSeq };
  } catch (err) {
    await lease.release();
    return refused(internalError({ code: "stream_failed", err }));
  }
}

/** Serve a turn's frames as the agent routes' SSE response. A client that goes away detaches. */
export function serveTurnFrames(params: {
  readonly deps: AgentGatewayDeps;
  readonly frames: TurnFrames;
}): Response {
  const { deps, frames } = params;
  if (frames.kind === "local") {
    return deps.turnStreams.respond({
      stream: frames.stream,
      fromSeq: frames.fromSeq,
      onDisconnect: "detach",
    });
  }
  return serveDurableTurnStream({
    storage: deps.storage!,
    runId: frames.runId,
    fromSeq: frames.fromSeq,
    ...(deps.clock !== undefined && { clock: deps.clock }),
    ...(deps.runWatchers !== undefined && {
      runWatchers: deps.runWatchers,
    }),
    ...(deps.sseIntervalMs !== undefined && {
      pollIntervalMs: deps.sseIntervalMs,
    }),
  });
}

/**
 * `GET /api/agents/:id/threads/:threadId/stream` — reattach to a thread
 * turn's event stream (query scope as for other thread reads). The turn is
 * the one `Last-Event-ID` (`<turnId>:<seq>`) names, else `?turnId=`, else
 * the thread's latest turn on this server; the stream resumes after the
 * named event, from `?from=<seq>`, or from the start. A turn that is no
 * longer kept (finished more than the retention window ago, run by another
 * replica, or from before a restart) answers 404 `turn_stream_not_found`:
 * read the thread's messages instead.
 */
export function reattachThreadStream(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const opened = await openThreadFromQuery({ deps, req, params });
    if (opened instanceof Response) return opened;
    const { scoped, url } = opened;
    const owner = turnOwner({ scoped, threadId: opened.thread.id });
    const lastEvent = parseEventId(req.headers.get("last-event-id"));
    const turnId = lastEvent?.turnId ?? url.searchParams.get("turnId") ?? undefined;
    const local =
      turnId !== undefined
        ? deps.turnStreams.find({ id: turnId, owner })
        : deps.turnStreams.latest(owner);
    const storage = deps.storage;
    const run =
      storage && deps.turnStreams.persistenceEnabled
        ? await findThreadTurnRun({
            storage,
            owner,
            ...(turnId !== undefined ? { turnId } : { latest: true }),
          })
        : null;
    // A bare GET must not replay an older locally retained turn while a
    // newer turn of the thread is running on another replica.
    const stream = run ? deps.turnStreams.find({ id: run.workflowId, owner }) : local;
    if (!stream) {
      if (!storage || !run) return jsonError(404, "turn_stream_not_found");
      return serveDurableTurnStream({
        storage,
        runId: run.workflowId,
        fromSeq: resumeSeq({ req, turnId: run.workflowId }),
        ...(deps.clock !== undefined && { clock: deps.clock }),
        ...(deps.runWatchers !== undefined && {
          runWatchers: deps.runWatchers,
        }),
        ...(deps.sseIntervalMs !== undefined && {
          pollIntervalMs: deps.sseIntervalMs,
        }),
      });
    }
    return deps.turnStreams.respond({
      stream,
      fromSeq: resumeSeq({ req, turnId: stream.id }),
      onDisconnect: "detach",
    });
  };
}

/**
 * The frames of the thread's latest turn that follow its `suspended` frame,
 * once an approval resumed it (here or, with persisted frames, on another
 * replica). Null when the latest turn has not resumed from an approval, or
 * is no longer kept.
 */
export async function approvalContinuationFrames(params: {
  readonly deps: AgentGatewayDeps;
  readonly scoped: ScopedAgent;
  readonly threadId: string;
}): Promise<TurnFrames | null> {
  const { deps } = params;
  const owner = turnOwner({ scoped: params.scoped, threadId: params.threadId });
  const storage = deps.storage;
  const run =
    storage && deps.turnStreams.persistenceEnabled
      ? await findThreadTurnRun({ storage, owner, latest: true })
      : null;
  const local = run
    ? deps.turnStreams.find({ id: run.workflowId, owner })
    : deps.turnStreams.latest(owner);
  if (local) {
    return local.continuation ? { kind: "local", stream: local, fromSeq: local.firstSeq } : null;
  }
  if (!storage || !run || run.status === "suspended") return null;
  const fromSeq = await durableContinuationSeq({ storage, runId: run.workflowId });
  return fromSeq === null ? null : { kind: "durable", runId: run.workflowId, fromSeq };
}

/**
 * `POST /api/agents/:id/threads/:threadId/cancel` — cancel a running turn
 * (body scope as for other thread writes, optional `turnId`; default: the
 * thread's latest turn).
 *
 * A turn streaming from this server ends as `cancelled` and commits what
 * it has; attached clients get its `finish` frame; the answer comes once
 * the run has stopped. A turn another instance is running is cancelled
 * through the shared workflow storage: its run ends as cancelled there,
 * the instance running it stops its model call and tools when it next
 * checks (`TurnStreamLimits.cancelWatchMs`) — the turn's answer is never
 * produced — and the response comes once that instance has let go of the
 * thread, or after `REMOTE_CANCEL_WAIT_MS` with `stopped: false`. 404
 * `turn_not_running`
 * when no such turn is running anywhere. Without a turn gate several turns
 * can run on one thread at once: then `turnId` is required (400
 * `turnId_required`) rather than guessed.
 */
export function cancelThreadTurn(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const body = await readJson<{
      readonly namespaceId?: unknown;
      readonly resourceId?: unknown;
      readonly ownerId?: unknown;
      readonly turnId?: unknown;
    }>(req);
    if (!body) return jsonError(400, "missing_body");
    if (body.turnId !== undefined && typeof body.turnId !== "string") {
      return jsonError(400, "invalid_turnId");
    }
    const opened = await openThreadFromBody({ deps, req, params, body });
    if (opened instanceof Response) return opened;
    const owner = turnOwner({
      scoped: opened.scoped,
      threadId: opened.thread.id,
    });
    if (
      typeof body.turnId !== "string" &&
      !deps.turnGate &&
      deps.turnStreams.running(owner).length > 1
    ) {
      return jsonError(
        400,
        "turnId_required",
        "Several turns run on this thread; name the one to cancel with turnId.",
      );
    }
    const stream: TurnStream | undefined =
      typeof body.turnId === "string"
        ? deps.turnStreams.find({ id: body.turnId, owner })
        : deps.turnStreams.latest(owner);
    if (stream && !stream.done) {
      try {
        await stream.cancel();
        return json(200, { turnId: stream.id, cancelled: true });
      } catch (err) {
        if (err instanceof RemoteTurnNotRunningError) {
          return jsonError(404, "turn_not_running");
        }
        throw err;
      }
    }
    return cancelTurnElsewhere({
      deps,
      owner,
      ...(typeof body.turnId === "string" && { turnId: body.turnId }),
    });
  };
}

/** Longest the cancel route waits for another instance to let go of the thread. */
export const REMOTE_CANCEL_WAIT_MS = 5_000;
const REMOTE_CANCEL_POLL_MS = 100;

/**
 * Cancel a turn of `owner`'s thread that is not streaming from this
 * process: find its run in the shared storage (by the thread identity the
 * run carries, so a caller can only reach turns of the thread it was
 * authorized for) and cancel it there.
 */
async function cancelTurnElsewhere(params: {
  readonly deps: AgentGatewayDeps;
  readonly owner: TurnStreamOwner;
  readonly turnId?: string;
}): Promise<Response> {
  const { deps, owner } = params;
  const storage = deps.storage;
  if (!storage) return jsonError(404, "turn_not_running");
  const run = await findThreadTurnRun({
    storage,
    owner,
    ...(params.turnId !== undefined && { turnId: params.turnId }),
  });
  if (!run || (run.status !== "running" && run.status !== "pending")) {
    return jsonError(404, "turn_not_running");
  }
  const leaseKey = { namespaceId: owner.namespaceId, threadId: owner.threadId };
  const heldBefore = await deps.turnGate?.leaseStore.get(leaseKey);
  await storage.cancelWorkflow({ workflowId: run.workflowId, cascade: true });

  // The instance running the turn releases the thread once it has stopped.
  let stopped = heldBefore === undefined || heldBefore === null;
  if (!stopped && deps.turnGate) {
    const clock = deps.clock ?? SystemWallClock;
    const deadline = clock.currentTimeMs() + REMOTE_CANCEL_WAIT_MS;
    for (;;) {
      const held = await deps.turnGate.leaseStore.get(leaseKey);
      if (!held || held.leaseId !== heldBefore!.leaseId) {
        stopped = true;
        break;
      }
      if (clock.currentTimeMs() >= deadline) break;
      await new Promise<void>((resolve) => clock.setTimeout(resolve, REMOTE_CANCEL_POLL_MS));
    }
  }
  return json(200, {
    turnId: params.turnId ?? run.workflowId,
    cancelled: true,
    stopped,
  });
}

/** The run of a turn of `owner`'s thread: the one `turnId` names, else the one in flight. */
async function findThreadTurnRun(params: {
  readonly storage: WorkflowStorage;
  readonly owner: TurnStreamOwner;
  readonly turnId?: string;
  readonly latest?: boolean;
}): Promise<WorkflowState | null> {
  const { storage, owner } = params;
  const belongs = (run: WorkflowState): boolean => {
    const turn = threadTurnOfRun(run.metadata);
    return (
      turn !== null &&
      run.namespace === owner.namespaceId &&
      turn.agentId === owner.agentId &&
      turn.threadId === owner.threadId &&
      (turn.resourceId === undefined || turn.resourceId === owner.resourceId)
    );
  };
  if (params.turnId !== undefined) {
    // The stream of a resumed turn is named `<run id>/approve/<call id>`.
    const runId = params.turnId.split("/approve/")[0]!;
    const run = await storage.loadWorkflow(runId);
    return run && belongs(run) ? run : null;
  }
  for (const status of ["running", "pending"] as const) {
    const runs = await storage.listWorkflows({
      status,
      namespace: owner.namespaceId,
      metadata: {
        [THREAD_TURN_RUN_METADATA.agentId]: owner.agentId,
        [THREAD_TURN_RUN_METADATA.threadId]: owner.threadId,
      },
      orderBy: "createdAt",
      orderDir: "desc",
      limit: 5,
    });
    const run = runs.find(belongs);
    if (run) return run;
  }
  if (params.latest === true) {
    const runs = await storage.listWorkflows({
      namespace: owner.namespaceId,
      metadata: {
        [THREAD_TURN_RUN_METADATA.agentId]: owner.agentId,
        [THREAD_TURN_RUN_METADATA.threadId]: owner.threadId,
      },
      orderBy: "createdAt",
      orderDir: "desc",
      limit: 20,
    });
    return runs.find(belongs) ?? null;
  }
  return null;
}

/** The frame a (re)attaching client starts from: after `Last-Event-ID` of `turnId`, else `?from=`, else 0. */
function resumeSeq(params: { readonly req: Request; readonly turnId: string }): number {
  const lastEvent = parseEventId(params.req.headers.get("last-event-id"));
  if (lastEvent && lastEvent.turnId === params.turnId) return lastEvent.seq + 1;
  const from = Number(new URL(params.req.url).searchParams.get("from") ?? "0");
  return Number.isSafeInteger(from) && from > 0 ? from : 0;
}

function turnOwner(params: {
  readonly scoped: ScopedAgent;
  readonly threadId: string;
}): TurnStreamOwner {
  return {
    agentId: params.scoped.recipe.id,
    namespaceId: params.scoped.namespaceId,
    resourceId: params.scoped.resourceId,
    threadId: params.threadId,
  };
}

function threadMetaOf(params: {
  thread: AgentThread;
  scoped: ScopedAgent;
}): Record<string, unknown> {
  const { thread, scoped } = params;
  return {
    threadId: thread.id,
    isNew: thread.isNew,
    ...(scoped.instanceId !== undefined && { instanceId: scoped.instanceId }),
  };
}

/**
 * Continue a turn that suspended on `approve:<callId>`. Body shape:
 *   { toolCallId: string, approved: boolean, reason?: string,
 *     namespaceId, resourceId | ownerId }
 *
 * Takes the thread's turn lease like a send (so an approve can't race a
 * new turn), answers 404 when the thread or the pending approval (looked
 * up in the pending-approval index by exact thread + call) is unknown,
 * then streams the resumed turn's events in the same SSE shape as the
 * user-task stream; an approval decided meanwhile, or approved after it
 * expired, ends the stream with an `error` frame naming why. The decision
 * is recorded with the authenticated actor, never the represented user.
 */
export function streamThreadApproval(deps: AgentGatewayDeps) {
  return async (
    req: Request,
    params: Record<string, string>,
    access?: ResolvedRouteAccess,
  ): Promise<Response> => {
    const id = params.id;
    const threadId = params.threadId;
    if (!id) return jsonError(400, "missing_id");
    if (!threadId) return jsonError(400, "missing_threadId");

    const parsed = parseApprovalBody({
      req,
      body: await readJson<ApprovalRequest>(req),
    });
    if ("error" in parsed) return refusalResponse(parsed);
    const target =
      access?.kind === "protected"
        ? (access.target.value as ApprovalRouteTargetValue | RemoteApprovalResumeUnsupported | null)
        : null;
    if (target && "kind" in target && target.kind === "remote-approval-resume-unsupported") {
      return jsonError(
        501,
        "resume_unsupported",
        `Approve this request directly at ${target.endpoint}; coordinator approval relay awaits the act-for identity contract.`,
      );
    }
    const authorized = target && !("kind" in target) ? target : null;
    const entry = authorized?.approval ?? null;
    if (!authorized || !entry || entry.toolCallId !== parsed.toolCallId)
      return jsonError(404, "approval_not_found");
    if (!entry.requestContext) return jsonError(403, "forbidden");
    const currentActor = requestPrincipal(req);
    if (!currentActor) return jsonError(403, "forbidden");
    const represented = entry.requestContext.effective ?? entry.requestContext.actor;
    if (
      entry.elevated !== false &&
      currentActor.kind !== "operator" &&
      ((currentActor.kind === entry.requestContext.actor.kind &&
        currentActor.id === entry.requestContext.actor.id) ||
        (currentActor.kind === represented.kind && currentActor.id === represented.id))
    ) {
      return jsonError(403, "forbidden");
    }
    const effectiveRef = entry.requestContext.effective ?? entry.requestContext.actor;
    const resolvedEffective = await deps.security?.resolvePrincipal(effectiveRef);
    const effectivePrincipal =
      resolvedEffective ??
      (entry.requestContext.actor.kind === "operator" && currentActor?.kind === "operator"
        ? currentActor
        : undefined);
    if (!effectivePrincipal) return jsonError(403, "forbidden");
    const scoped = await loadScopedAgent({
      deps,
      req,
      id,
      scope: {
        namespaceId: entry.namespaceId,
        ...(entry.resourceId !== null && entry.resourceId !== effectiveRef.id
          ? { ownerId: effectiveRef.id }
          : { resourceId: entry.resourceId ?? effectiveRef.id }),
      },
      invoking: true,
      authoritativeScope: true,
      authoritativeSecurityContext: entry.requestContext,
      ...(effectivePrincipal !== undefined && { effectivePrincipal }),
    });
    if (scoped instanceof Response) return scoped;

    const lease = await acquireTurnLease({
      deps,
      key: { namespaceId: scoped.namespaceId, threadId },
    });
    if (lease instanceof Response) return lease;
    try {
      const thread = await openOwnedThread({
        scoped,
        threadId,
        create: false,
        securityContext: entry.requestContext,
      });
      if (thread instanceof Response) {
        await lease.release();
        return thread;
      }
      if (!thread.resumeStream) {
        await lease.release();
        return jsonError(
          501,
          "resume_unsupported",
          "This agent backend doesn't support approval resume.",
        );
      }
      // Approval resumes continue the suspended run's one durable stream:
      // the turn id and sequence space never restart at the approval call.
      const turnId = entry.workflowId;
      const runId = entry.workflowId;
      if (thread.pendingApprovals) {
        const pending = await thread.pendingApprovals();
        const currentEntry = pending.find((p) => p.toolCallId === parsed.toolCallId);
        if (!currentEntry) {
          await lease.release();
          return jsonError(404, "approval_not_found");
        }
        if (!sameApprovalSecurityBoundary(authorized.expected, currentEntry)) {
          await lease.release();
          return jsonError(409, "approval_changed");
        }
      }
      const out = thread.resumeStream(
        parsed.toolCallId,
        {
          approved: parsed.approved,
          by: currentActor.id,
          byPrincipal: { kind: currentActor.kind, id: currentActor.id },
          ...(parsed.reason !== undefined && { reason: parsed.reason }),
        },
        {
          expectedApproval: authorized.expected,
          ...(lease.fence !== undefined && { fence: lease.fence }),
        },
      );
      const stream = deps.turnStreams.start({
        id: turnId,
        owner: turnOwner({ scoped, threadId }),
        out,
        meta: { ...threadMetaOf({ thread, scoped }), turnId },
        announce: true,
        runId,
        continuation: true,
        onSettled: () => lease.release(),
      });
      await stream.ready;
      return deps.turnStreams.respond({
        stream,
        fromSeq: stream.firstSeq,
        onDisconnect: "detach",
      });
    } catch (err) {
      await lease.release();
      return internalError({ code: "resume_failed", err });
    }
  };
}

interface ApprovalRequest {
  readonly toolCallId?: unknown;
  readonly approved?: unknown;
  readonly reason?: unknown;
  readonly namespaceId?: unknown;
  readonly resourceId?: unknown;
  readonly ownerId?: unknown;
}

interface ParsedApproval extends ScopeFields {
  readonly toolCallId: string;
  readonly approved: boolean;
  readonly reason?: string;
}

function parseApprovalBody(params: {
  readonly req: Request;
  readonly body: ApprovalRequest | null;
}): ParsedApproval | RequestRefusal {
  const { body } = params;
  if (!body) return { error: "missing_body", status: 400 };
  if (typeof body.toolCallId !== "string" || body.toolCallId.length === 0) {
    return { error: "missing_toolCallId", status: 400 };
  }
  if (typeof body.approved !== "boolean") return { error: "missing_approved", status: 400 };
  const scope = parseScopeFields(body);
  if ("error" in scope) return { error: scope.error, status: 400 };
  const reason = typeof body.reason === "string" ? body.reason : undefined;
  return {
    toolCallId: body.toolCallId,
    approved: body.approved,
    ...scope,
    ...(reason !== undefined && { reason }),
  };
}

/**
 * `GET /api/agents/:id/threads/:threadId/approvals` — the approvals the
 * thread's turns are suspended on (from the pending-approval index), so a
 * client that reconnects can show the approval prompt again.
 */
export function listThreadApprovals(deps: AgentGatewayDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const opened = await openThreadFromQuery({ deps, req, params });
    if (opened instanceof Response) return opened;
    const pending = (await opened.thread.pendingApprovals?.()) ?? [];
    const body: ThreadApprovalsResponse = {
      approvals: pending.map(toPendingApprovalDto),
    };
    return json(200, body);
  };
}

export function toPendingApprovalDto(p: PendingApproval): PendingApprovalDto {
  return {
    toolCallId: p.toolCallId,
    toolName: p.toolName,
    input: p.input,
    elevated: p.elevated,
    requestedAt: p.requestedAt,
    expiresAt: p.expiresAt,
    status: p.status,
  };
}

function awaitingApproval409(pending: ReadonlyArray<PendingApproval>): Response {
  return json(409, {
    error: "approval_pending",
    message: "A turn on this thread is waiting for approval; approve or reject it first.",
    approvals: pending.map(toPendingApprovalDto),
  });
}

/** The answer for an approval-flow error, or null for any other error. */
function approvalError(err: unknown): Response | null {
  if (err instanceof ThreadAwaitingApprovalError) return awaitingApproval409(err.pending);
  if (err instanceof ApprovalNotFoundError) return jsonError(404, "approval_not_found");
  if (err instanceof ApprovalAlreadyDecidedError) return jsonError(409, "approval_already_decided");
  if (err instanceof ApprovalBoundaryConflictError) return jsonError(409, "approval_changed");
  if (err instanceof ApprovalExpiredError) return jsonError(410, "approval_expired");
  if (err instanceof ApprovalNotReadyError) {
    return jsonError(409, "approval_not_ready", "The turn is not ready for a decision yet; retry.");
  }
  if (err instanceof TurnKeyConflictError) return turnKeyConflict();
  return null;
}

function turnKeyConflict(): Response {
  return jsonError(
    422,
    "idempotency_key_mismatch",
    "This turn key was already used for a different message.",
  );
}
