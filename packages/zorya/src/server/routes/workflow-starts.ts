// ---------------------------------------------------------------------------
// Worker-protocol endpoints for the WorkflowStartQueue. Workers that host a
// workflow claim its starts here, keep each claim alive while they drive the
// run, then complete it (the run ended or suspended) or release it (the run
// is locked elsewhere, the worker is stopping). Heartbeat, complete and
// release carry the claim token from the claim (JSON body `{ claimToken }`).
//
//   POST /api/worker-protocol/claim-starts            { workflowSpecs, workerId?, limit?, claimId? }
//                                                     → { starts, reclaimAfterMs }
//   POST /api/worker-protocol/heartbeat-start/:id     { claimToken }           → { ok }
//   POST /api/worker-protocol/complete-start/:id      { claimToken }           → { ok }
//   POST /api/worker-protocol/release-start/:id       { claimToken, delayMs? } → { ok }
//   GET  /api/worker-protocol/starts?limit=           (debugging; oldest first, ≤ 500)
//
// A start names the run, not its input: the worker drives the stored run
// with the input stored on it.
// ---------------------------------------------------------------------------

import { z } from "zod";
import { json } from "../router.ts";
import { parseBody, parseParams, parseQuery } from "../request-validation.ts";
import {
  ClaimStartsRequestSchema,
  limitQuery,
  ReleaseStartRequestSchema,
  StartClaimRequestSchema,
  StartParamsSchema,
} from "../api-types.ts";
import type {
  WorkflowStartClaimRef,
  WorkflowStartQueue,
  WorkflowStartRecord,
} from "@promin/workflow/distributed";

interface WorkerClaimScope {
  readonly workerId: string;
  readonly namespaces?: readonly string[];
}

/**
 * `POST /api/worker-protocol/claim-starts`. `onClaimed` hears every claimed
 * start (the wake-ups stop following up on it).
 */
export function claimWorkflowStarts(
  queue: WorkflowStartQueue,
  onClaimed?: (starts: ReadonlyArray<{ readonly workflowId: string }>) => void,
  authorize?: (start: WorkflowStartRecord) => boolean | Promise<boolean>,
  canClaim?: (params: {
    readonly start: WorkflowStartRecord;
    readonly workerId: string | undefined;
    /** The worker's spec for the start's workflow asks for the durable agent stream. */
    readonly agentStream: boolean;
  }) => boolean | Promise<boolean>,
  namespaceScope?: (req: Request) => readonly string[] | undefined,
) {
  return async (req: Request): Promise<Response> => {
    const { workflowSpecs, workerId, limit, claimId } = await parseBody({
      req,
      schema: ClaimStartsRequestSchema,
    });
    if (workflowSpecs.length === 0) {
      return json(200, { starts: [], reclaimAfterMs: queue.reclaimAfterMs });
    }
    const namespaces = namespaceScope?.(req);
    const agentStreamWorkflows = new Set(
      workflowSpecs.filter((s) => s.agentStream).map((s) => s.name),
    );
    const claimed = await queue.claim({
      workflowSpecs: workflowSpecs.map(({ name, versions }) => ({ name, versions })),
      ...(namespaces !== undefined && { namespaces }),
      ...(workerId !== undefined && { workerId }),
      ...(claimId !== undefined && { claimId }),
      limit: limit ?? 10,
    });
    const starts: WorkflowStartRecord[] = [];
    for (const start of claimed) {
      let allowed = true;
      if (authorize) {
        try {
          allowed = await authorize(start);
        } catch {
          // Storage/policy infrastructure failed before it could persist a
          // terminal denial. Return the claim to the queue; never expose it
          // to this worker and never silently consume the only start.
          if (start.claimToken !== undefined) {
            await queue.release({ id: start.id, claimToken: start.claimToken }).catch(() => false);
          }
          continue;
        }
      }
      if (allowed) {
        let compatible = true;
        if (canClaim) {
          try {
            compatible = await canClaim({
              start,
              workerId,
              agentStream: agentStreamWorkflows.has(start.workflowName),
            });
          } catch {
            compatible = false;
          }
        }
        if (compatible) {
          starts.push(start);
          continue;
        }
        if (start.claimToken !== undefined) {
          await queue.release({ id: start.id, claimToken: start.claimToken }).catch(() => false);
        }
        continue;
      }
      // The run guard terminalized the denied run. Consume this fenced
      // start so it cannot be reclaimed and retried forever.
      if (start.claimToken !== undefined) {
        await queue.complete({ id: start.id, claimToken: start.claimToken }).catch(() => false);
      }
    }
    if (starts.length > 0) onClaimed?.(starts);
    // The reclaim window, so the worker keeps its claim heartbeat under it.
    return json(200, { starts, reclaimAfterMs: queue.reclaimAfterMs });
  };
}

/** `POST /api/worker-protocol/heartbeat-start/:id` — `{ ok: false }` once the claim is lost. */
export function heartbeatWorkflowStart(
  queue: WorkflowStartQueue,
  workerScope?: (req: Request) => WorkerClaimScope | undefined,
) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const scope = workerScope?.(req);
    return json(200, {
      ok: await queue.heartbeat({
        ...(await readClaimRef({ req, params })),
        ...(scope?.namespaces !== undefined && {
          namespaces: scope.namespaces,
        }),
        ...(scope?.workerId !== undefined && { claimedBy: scope.workerId }),
      }),
    });
  };
}

/** `POST /api/worker-protocol/complete-start/:id` — `{ ok: false }` when the token is stale. */
export function completeWorkflowStart(
  queue: WorkflowStartQueue,
  workerScope?: (req: Request) => WorkerClaimScope | undefined,
) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const scope = workerScope?.(req);
    return json(200, {
      ok: await queue.complete({
        ...(await readClaimRef({ req, params })),
        ...(scope?.namespaces !== undefined && {
          namespaces: scope.namespaces,
        }),
        ...(scope?.workerId !== undefined && { claimedBy: scope.workerId }),
      }),
    });
  };
}

/** `POST /api/worker-protocol/release-start/:id` — `{ ok: false }` when the token is stale. */
export function releaseWorkflowStart(
  queue: WorkflowStartQueue,
  workerScope?: (req: Request) => WorkerClaimScope | undefined,
) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const { id } = parseParams({ params, schema: StartParamsSchema });
    const body = await parseBody({ req, schema: ReleaseStartRequestSchema });
    const scope = workerScope?.(req);
    const ok = await queue.release({
      id,
      claimToken: body.claimToken,
      ...(scope?.namespaces !== undefined && { namespaces: scope.namespaces }),
      ...(scope?.workerId !== undefined && { claimedBy: scope.workerId }),
      ...(body.delayMs !== undefined && { delayMs: body.delayMs }),
      ...(body.error !== undefined && { error: body.error }),
    });
    return json(200, { ok });
  };
}

async function readClaimRef(args: {
  req: Request;
  params: Record<string, string>;
}): Promise<WorkflowStartClaimRef> {
  const { id } = parseParams({
    params: args.params,
    schema: StartParamsSchema,
  });
  const { claimToken } = await parseBody({
    req: args.req,
    schema: StartClaimRequestSchema,
  });
  return { id, claimToken };
}

const ListStartsQuerySchema = z.object({
  limit: limitQuery({ fallback: 100 }),
});

/** `GET /api/worker-protocol/starts?limit=` — the oldest `limit` starts (default 100, max 500). */
export function listWorkflowStarts(
  queue: WorkflowStartQueue,
  namespaceScope?: (req: Request) => readonly string[] | undefined,
) {
  return async (req: Request): Promise<Response> => {
    const { limit } = parseQuery({ req, schema: ListStartsQuerySchema });
    const namespaces = namespaceScope?.(req);
    const starts = await queue.list({
      limit,
      ...(namespaces !== undefined && { namespaces }),
    });
    return json(200, { starts: starts.map(redactClaimSecrets) });
  };
}

function redactClaimSecrets(start: WorkflowStartRecord): WorkflowStartRecord {
  const { claimToken: _claimToken, ...safe } = start;
  return safe;
}
