// ---------------------------------------------------------------------------
// Workflow advertisement routes. Workers advertise the workflows (and
// versions) they host on start and then periodically; an advertisement not
// refreshed within the registry's TTL expires.
//
// POST   /api/advertisements             — upsert for a worker (body: { workerId, workflows })
// DELETE /api/advertisements/:workerId   — remove
// GET    /api/advertisements             — list live entries (debugging)
// POST   /api/worker-protocol/presence/:workerId
//                                         — periodic presence: heartbeat the
//                                           registry and refresh the
//                                           advertisement in place
// ---------------------------------------------------------------------------

import { json } from "../router.ts";
import { parseBody, parseParams } from "../request-validation.ts";
import { UpsertAdvertisementsRequestSchema, WorkerParamsSchema } from "../api-types.ts";
import type { WorkerRegistry, WorkflowAdvertisementRegistry } from "@promin/workflow/distributed";

export function upsertAdvertisements(registry: WorkflowAdvertisementRegistry) {
  return async (req: Request): Promise<Response> => {
    const { workerId, workflows } = await parseBody({
      req,
      schema: UpsertAdvertisementsRequestSchema,
    });
    await registry.upsert({
      workerId,
      workflows: workflows.map((wf) => ({
        name: wf.name,
        steps: wf.steps.map((s) => ({
          name: s.name,
          kind: s.kind,
          dependsOn: s.dependsOn,
          ...(s.needs !== undefined && { needs: s.needs }),
          ...(s.priority !== undefined && { priority: s.priority }),
        })),
        ...(wf.version !== undefined && { version: wf.version }),
        ...(wf.sampleInput !== undefined && { sampleInput: wf.sampleInput }),
      })),
    });
    return json(200, { ok: true });
  };
}

export function removeAdvertisements(registry: WorkflowAdvertisementRegistry) {
  return async (_req: Request, params: Record<string, string>): Promise<Response> => {
    const { workerId } = parseParams({ params, schema: WorkerParamsSchema });
    await registry.remove(workerId);
    return json(200, { ok: true });
  };
}

export function listAdvertisements(registry: WorkflowAdvertisementRegistry) {
  return async (): Promise<Response> => {
    const entries = await registry.list();
    return json(200, { entries });
  };
}

/**
 * A worker's periodic presence, by primary key: bump its registry
 * heartbeat and re-stamp its advertisement, rewriting neither. Answers
 * `{ registered, advertised }`; a false one (the worker was declared
 * dead, retired, or its advertisement expired or was withdrawn) tells the
 * worker to register and advertise in full again.
 */
export function touchPresence(params: {
  workerRegistry: WorkerRegistry;
  advertisements: WorkflowAdvertisementRegistry | undefined;
}) {
  return async (_req: Request, routeParams: Record<string, string>): Promise<Response> => {
    const { workerId } = parseParams({ params: routeParams, schema: WorkerParamsSchema });
    const together = await params.advertisements?.touchWithHeartbeat?.({
      workerId,
      registry: params.workerRegistry,
    });
    if (together) return json(200, together);
    const registered = await params.workerRegistry.heartbeat(workerId);
    const advertised = params.advertisements ? await params.advertisements.touch(workerId) : true;
    return json(200, { registered, advertised });
  };
}
