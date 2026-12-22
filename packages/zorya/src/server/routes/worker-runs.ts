// ---------------------------------------------------------------------------
// `POST /api/worker-protocol/start-run`: a worker starts a run it drives in
// its own process (`worker.run`, an agent task).
//
//   { workerId, workflowName, version?, workflowId, input?, namespace?, runSource? }
//     → 200 { workflowId, existing? }
//     → 409 workflow_not_advertised (the worker does not advertise it)
//     → 403 run_start_refused       (the security policy refused the worker)
//
// `POST /api/worker-protocol/start-local-run`: an application records a run
// it drives itself (`ZoryaRunner`); no advertisement is required.
//
//   { workflowName, version?, workflowId, workflowType?, startToken, input?, namespace?, metadata? }
//     → 200 { workflowId, existing? }
//     → 403 run_start_refused | 409 workflow_id_conflict
// ---------------------------------------------------------------------------

import type { RunSecurityContext } from "@promin/workflow";
import { HttpError, json } from "../router.ts";
import { parseBody } from "../request-validation.ts";
import { StartLocalRunRequestSchema, StartWorkerRunRequestSchema } from "../api-types.ts";
import { requestRunSecurityContext } from "../security/request-principal.ts";
import {
  RunStartRefusedError,
  WorkflowIdConflictError,
  WorkflowNotAdvertisedError,
} from "../services/workflows/errors.ts";
import type { TriggerResult } from "../services/workflows/index.ts";

export type StartWorkerRun = (params: {
  readonly workerId: string;
  readonly workflowName: string;
  readonly version?: string;
  readonly workflowId: string;
  readonly input?: unknown;
  readonly namespace?: string;
  readonly runSource?: "api" | "agent";
  readonly securityContext?: RunSecurityContext;
}) => Promise<TriggerResult>;

export function startWorkerRun(start: StartWorkerRun) {
  return async (req: Request): Promise<Response> => {
    const body = await parseBody({ req, schema: StartWorkerRunRequestSchema });
    const securityContext = requestRunSecurityContext(req);
    try {
      const result = await start({
        workerId: body.workerId,
        workflowName: body.workflowName,
        workflowId: body.workflowId,
        ...(body.version !== undefined && { version: body.version }),
        ...(body.input !== undefined && { input: body.input }),
        ...(body.namespace !== undefined && { namespace: body.namespace }),
        ...(body.runSource !== undefined && { runSource: body.runSource }),
        ...(securityContext !== undefined && { securityContext }),
      });
      return json(200, result);
    } catch (err) {
      if (err instanceof WorkflowNotAdvertisedError) {
        throw new HttpError({ status: 409, code: "workflow_not_advertised", message: err.message });
      }
      if (err instanceof RunStartRefusedError) {
        throw new HttpError({ status: 403, code: "run_start_refused", message: err.message });
      }
      throw err;
    }
  };
}

export type StartLocalRun = (params: {
  readonly workflowName: string;
  readonly version?: string;
  readonly workflowId: string;
  readonly workflowType?: string;
  readonly input?: unknown;
  readonly namespace?: string;
  readonly metadata?: Record<string, unknown>;
  readonly securityContext?: RunSecurityContext;
  readonly startToken: string;
}) => Promise<TriggerResult>;

export function startLocalRun(start: StartLocalRun) {
  return async (req: Request): Promise<Response> => {
    const body = await parseBody({ req, schema: StartLocalRunRequestSchema });
    const securityContext = requestRunSecurityContext(req);
    try {
      return json(
        200,
        await start({ ...body, ...(securityContext !== undefined && { securityContext }) }),
      );
    } catch (err) {
      if (err instanceof RunStartRefusedError) {
        throw new HttpError({ status: 403, code: "run_start_refused", message: err.message });
      }
      if (err instanceof WorkflowIdConflictError) {
        throw new HttpError({ status: 409, code: "workflow_id_conflict", message: err.message });
      }
      throw err;
    }
  };
}
