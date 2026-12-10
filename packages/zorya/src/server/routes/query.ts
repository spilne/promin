// ---------------------------------------------------------------------------
// POST /api/runs/:id/query — invoke a workflow's in-memory query handler.
//
// Body: { name: string, args?: unknown, timeoutMs?: number (1..30000, default 5000) }
// Response (200): { result }
// Response (404): "no_handler" — workflow not running on any worker, or
//                  no handler with that name registered
// Response (504): "timeout" — no worker replied within the timeout
// Response (500): handler-throw "{ ok: false, error }" surfaced as 500
//
// The route broadcasts a `query` command to every connected worker whose
// credential covers the run namespace and
// returns the first `{ hosted: true, result }` reply. Workers not
// hosting the workflow reply `{ hosted: false }` quickly so the server
// can exit early once it has heard from every worker. If none host the
// workflow → 404.
// ---------------------------------------------------------------------------

import type { WorkerWebSocketServer } from "../services/worker-ws-server.ts";
import {
  SystemWallClock,
  type TimerHandle,
  type WallClock,
  type WorkflowStorage,
} from "@promin/workflow";
import { json, jsonError } from "../router.ts";
import { QueryRunRequestSchema } from "../api-types.ts";
import { parseBody, parseParams } from "../request-validation.ts";
import { RunParamsSchema } from "./runs.ts";

/** Query timeout when the body names none (ms). */
const DEFAULT_QUERY_TIMEOUT_MS = 5_000;

export interface QueryRouteDeps {
  readonly workerWs: WorkerWebSocketServer;
  readonly storage: WorkflowStorage;
  /** Time source for the overall query timeout. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
}

export function queryRun(deps: QueryRouteDeps) {
  const { workerWs, storage } = deps;
  const clock = deps.clock ?? SystemWallClock;
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const { id: workflowId } = parseParams({ params, schema: RunParamsSchema });
    const body = await parseBody({ req, schema: QueryRunRequestSchema });
    const timeoutMs = body.timeoutMs ?? DEFAULT_QUERY_TIMEOUT_MS;

    const state = await storage.loadWorkflow(workflowId);
    const workers = workerWs.workersForNamespace(state?.namespace);
    if (workers.length === 0) {
      return jsonError(
        404,
        "no_workers",
        "No workers connected — query handlers run inside live workflow bodies.",
      );
    }

    // Race every connected worker. The first `{ hosted: true }` reply
    // wins; `hosted: false` replies are ignored. Errors thrown by the
    // matching worker's handler propagate as 500.
    let resolved = false;
    let result: unknown;
    let error: Error | undefined;
    let notHostedCount = 0;
    let timeoutHandle: TimerHandle | undefined;

    await Promise.race([
      new Promise<void>((resolve) => {
        for (const workerId of workers) {
          workerWs
            .request<{ hosted: boolean; result?: unknown }>({
              workerId,
              cmd: "query",
              args: { workflowId, name: body.name, args: body.args },
              timeoutMs,
            })
            .then((reply) => {
              if (resolved) return;
              if (reply.hosted) {
                resolved = true;
                result = reply.result;
                resolve();
                return;
              }
              notHostedCount++;
              if (notHostedCount >= workers.length) resolve();
            })
            .catch((err: Error) => {
              if (resolved) return;
              // Handler-throw surfaces as a worker reply with ok: false,
              // which `request()` rethrows as Error. Keep the first one
              // we see so the response is meaningful when nothing else
              // matches.
              error = err;
              notHostedCount++;
              if (notHostedCount >= workers.length) resolve();
            });
        }
      }),
      new Promise<void>((resolve) => {
        timeoutHandle = clock.setTimeout(() => {
          if (!resolved) resolve();
        }, timeoutMs);
      }),
    ]);
    timeoutHandle?.clear();

    if (resolved) {
      return json(200, { result });
    }
    if (notHostedCount >= workers.length) {
      if (error) {
        return jsonError(500, "query_handler_error", error.message);
      }
      return jsonError(
        404,
        "no_handler",
        `No worker hosting "${workflowId}" or no handler "${body.name}" registered.`,
      );
    }
    return jsonError(504, "query_timeout", `Query timed out after ${timeoutMs}ms.`);
  };
}
