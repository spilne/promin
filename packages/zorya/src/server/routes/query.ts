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
// credential covers the run namespace.
// Workers without handlers for the run reply `{ hosted: false }`; a worker
// with handlers answers with them, saying whether it holds the run now
// (`live`) or keeps a suspended run's handlers, and when its execution
// took the run's lock (`openedAtMs`, storage clock). The first live answer
// wins. Without one, once every worker has answered (or the timeout
// passes), the run's status decides: an ended run has no live handlers
// (404), otherwise the latest suspended host answers. If none host the
// workflow → 404.
// ---------------------------------------------------------------------------

import type { WorkerWebSocketServer } from "../services/worker-ws-server.ts";
import {
  SystemWallClock,
  isTerminalWorkflowStatus,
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
  /** Run identity and status, used for namespace routing and suspended handlers. */
  readonly storage: WorkflowStorage;
  /** Time source for the overall query timeout. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
}

/** A worker's answer to `query`. */
interface QueryReply {
  readonly hosted: boolean;
  /** The worker holds the run now (absent: treated as live). */
  readonly live?: boolean;
  readonly openedAtMs?: number;
  readonly result?: unknown;
  /** The handler threw. */
  readonly error?: string;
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

    let live: QueryReply | undefined;
    const suspended: QueryReply[] = [];
    let transportError: Error | undefined;
    let answered = 0;
    let timeoutHandle: TimerHandle | undefined;

    await Promise.race([
      new Promise<void>((resolve) => {
        // The body (up to 1 MiB) is encoded once for every worker.
        const replies = workerWs.requestEach<QueryReply>({
          workerIds: workers,
          cmd: "query",
          args: { workflowId, name: body.name, args: body.args },
          timeoutMs,
        });
        const settle = () => {
          answered++;
          if (answered >= workers.length) resolve();
        };
        for (const { reply: pending } of replies) {
          pending
            .then((reply) => {
              if (live) return;
              if (reply.hosted && reply.live !== false) {
                live = reply;
                resolve();
                return;
              }
              if (reply.hosted) suspended.push(reply);
              settle();
            })
            .catch((err: Error) => {
              // Not connected, timed out, or a reply with ok: false.
              transportError ??= err;
              settle();
            });
        }
      }),
      new Promise<void>((resolve) => {
        timeoutHandle = clock.setTimeout(() => resolve(), timeoutMs);
      }),
    ]);
    timeoutHandle?.clear();

    const chosen = live ?? (await latestSuspended({ storage, workflowId, suspended }));
    if (chosen) {
      if (chosen.error !== undefined) return jsonError(500, "query_handler_error", chosen.error);
      return json(200, { result: chosen.result });
    }
    if (answered >= workers.length) {
      if (transportError && suspended.length === 0) {
        return jsonError(500, "query_handler_error", transportError.message);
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

/**
 * Among suspended hosts, the one whose execution took the run's lock last
 * — unless the run has ended, when every suspended host's handlers are
 * stale.
 */
async function latestSuspended(params: {
  storage: Pick<WorkflowStorage, "loadWorkflowStatus"> | undefined;
  workflowId: string;
  suspended: readonly QueryReply[];
}): Promise<QueryReply | undefined> {
  const { storage, workflowId, suspended } = params;
  if (suspended.length === 0) return undefined;
  if (storage) {
    const status = await storage.loadWorkflowStatus(workflowId);
    if (!status || isTerminalWorkflowStatus(status.status)) return undefined;
  }
  let best: QueryReply | undefined;
  for (const reply of suspended) {
    if (!best || (reply.openedAtMs ?? -Infinity) > (best.openedAtMs ?? -Infinity)) best = reply;
  }
  return best;
}
