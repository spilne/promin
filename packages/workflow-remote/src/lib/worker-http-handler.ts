// ---------------------------------------------------------------------------
// createWorkerApiHandler — server side of the distributed worker HTTP API.
//
// Wraps a StepQueue (and optionally a WorkerRegistry) into a fetch-compatible
// handler for cross-language workers. The handler accepts a single POST with
// a { method, params } body and dispatches to the matching queue / registry
// method. No routing, no middleware, no auth (put auth in front of it).
// Workers get no storage access: the coordinator writes step rows from the
// queue's claim-fenced outcome.
// ---------------------------------------------------------------------------

import type { StepQueue, WorkerRegistry } from "@promin/workflow/distributed";
import {
  WORKER_WIRE_CODEC,
  type WorkerMethod,
  type WorkerRpcRequest,
  type WorkerRpcResponse,
} from "./worker-wire.ts";

/**
 * Build a fetch-style handler that exposes `stepQueue` (and
 * `workerRegistry`) to remote workers. The returned function matches the `(req: Request) =>
 * Promise<Response>` signature that `Bun.serve`, `Deno.serve`, and most
 * edge runtimes accept.
 *
 * @example
 * ```ts
 * Bun.serve({
 *   port: 4001,
 *   fetch: createWorkerApiHandler({ stepQueue }),
 * });
 * ```
 */
export function createWorkerApiHandler(config: {
  /**
   * Optional StepQueue for the claim / settle methods. Without one, those
   * methods return a "step_queue_not_configured" error (a registry-only
   * handler, e.g. for workers that drive whole runs).
   */
  stepQueue?: StepQueue;
  /**
   * Optional WorkerRegistry. When provided, the handler dispatches
   * register/heartbeat/drain/deregister/list methods to it. Without one,
   * those methods return a "worker_registry_not_configured" error.
   */
  workerRegistry?: WorkerRegistry;
  /** Method-level authorization. Refused calls return 403 before dispatch. */
  allow?: (params: { method: WorkerMethod; req: Request }) => boolean;
  /** Parameter-aware authorization after decoding and before dispatch. */
  authorize?: (params: {
    method: WorkerMethod;
    params: unknown;
    req: Request;
  }) => boolean | Promise<boolean>;
}): (req: Request) => Promise<Response> {
  const { stepQueue, workerRegistry } = config;

  const requireQueue = (): StepQueue => {
    if (!stepQueue) throw new Error("step_queue_not_configured");
    return stepQueue;
  };

  const requireRegistry = async <T>(fn: (r: WorkerRegistry) => Promise<T>): Promise<T> => {
    if (!workerRegistry) {
      throw new Error("worker_registry_not_configured");
    }
    return fn(workerRegistry);
  };

  const dispatchers: Record<WorkerMethod, (params: any) => Promise<unknown>> = {
    // StepQueue
    claim: (p) => {
      if (typeof p?.workerId !== "string" || p.workerId === "") {
        throw new Error("claim requires a workerId");
      }
      return requireQueue().claim({
        workerId: p.workerId,
        limit: p.limit,
        capabilities: p.capabilities,
        stepNames: p.stepNames,
        versions: p.versions,
      });
    },
    release: (p) => requireQueue().release({ taskId: p.taskId, claimToken: p.claimToken }),
    complete: (p) =>
      requireQueue().complete({
        taskId: p.taskId,
        claimToken: p.claimToken,
        result: p.result,
        durationMs: p.durationMs,
        ...(p.stepMetadata !== undefined && { stepMetadata: p.stepMetadata }),
      }),
    fail: (p) =>
      requireQueue().fail({
        taskId: p.taskId,
        claimToken: p.claimToken,
        error: p.error,
        ...(p.errorTag !== undefined && { errorTag: p.errorTag }),
        durationMs: p.durationMs,
        ...(p.stepMetadata !== undefined && { stepMetadata: p.stepMetadata }),
      }),
    heartbeat: (p) =>
      requireQueue().heartbeat({
        taskId: p.taskId,
        claimToken: p.claimToken,
        ...(p.details !== undefined && { details: p.details }),
      }),
    // WorkerRegistry
    registerWorker: (p) =>
      requireRegistry((r) =>
        r.register({
          workerId: p.workerId,
          capabilities: p.capabilities ?? [],
          concurrency: p.concurrency ?? 1,
          metadata: p.metadata,
          ...(typeof p.incarnation === "string" && { incarnation: p.incarnation }),
        }),
      ),
    heartbeatWorker: (p) => requireRegistry((r) => r.heartbeat(p.workerId)),
    drainWorker: (p) => requireRegistry((r) => r.drain(p.workerId)),
    deregisterWorker: (p) => requireRegistry((r) => r.deregister(p.workerId)),
    listWorkers: (p) =>
      requireRegistry((r) =>
        r.list({
          ...(p?.status !== undefined && { status: p.status }),
          ...(p?.limit !== undefined && { limit: p.limit }),
          ...(p?.afterWorkerId !== undefined && { afterWorkerId: p.afterWorkerId }),
        }),
      ),
    detectDeadWorkers: (p) => requireRegistry((r) => r.detectDead(p?.timeoutMs ?? 30_000)),
    gcWorkers: (p) => requireRegistry((r) => r.gc({ retainMs: p.retainMs })),
  };

  return async (req) => {
    if (req.method !== "POST") {
      return jsonResponse({ ok: false, error: `Only POST is supported, got ${req.method}` }, 405);
    }

    let envelope: WorkerRpcRequest;
    try {
      const raw = (await req.json()) as { method: string; params: unknown };
      envelope = {
        method: raw.method as WorkerMethod,
        params: WORKER_WIRE_CODEC.decode(raw.params),
      };
    } catch (err) {
      return jsonResponse(
        { ok: false, error: `Invalid request body: ${(err as Error).message}` },
        400,
      );
    }

    const fn = dispatchers[envelope.method];
    if (!fn) {
      return jsonResponse({ ok: false, error: `Unknown method "${envelope.method}"` }, 404);
    }
    if (config.allow && !config.allow({ method: envelope.method, req })) {
      return jsonResponse(
        { ok: false, error: `Method "${envelope.method}" is not allowed for this caller` },
        403,
      );
    }
    if (config.authorize) {
      let authorized = false;
      try {
        authorized = await config.authorize({
          method: envelope.method,
          params: envelope.params,
          req,
        });
      } catch {
        authorized = false;
      }
      if (!authorized) {
        return jsonResponse(
          { ok: false, error: `Method "${envelope.method}" is not authorized for this caller` },
          403,
        );
      }
    }

    try {
      const result = await fn(envelope.params);
      return jsonResponse({ ok: true, result: WORKER_WIRE_CODEC.encode(result) }, 200);
    } catch (err) {
      return jsonResponse(
        { ok: false, error: err instanceof Error ? err.message : String(err) },
        500,
      );
    }
  };
}

function jsonResponse(body: WorkerRpcResponse, status: number): Response {
  return new Response(JSON.stringify(body), {
    status,
    headers: { "content-type": "application/json" },
  });
}
