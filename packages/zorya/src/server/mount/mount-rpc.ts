// ---------------------------------------------------------------------------
// Worker plane over HTTP: `/rpc/storage` (workflow storage for workers that
// drive runs), `/rpc/worker` (the worker registry), and — with a queued
// layer on the workflows chain — `/api/advertisements` and the
// `/api/worker-protocol/*` start queue. The worker WebSocket (`/ws/worker`)
// is upgraded by the listener, not routed here.
// ---------------------------------------------------------------------------

import type { WorkflowStorage } from "@promin/workflow";
import type {
  StepQueue,
  WorkerRegistry,
  WorkflowAdvertisementRegistry,
  WorkflowStartQueue,
} from "@promin/workflow/distributed";
import {
  RUNNER_STORAGE_METHODS,
  createWorkerApiHandler,
  createWorkflowStorageHandler,
} from "@promin/workflow-remote";
import type { Router } from "../router.ts";
import type { StorageCaller, WorkerCredentialScope } from "./mount-auth.ts";
import type { RunSecurityContext } from "@promin/workflow";
import type { StorageMethod, WorkerMethod } from "@promin/workflow-remote";
import {
  listAdvertisements,
  removeAdvertisements,
  touchPresence,
  upsertAdvertisements,
} from "../routes/advertisements.ts";
import {
  claimWorkflowStarts,
  completeWorkflowStart,
  heartbeatWorkflowStart,
  listWorkflowStarts,
  releaseWorkflowStart,
} from "../routes/workflow-starts.ts";
import {
  startLocalRun,
  startWorkerRun,
  type StartLocalRun,
  type StartWorkerRun,
} from "../routes/worker-runs.ts";

export function mountRpc(params: {
  readonly router: Router;
  readonly storage: WorkflowStorage;
  readonly workerRegistry: WorkerRegistry;
  readonly stepQueue?: StepQueue | undefined;
  readonly advertisements: WorkflowAdvertisementRegistry | undefined;
  /** The queued layer's start queue, when the chain has one. */
  readonly workflowStarts: WorkflowStartQueue | undefined;
  /** Who is calling `/rpc/storage` (see `AuthPlanes.storageCaller`). */
  readonly storageCaller: (req: Request) => StorageCaller | undefined;
  readonly workerScope?: (req: Request) => WorkerCredentialScope | undefined;
  readonly auditWorkerCall?: (params: {
    readonly workerId: string;
    readonly namespace: string | undefined;
    readonly surface: "storage" | "registry" | "starts" | "steps";
    readonly method: string;
    readonly allowed: boolean;
  }) => Promise<void>;
  /** Hears claimed starts (the worker wake-ups). */
  readonly onStartsClaimed?: (starts: ReadonlyArray<{ readonly workflowId: string }>) => void;
  /** Reauthorize a claimed start before it is exposed to a worker. */
  readonly authorizeWorkerStart?: (workflowId: string) => Promise<boolean>;
  /** Refuse/release starts that require a protocol this worker lacks. */
  readonly canWorkerClaim?: (params: {
    readonly workflowId: string;
    readonly workerId: string | undefined;
    readonly agentStream: boolean;
  }) => Promise<boolean>;
  /** Start a run a worker drives itself (the queued layer's `startForWorker`). */
  readonly startWorkerRun?: StartWorkerRun;
  /** Record a run an application drives itself (`startForRunner`). */
  readonly startLocalRun?: StartLocalRun;
  /** Reauthorize a worker immediately before it takes a run lock. */
  readonly authorizeWorkerLock?: (workflowId: string) => Promise<boolean>;
  /** Validate inherited identity on remote child creation. */
  readonly authorizeWorkerChild?: (params: {
    readonly workflowId: string;
    readonly parentWorkflowId: string;
    readonly namespace?: string;
    readonly securityContext?: RunSecurityContext;
  }) => Promise<boolean>;
}): void {
  const { router, advertisements, workflowStarts, storageCaller } = params;

  // Worker keys reach only what a runner needs. Operator credentials never
  // receive a raw storage backdoor; admin mutations use audited API routes.
  const storageHandler = createWorkflowStorageHandler(params.storage, {
    allow: ({ method }) => RUNNER_STORAGE_METHODS.has(method),
    authorize: async ({ method, params: rpcParams, req }) => {
      const caller = storageCaller(req);
      if (!caller) return false;
      const scope = params.workerScope?.(req);
      if (caller === "worker" && scope) {
        const namespace = await rpcNamespace(params.storage, rpcParams);
        const allowed =
          (!scope.capabilities || scope.capabilities.includes("storage")) &&
          (!scope.namespaces ||
            scope.namespaces.includes("*") ||
            (namespace !== undefined && scope.namespaces.includes(namespace))) &&
          (!FENCED_WORKER_WRITES.has(method) || hasFenceGuard(rpcParams));
        await audit(params, scope, "storage", method, namespace, allowed);
        if (!allowed) return false;
      }
      const record = rpcParams as Record<string, unknown>;
      if (method === "tryLock" || method === "tryLockAndLoad") {
        const workflowId = record.workflowId;
        return (
          typeof workflowId === "string" &&
          (params.authorizeWorkerLock ? params.authorizeWorkerLock(workflowId) : true)
        );
      }
      if (method === "createWorkflow") {
        const workflowId = record.workflowId;
        const parentWorkflowId = record.parentWorkflowId;
        if (typeof workflowId !== "string" || typeof parentWorkflowId !== "string") return false;
        return params.authorizeWorkerChild
          ? params.authorizeWorkerChild({
              workflowId,
              parentWorkflowId,
              ...(typeof record.namespace === "string" && {
                namespace: record.namespace,
              }),
              ...(record.securityContext !== undefined && {
                securityContext: record.securityContext as RunSecurityContext,
              }),
            })
          : true;
      }
      return true;
    },
  });
  router.route({
    method: "POST",
    path: "/rpc/storage",
    access: { kind: "worker" },
    handler: (req) => storageHandler(req),
  });

  // Every worker registers and heartbeats here, whatever it runs; the
  // Workers page reads the same registry.
  const stepMethods = new Set<WorkerMethod>(["claim", "release", "complete", "fail", "heartbeat"]);
  const workerHandler = createWorkerApiHandler({
    ...(params.stepQueue && { stepQueue: params.stepQueue }),
    workerRegistry: params.workerRegistry,
    // Fleet maintenance is an operator action, never a worker-key action.
    allow: ({ method, req }) => {
      if (method === "detectDeadWorkers" || method === "gcWorkers") return false;
      const scope = params.workerScope?.(req);
      if (stepMethods.has(method)) {
        if (!scope) return true;
        // A step queue has no namespace filter. Never widen a restricted worker's access.
        return (
          scope.capabilities?.includes("steps") === true &&
          (!scope.namespaces || scope.namespaces.includes("*"))
        );
      }
      return !scope?.capabilities || scope.capabilities.includes("registry");
    },
    authorize: async ({ method, params: rpcParams, req }) => {
      const scope = params.workerScope?.(req);
      const record = (rpcParams ?? {}) as Record<string, unknown>;
      const step = stepMethods.has(method);
      const identity = workerIdentityFor(method, record);
      let allowed = !scope || identity === undefined || identity === scope.workerId;
      if (step && method !== "claim") {
        const { taskId, claimToken } = record;
        if (typeof taskId !== "string" || typeof claimToken !== "string" || !claimToken)
          allowed = false;
        else if (scope) {
          const task = await params.stepQueue?.get(taskId);
          if (task?.claimToken === claimToken && task.claimedBy !== scope.workerId) allowed = false;
        }
      }
      if (scope)
        await audit(params, scope, step ? "steps" : "registry", method, undefined, allowed);
      return allowed;
    },
  });
  router.route({
    method: "POST",
    path: "/rpc/worker",
    access: { kind: "worker" },
    handler: (req) => workerHandler(req),
  });
  router.route({
    method: "POST",
    path: "/api/worker-protocol/presence/:workerId",
    access: { kind: "worker" },
    handler: scopedWorkerHandler(
      params,
      "registry",
      "presence",
      ({ routeParams }) => routeParams.workerId,
      touchPresence({ workerRegistry: params.workerRegistry, advertisements }),
    ),
  });

  if (advertisements) {
    router.route({
      method: "POST",
      path: "/api/advertisements",
      access: { kind: "worker" },
      handler: scopedWorkerHandler(
        params,
        "registry",
        "advertise",
        async ({ req }) => workerIdFromBody(req),
        upsertAdvertisements(advertisements),
      ),
    });
    router.route({
      method: "DELETE",
      path: "/api/advertisements/:workerId",
      access: { kind: "worker" },
      handler: scopedWorkerHandler(
        params,
        "registry",
        "remove-advertisement",
        ({ routeParams }) => routeParams.workerId,
        removeAdvertisements(advertisements),
      ),
    });
    router.route({
      method: "GET",
      path: "/api/advertisements",
      access: { kind: "worker" },
      handler: scopedWorkerHandler(
        params,
        "registry",
        "list-advertisements",
        () => undefined,
        listAdvertisements(advertisements),
      ),
    });
  }

  if (params.startWorkerRun) {
    router.route({
      method: "POST",
      path: "/api/worker-protocol/start-run",
      access: { kind: "worker" },
      handler: scopedWorkerHandler(
        params,
        "starts",
        "start-run",
        async ({ req }) => workerIdFromBody(req),
        startWorkerRun(params.startWorkerRun),
        namespaceInScope,
      ),
    });
  }

  if (params.startLocalRun) {
    router.route({
      method: "POST",
      path: "/api/worker-protocol/start-local-run",
      access: { kind: "worker" },
      handler: scopedWorkerHandler(
        params,
        "starts",
        "start-local-run",
        () => undefined,
        startLocalRun(params.startLocalRun),
        namespaceInScope,
      ),
    });
  }

  if (workflowStarts) {
    router.route({
      method: "POST",
      path: "/api/worker-protocol/claim-starts",
      access: { kind: "worker" },
      handler: scopedWorkerHandler(
        params,
        "starts",
        "claim-starts",
        async ({ req }) => workerIdFromBody(req),
        claimWorkflowStarts(
          workflowStarts,
          params.onStartsClaimed,
          params.authorizeWorkerStart
            ? (start) => params.authorizeWorkerStart!(start.workflowId)
            : undefined,
          params.canWorkerClaim
            ? ({ start, workerId, agentStream }) =>
                params.canWorkerClaim!({ workflowId: start.workflowId, workerId, agentStream })
            : undefined,
          (req) => params.workerScope?.(req)?.namespaces,
        ),
        undefined,
        true,
      ),
    });
    router.route({
      method: "POST",
      path: "/api/worker-protocol/heartbeat-start/:id",
      access: { kind: "worker" },
      handler: scopedWorkerHandler(
        params,
        "starts",
        "heartbeat-start",
        () => undefined,
        heartbeatWorkflowStart(workflowStarts, (req) => params.workerScope?.(req)),
      ),
    });
    router.route({
      method: "POST",
      path: "/api/worker-protocol/complete-start/:id",
      access: { kind: "worker" },
      handler: scopedWorkerHandler(
        params,
        "starts",
        "complete-start",
        () => undefined,
        completeWorkflowStart(workflowStarts, (req) => params.workerScope?.(req)),
      ),
    });
    router.route({
      method: "POST",
      path: "/api/worker-protocol/release-start/:id",
      access: { kind: "worker" },
      handler: scopedWorkerHandler(
        params,
        "starts",
        "release-start",
        () => undefined,
        releaseWorkflowStart(workflowStarts, (req) => params.workerScope?.(req)),
      ),
    });
    router.route({
      method: "GET",
      path: "/api/worker-protocol/starts",
      access: { kind: "worker" },
      handler: scopedWorkerHandler(
        params,
        "starts",
        "list-starts",
        () => undefined,
        listWorkflowStarts(workflowStarts, (req) => params.workerScope?.(req)?.namespaces),
      ),
    });
  }
}

const FENCED_WORKER_WRITES: ReadonlySet<StorageMethod> = new Set([
  "createWorkflow",
  "saveStepResult",
  "checkpointStep",
  "batchSaveStepResults",
  "saveStepFailure",
  "saveTaskResult",
  "saveTaskFailure",
  "completeWorkflow",
  "failWorkflow",
  "tripwireWorkflow",
  "suspendWorkflow",
  "setWorkflowMetadata",
  "releaseLock",
  "heartbeat",
  "startFreshRun",
  "appendEntry",
  "appendPendingEntry",
  "completePendingEntry",
  "discardJournalEntries",
  "saveStepAttempt",
  "saveStepProgress",
  "beginCompensation",
  "saveStepCompensation",
  "appendStreamChunk",
]);

function hasFenceGuard(value: unknown): boolean {
  const guard = (value as { guard?: { fenceToken?: unknown } } | undefined)?.guard;
  return typeof guard?.fenceToken === "string" && guard.fenceToken.length > 0;
}

function workerIdentityFor(
  method: WorkerMethod,
  record: Record<string, unknown>,
): string | undefined {
  if (
    method === "claim" ||
    method === "registerWorker" ||
    method === "heartbeatWorker" ||
    method === "drainWorker" ||
    method === "deregisterWorker"
  ) {
    return typeof record.workerId === "string" ? record.workerId : undefined;
  }
  return undefined;
}

type RpcMountParams = Parameters<typeof mountRpc>[0];

async function audit(
  params: RpcMountParams,
  scope: WorkerCredentialScope,
  surface: "storage" | "registry" | "starts" | "steps",
  method: string,
  namespace: string | undefined,
  allowed: boolean,
): Promise<void> {
  await params.auditWorkerCall?.({
    workerId: scope.workerId,
    namespace,
    surface,
    method,
    allowed,
  });
}

function scopedWorkerHandler(
  mount: RpcMountParams,
  surface: "registry" | "starts",
  method: string,
  identity: (params: {
    req: Request;
    routeParams: Record<string, string>;
  }) => string | undefined | Promise<string | undefined>,
  handler: (req: Request, routeParams: Record<string, string>) => Response | Promise<Response>,
  extra?: (params: { req: Request; scope: WorkerCredentialScope }) => boolean | Promise<boolean>,
  identityRequired = false,
) {
  return async (req: Request, routeParams: Record<string, string>): Promise<Response> => {
    const scope = mount.workerScope?.(req);
    if (!scope) return handler(req, routeParams);
    const capabilityAllowed = !scope.capabilities || scope.capabilities.includes(surface);
    const claimedIdentity = await identity({ req, routeParams });
    const identityAllowed =
      claimedIdentity === scope.workerId || (!identityRequired && claimedIdentity === undefined);
    const extraAllowed = extra ? await extra({ req, scope }) : true;
    const allowed = capabilityAllowed && identityAllowed && extraAllowed;
    await audit(mount, scope, surface, method, undefined, allowed);
    if (!allowed)
      return new Response(JSON.stringify({ error: "worker_scope_denied" }), {
        status: 403,
        headers: { "content-type": "application/json" },
      });
    return handler(req, routeParams);
  };
}

/** A namespaced credential must name one of its namespaces. */
async function namespaceInScope(params: {
  req: Request;
  scope: WorkerCredentialScope;
}): Promise<boolean> {
  const { req, scope } = params;
  if (!scope.namespaces || scope.namespaces.includes("*")) return true;
  const body = (await req.clone().json()) as Record<string, unknown>;
  return typeof body.namespace === "string" && scope.namespaces.includes(body.namespace);
}

async function workerIdFromBody(req: Request): Promise<string | undefined> {
  const body = (await req.clone().json()) as Record<string, unknown>;
  return typeof body.workerId === "string" ? body.workerId : undefined;
}

async function rpcNamespace(storage: WorkflowStorage, value: unknown): Promise<string | undefined> {
  const record = (value ?? {}) as Record<string, unknown>;
  if (typeof record.namespace === "string") return record.namespace;
  if (typeof record.namespaceId === "string") return record.namespaceId;
  const recordWorkflowId = Array.isArray(record.records)
    ? (record.records.find(
        (item): item is { workflowId: string } =>
          typeof item === "object" && item !== null && typeof item.workflowId === "string",
      )?.workflowId ?? undefined)
    : undefined;
  const workflowId =
    typeof record.workflowId === "string"
      ? record.workflowId
      : typeof record.parentWorkflowId === "string"
        ? record.parentWorkflowId
        : recordWorkflowId;
  if (!workflowId) return undefined;
  const workflow = await storage.loadWorkflow(workflowId);
  return typeof workflow?.namespace === "string" ? workflow.namespace : undefined;
}
