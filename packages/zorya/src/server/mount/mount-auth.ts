// ---------------------------------------------------------------------------
// Auth planes — which credentials each path needs.
//
// Every plane is authenticated; `insecure: true` is the only way to run a
// plane without keys:
//   - /api/*                    operator keys (`apiKeys`), except the public
//                               routes below
//   - GET /api/health, /api/ready  public (liveness / readiness probes)
//   - GET /metrics              operator keys (Prometheus exposition, when enabled)
//   - /api/signal-tokens/:id/describe, /complete
//                               public; the route checks the token bearer
//   - /ws/worker, /rpc/worker, /api/advertisements, /api/worker-protocol/*
//                               worker credentials (`remoteWorkers.credentials`)
//   - /rpc/storage              worker credentials, scoped to runner methods,
//                               namespaces and capabilities; operators denied
//   - /webhooks/*               per-source HMAC signature (checked by the route)
//   - /mcp/*, /ns/*/mcp/*       operator keys; the route then asks the
//                               `ScopeAuthorizer` for the tenant (or global) scope
// Keys travel only in `Authorization: Bearer <key>` (the worker WebSocket
// upgrade included) and are compared in constant time.
// ---------------------------------------------------------------------------

import { Auth, bearerToken } from "../auth.ts";
import { jsonError } from "../router.ts";
import type { PrincipalKind } from "../security/index.ts";
import { ZoryaInsecureConfigError, type Logger } from "../server-config.ts";
import { isWorkerWebSocketPath } from "../worker-plane.ts";

/** Only worker-plane credentials may call `/rpc/storage`. */
export type StorageCaller = Extract<PrincipalKind, "worker">;
export interface WorkerCredentialScope {
  readonly workerId: string;
  readonly namespaces?: ReadonlyArray<string>;
  readonly capabilities?: ReadonlyArray<"storage" | "registry" | "starts">;
}

export class AuthPlanes {
  /** Operator plane: `/api/*`. */
  readonly operator: Auth;
  /** Worker plane: `/ws/worker`, `/rpc/*`, advertisements, worker protocol. */
  readonly worker: Auth;
  private readonly operatorSecurity: boolean;
  private readonly workerCredentials: ReadonlyArray<
    WorkerCredentialScope & { readonly key: string }
  >;
  private readonly legacyWorkerKeyCount: number;

  constructor(params: {
    apiKeys: ReadonlyArray<string> | undefined;
    workerApiKeys: ReadonlyArray<string> | undefined;
    workerCredentials?: ReadonlyArray<WorkerCredentialScope & { readonly key: string }>;
    operatorSecurity?: boolean;
  }) {
    this.operator = new Auth({ apiKeys: params.apiKeys });
    this.workerCredentials = params.workerCredentials ?? [];
    this.legacyWorkerKeyCount = params.workerApiKeys?.length ?? 0;
    this.worker = new Auth({
      apiKeys: [
        ...(params.workerApiKeys ?? []),
        ...this.workerCredentials.map((entry) => entry.key),
      ],
    });
    this.operatorSecurity = params.operatorSecurity === true;
  }

  /**
   * Throw `ZoryaInsecureConfigError` unless every mounted plane has keys or
   * the operator opted into insecure mode; in insecure mode, warn about
   * each open plane.
   */
  assertConfigured(params: {
    remoteWorkers: boolean;
    insecure: boolean;
    operatorSecurity: boolean;
    logger: Logger;
  }): void {
    const open: string[] = [];
    if (!params.operatorSecurity && !this.operator.isEnabled) open.push("/api (apiKeys)");
    if (params.remoteWorkers && !this.worker.isEnabled) {
      open.push("worker planes /ws/worker, /rpc/* (remoteWorkers.credentials)");
    }
    if (open.length === 0) return;
    if (!params.insecure) {
      throw new ZoryaInsecureConfigError(
        `ZoryaServer: no API keys configured for ${open.join(" and ")}. ` +
          "Configure keys, or pass `insecure: true` (ZORYA_INSECURE=1 for the bundled server) " +
          "to run unauthenticated for local development.",
      );
    }
    params.logger.warn(
      "[zorya] WARNING: INSECURE MODE. These planes accept requests without credentials: " +
        `${open.join(", ")}. Anyone who can reach this port can read and change every run. ` +
        "Never expose this server outside local development.",
    );
  }

  /**
   * The 401 for a request that lacks the credentials its plane requires,
   * or undefined when it may proceed.
   */
  authenticate(params: { req: Request; path: string }): Response | undefined {
    const { req, path } = params;
    if (isPublicRoute({ method: req.method, path })) return undefined;
    if (path === "/rpc/storage") {
      return this.storageCaller(req) ? undefined : jsonError(401, "unauthorized_worker");
    }
    if (isWorkerPath(path)) {
      return this.worker.check(req) ? undefined : jsonError(401, "unauthorized_worker");
    }
    if (path.startsWith("/api/") || isMcpEndpointPath(path)) {
      return this.operator.check(req) ? undefined : jsonError(401, "unauthorized");
    }
    return undefined;
  }

  /**
   * Who is calling `/rpc/storage`. Operator credentials deliberately have no
   * raw storage backdoor; administrative actions go through audited API routes.
   */
  storageCaller(req: Request): StorageCaller | undefined {
    const token = bearerToken(req);
    if (this.worker.isEnabled) return this.worker.matches(token) ? "worker" : undefined;
    // Insecure: the worker plane is open, but remains runner-scoped.
    return "worker";
  }

  /** Scope attached to a configured per-worker credential, if one matched. */
  workerScope(req: Request): WorkerCredentialScope | undefined {
    const index = this.worker.matchIndex(bearerToken(req));
    const legacyCount = this.legacyWorkerKeyCount;
    if (index === undefined || index < legacyCount) return undefined;
    const entry = this.workerCredentials[index - legacyCount];
    if (!entry) return undefined;
    return {
      workerId: entry.workerId,
      ...(entry.namespaces !== undefined && { namespaces: entry.namespaces }),
      ...(entry.capabilities !== undefined && { capabilities: entry.capabilities }),
    };
  }
}

/** Liveness and readiness probes: public, and answered while shutting down. */
export function isProbePath(path: string): boolean {
  return path === "/api/health" || path === "/api/ready";
}

/**
 * A non-public operator API path, excluding endpoints on the worker plane.
 * `/metrics` (the Prometheus exposition) is on the operator plane too.
 */
export function isOperatorApiPath(params: { method: string; path: string }): boolean {
  if (params.path === "/metrics") return true;
  return params.path.startsWith("/api/") && !isPublicRoute(params) && !isWorkerPath(params.path);
}

/** Routes that need no Zorya key: the probes and the bearer-checked signal-token routes. */
function isPublicRoute(params: { method: string; path: string }): boolean {
  const { method, path } = params;
  if (method === "GET" && isProbePath(path)) return true;
  if (method === "GET" && /^\/api\/signal-tokens\/[^/]+\/describe$/.test(path)) return true;
  if (method === "POST" && /^\/api\/signal-tokens\/[^/]+\/complete$/.test(path)) return true;
  return false;
}

/** Paths on the worker plane, gated by worker keys (`/rpc/storage` is handled separately). */
function isWorkerPath(path: string): boolean {
  return (
    isWorkerWebSocketPath(path) ||
    path.startsWith("/rpc/") ||
    path === "/api/advertisements" ||
    path.startsWith("/api/advertisements/") ||
    path.startsWith("/api/worker-protocol/")
  );
}

/** MCP endpoint serving paths: `/mcp/:id` and `/ns/:namespace/mcp/:id`. */
export function isMcpEndpointPath(path: string): boolean {
  return path.startsWith("/mcp/") || path.startsWith("/ns/");
}
