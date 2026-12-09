// ---------------------------------------------------------------------------
// MCP endpoints: the registry CRUD under `/api/mcp-endpoints` and the MCP
// serving paths `/ns/:namespace/mcp/:id` (tenant) and `/mcp/:id` (global).
// ---------------------------------------------------------------------------

import type { NamespaceRegistry } from "@promin/workflow";
import { HttpError, jsonError, type Handler, type Router } from "../router.ts";
import type { ScopeAuthorizer } from "../routes/agent-gateway-kit.ts";
import type { McpEndpointHostDeps } from "../routes/mcp-endpoint-hosts.ts";
import {
  mcpResourceId,
  createMcpEndpoint,
  deleteMcpEndpoint,
  getMcpEndpoint,
  getMcpEndpointCatalog,
  listMcpEndpointSources,
  listMcpEndpointTools,
  listMcpEndpointVersions,
  listMcpEndpoints,
  promoteMcpEndpoint,
  serveMcpEndpoint,
  updateMcpEndpoint,
} from "../routes/mcp-endpoints.ts";
import type { ZoryaEvals } from "../services/evals/index.ts";
import type { ZoryaMcpEndpoints } from "../services/mcp-endpoints/index.ts";
import { listMcpBenchmarks, startMcpBenchmark } from "../routes/mcp-benchmarks.ts";
import {
  ORG_WIDE_NAMESPACE,
  requestPrincipal,
  setRequestSecurityContext,
  type SecurityAction,
  type ZoryaSecurity,
} from "../security/index.ts";
import {
  bodyNamespaceTarget,
  orgTarget,
  protectedAccess,
  queryNamespaceTarget,
} from "./route-security.ts";

export function mountMcpEndpoints(params: {
  readonly router: Router;
  readonly security: ZoryaSecurity;
  readonly endpoints: ZoryaMcpEndpoints;
  /** With evals, `/api/mcp-endpoints/:id/benchmarks` runs suites against endpoints. */
  readonly evals?: ZoryaEvals | undefined;
  readonly namespaces: NamespaceRegistry | undefined;
  /** The agents service's scope authorizer, applied to every MCP call. */
  readonly authorizeScope: ScopeAuthorizer | undefined;
  /** What exposed agents and workflows run on. */
  readonly hosts: McpEndpointHostDeps;
}): void {
  const { router, endpoints } = params;
  const deps = { endpoints, hosts: params.hosts };
  const operatorOnly =
    (handler: Handler): Handler =>
    async (req, routeParams) => {
      if (
        params.authorizeScope &&
        !(await params.authorizeScope({
          req,
          scope: { kind: "operator", resource: "mcp-endpoint-admin" },
        }))
      )
        return jsonError(403, "scope_forbidden");
      return handler(req, routeParams);
    };
  const managementRoute = (
    method: string,
    path: string,
    action: SecurityAction<"mcp-endpoint">,
    handler: Handler,
  ) =>
    router.route({
      method,
      path,
      access: protectedAccess({
        resource: "mcp-endpoint",
        action,
        target: orgTarget({ kind: "mcp-endpoint", idParam: "id" }),
      }),
      handler: operatorOnly(handler),
    });
  managementRoute("GET", "/api/mcp-endpoints", "read", listMcpEndpoints(deps));
  managementRoute("POST", "/api/mcp-endpoints", "create", createMcpEndpoint(deps));
  managementRoute("GET", "/api/mcp-endpoints/_sources", "read", listMcpEndpointSources(deps));
  managementRoute("GET", "/api/mcp-endpoints/_catalog", "read", getMcpEndpointCatalog(deps));
  managementRoute("GET", "/api/mcp-endpoints/:id", "read", getMcpEndpoint(deps));
  managementRoute("PATCH", "/api/mcp-endpoints/:id", "update", updateMcpEndpoint(deps));
  managementRoute("DELETE", "/api/mcp-endpoints/:id", "delete", deleteMcpEndpoint(deps));
  managementRoute("GET", "/api/mcp-endpoints/:id/versions", "read", listMcpEndpointVersions(deps));
  managementRoute("POST", "/api/mcp-endpoints/:id/promote", "promote", promoteMcpEndpoint(deps));
  managementRoute("GET", "/api/mcp-endpoints/:id/tools", "read", listMcpEndpointTools(deps));

  if (params.evals) {
    const benchmarkDeps = {
      evals: params.evals,
      ...(params.namespaces !== undefined && { namespaces: params.namespaces }),
      ...(params.authorizeScope !== undefined && { authorizeScope: params.authorizeScope }),
    };
    // Starting a benchmark runs an evaluation in the body's namespace, like
    // POST /api/evals/runs; reading lists eval runs in the query's.
    router.route({
      method: "POST",
      path: "/api/mcp-endpoints/:id/benchmarks",
      access: protectedAccess({
        resource: "eval",
        action: "run",
        target: bodyNamespaceTarget({ kind: "eval" }),
      }),
      handler: startMcpBenchmark(benchmarkDeps),
    });
    router.route({
      method: "GET",
      path: "/api/mcp-endpoints/:id/benchmarks",
      access: protectedAccess({
        resource: "eval",
        action: "read",
        target: queryNamespaceTarget({ kind: "eval" }),
      }),
      handler: listMcpBenchmarks(benchmarkDeps),
    });
  }

  const serveDeps = {
    ...deps,
    ...(params.namespaces !== undefined && { namespaces: params.namespaces }),
    ...(params.authorizeScope !== undefined && { authorizeScope: params.authorizeScope }),
  };
  const access = protectedAccess({
    resource: "mcp-endpoint",
    action: "invoke",
    target: async ({ request, params: route }) => {
      const actor = requestPrincipal(request);
      const resourceId = mcpResourceId(request);
      if (resourceId) {
        if (!actor || (!actor.canActFor && resourceId !== actor.id)) {
          throw new HttpError({ status: 403, code: "identity_forbidden" });
        }
        if (actor.canActFor) {
          const context = await params.security.resolveIdentity({
            actor,
            asserted: { kind: "user", id: resourceId },
          });
          if (
            !context ||
            context.actor.kind !== actor.kind ||
            context.actor.id !== actor.id ||
            context.effective.kind !== "user" ||
            context.effective.id !== resourceId
          ) {
            throw new HttpError({ status: 403, code: "identity_forbidden" });
          }
          setRequestSecurityContext({ req: request, context });
        }
      }
      return {
        kind: "mcp-endpoint",
        namespaceId: route.namespace ?? ORG_WIDE_NAMESPACE,
        ...(route.id !== undefined && { id: route.id }),
      };
    },
  });
  const tenant = serveMcpEndpoint({ ...serveDeps, global: false });
  const global = serveMcpEndpoint({ ...serveDeps, global: true });
  for (const method of ["POST", "GET", "DELETE"]) {
    router.route({ method, path: "/ns/:namespace/mcp/:id", access, handler: tenant });
    router.route({ method, path: "/mcp/:id", access, handler: global });
  }
}
