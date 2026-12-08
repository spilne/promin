// ---------------------------------------------------------------------------
// MCP endpoint benchmarks — how well models use an endpoint.
//
//   POST /api/mcp-endpoints/:id/benchmarks   { suiteId, suiteVersion?, version?,
//                                              models: [{ provider, id }], namespaceId }
//        → 202 { batchId, endpointId, endpointVersion, runs: [{ runId, model }] }
//   GET  /api/mcp-endpoints/:id/benchmarks?namespaceId=&limit=
//        → { runs }  benchmark runs of the endpoint, newest first
//
// A benchmark is one durable eval run per model (`ZoryaEvals.startMcpBenchmark`);
// each run's progress, cases and comparison are on the eval-run routes.
// Cases call the endpoint's real tools in the namespace given, under a
// resource of their own (`eval-<runId>`). Authorized like starting an eval
// run: the caller must be allowed to act in the namespace.
// ---------------------------------------------------------------------------

import type { EvalRunRecord } from "@promin/evals";
import type { NamespaceRegistry } from "@promin/workflow";
import { z } from "zod";
import { requireActiveNamespace } from "../namespace-guard.ts";
import { json, jsonError, parseIntParam, readJson } from "../router.ts";
import type { BenchmarkModel, McpBenchmarkStarted, ZoryaEvals } from "../services/evals/index.ts";
import type { ScopeAuthorizer } from "./agent-gateway-kit.ts";

export type McpBenchmarkStartedResponse = McpBenchmarkStarted;

export interface McpBenchmarkRunsResponse {
  runs: EvalRunRecord[];
}

export interface McpBenchmarkRouteDeps {
  readonly evals: ZoryaEvals;
  readonly namespaces?: NamespaceRegistry;
  readonly authorizeScope?: ScopeAuthorizer;
}

const StartBenchmarkSchema = z
  .object({
    suiteId: z.string().min(1),
    suiteVersion: z.string().min(1).optional(),
    /** Endpoint version. Default: the active one. */
    version: z.string().min(1).optional(),
    models: z
      .array(z.object({ provider: z.string().min(1), id: z.string().min(1) }).strict())
      .min(1),
    namespaceId: z.string().min(1),
  })
  .strict();

const REFUSAL_STATUS: Record<string, number> = {
  suite_not_found: 404,
  mcp_endpoint_not_found: 404,
  namespace_not_allowed: 404,
  model_not_found: 400,
  mcp_endpoint_disabled: 410,
  mcp_endpoints_not_configured: 501,
};

export function startMcpBenchmark(deps: McpBenchmarkRouteDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const endpointId = params.id;
    if (!endpointId) return jsonError(400, "missing_id");
    const raw = await readJson<unknown>(req);
    if (raw === null) return jsonError(400, "missing_body");
    const parsed = StartBenchmarkSchema.safeParse(raw);
    if (!parsed.success) {
      const detail = parsed.error.issues
        .map((i) => `${i.path.length > 0 ? i.path.join(".") : "(body)"}: ${i.message}`)
        .join("; ");
      return jsonError(400, "invalid_body", detail);
    }
    const body = parsed.data;
    if (deps.authorizeScope) {
      const allowed = await deps.authorizeScope({
        req,
        scope: { namespaceId: body.namespaceId },
      });
      if (!allowed) return jsonError(403, "scope_forbidden");
    }
    await requireActiveNamespace({ registry: deps.namespaces, namespace: body.namespaceId });
    const started = await deps.evals.startMcpBenchmark({
      suiteId: body.suiteId,
      ...(body.suiteVersion !== undefined && { suiteVersion: body.suiteVersion }),
      endpointId,
      ...(body.version !== undefined && { endpointVersion: body.version }),
      models: body.models satisfies BenchmarkModel[],
      scope: { namespaceId: body.namespaceId },
    });
    if ("error" in started) {
      return jsonError(REFUSAL_STATUS[started.error] ?? 400, started.error, started.message);
    }
    return json(202, started satisfies McpBenchmarkStartedResponse);
  };
}

export function listMcpBenchmarks(deps: McpBenchmarkRouteDeps) {
  return async (req: Request, params: Record<string, string>): Promise<Response> => {
    const endpointId = params.id;
    if (!endpointId) return jsonError(400, "missing_id");
    const url = new URL(req.url);
    const namespaceId = url.searchParams.get("namespaceId") || undefined;
    const limit = parseIntParam({ raw: url.searchParams.get("limit"), min: 1, max: 500 }) ?? 50;
    // A host that authorizes scopes lists one authorized namespace at a time.
    if (deps.authorizeScope) {
      if (namespaceId === undefined) return jsonError(400, "missing_namespace_id");
      if (!(await deps.authorizeScope({ req, scope: { namespaceId } }))) {
        return jsonError(403, "scope_forbidden");
      }
    }
    const runs = await deps.evals.listMcpBenchmarks({
      endpointId,
      ...(namespaceId !== undefined && { namespaceId }),
      limit,
    });
    return json(200, { runs } satisfies McpBenchmarkRunsResponse);
  };
}
