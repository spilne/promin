import type { RouteManifestEntry } from "./router.ts";

export interface ZoryaOpenApiOptions {
  readonly title?: string;
  readonly version?: string;
  readonly serverUrl?: string;
}

/** OpenAPI 3.1 generated from the exact route manifest mounted by this server. */
export function createZoryaOpenApiDocument(
  routes: ReadonlyArray<RouteManifestEntry>,
  options: ZoryaOpenApiOptions = {},
): Record<string, unknown> {
  const paths: Record<string, Record<string, unknown>> = {};
  for (const route of routes) {
    const path = route.path.replace(/:([A-Za-z0-9_]+)/g, "{$1}");
    const pathItem = (paths[path] ??= {});
    const parameters = [...route.path.matchAll(/:([A-Za-z0-9_]+)/g)].map((match) => ({
      name: match[1]!,
      in: "path",
      required: true,
      schema: { type: "string" },
    }));
    pathItem[route.method.toLowerCase()] = {
      operationId: operationId(route.method, route.path),
      ...(parameters.length > 0 && { parameters }),
      security: routeSecurity(route.access.kind),
      responses: {
        "200": { description: "Successful response" },
        default: {
          description: "Error response",
          content: { "application/json": { schema: { $ref: "#/components/schemas/Error" } } },
        },
      },
    };
  }
  return {
    openapi: "3.1.0",
    info: { title: options.title ?? "Zorya API", version: options.version ?? "0.1.0" },
    ...(options.serverUrl !== undefined && { servers: [{ url: options.serverUrl }] }),
    paths,
    components: {
      securitySchemes: {
        operatorBearer: { type: "http", scheme: "bearer" },
        workerBearer: { type: "http", scheme: "bearer" },
        signalToken: { type: "apiKey", in: "query", name: "token" },
        webhookSignature: { type: "apiKey", in: "header", name: "x-zorya-signature" },
      },
      schemas: {
        Error: {
          type: "object",
          required: ["error"],
          properties: {
            error: { type: "string" },
            message: { type: "string" },
            requestId: { type: "string" },
          },
        },
      },
    },
  };
}

function routeSecurity(kind: RouteManifestEntry["access"]["kind"]): object[] {
  switch (kind) {
    case "public":
      return [];
    case "worker":
      return [{ workerBearer: [] }];
    case "signal-token":
      return [{ signalToken: [] }];
    case "signed-webhook":
      return [{ webhookSignature: [] }];
    case "protected":
      return [{ operatorBearer: [] }];
  }
}

function operationId(method: string, path: string): string {
  const suffix = path
    .replace(/:([A-Za-z0-9_]+)/g, " by $1 ")
    .split(/[^A-Za-z0-9]+/)
    .filter(Boolean)
    .map((part, index) =>
      index === 0 ? part.toLowerCase() : `${part[0]!.toUpperCase()}${part.slice(1)}`,
    )
    .join("");
  return `${method.toLowerCase()}${suffix[0]?.toUpperCase() ?? ""}${suffix.slice(1)}`;
}
