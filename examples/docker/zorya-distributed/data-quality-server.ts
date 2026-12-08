import { z } from "zod";
import {
  chatRequest,
  createCoordinatorFetch,
  dataQualityAgentId,
  datasets,
  profileRequest,
  profileRunId,
  profileWorkflowName,
  startDatasetProfile,
  type CoordinatorFetch,
} from "./data-quality.ts";

const profileRun = z.object({
  workflowName: z.string(),
  status: z.string(),
  result: z.unknown().optional(),
});

const assets = new Map([
  ["/", "index.html"],
  ["/app.js", "app.js"],
  ["/styles.css", "styles.css"],
]);

export function createDataQualityHandler(coordinator: CoordinatorFetch) {
  return async (request: Request): Promise<Response> => {
    const { pathname } = new URL(request.url);
    try {
      if (request.method === "GET") {
        const asset = assets.get(pathname);
        if (asset) {
          return new Response(Bun.file(new URL(`./data-quality-ui/${asset}`, import.meta.url)));
        }
        if (pathname === "/api/datasets") return Response.json({ datasets });

        const match = /^\/api\/profiles\/([^/]+)$/.exec(pathname);
        const runId = profileRunId.safeParse(match?.[1]);
        if (runId.success) {
          const upstream = await coordinator(`/api/runs/${runId.data}`, { signal: request.signal });
          if (upstream.status === 404) return error(404, "Profile run not found.");
          if (!upstream.ok) return error(502, "Zorya could not read the profile run.");
          const { workflowName, status, result } = profileRun.parse(await upstream.json());
          if (workflowName !== profileWorkflowName) return error(404, "Profile run not found.");
          return Response.json({ status, result });
        }
      }
      if (request.method === "POST" && (pathname === "/api/profiles" || pathname === "/api/chat")) {
        if (request.headers.get("content-type")?.split(";")[0]?.trim() !== "application/json") {
          return error(415, "Send a JSON request.");
        }
        const body = await request.json().catch(() => null);
        const schema = pathname === "/api/profiles" ? profileRequest : chatRequest;
        const parsed = schema.safeParse(body);
        if (!parsed.success)
          return error(400, "Choose a sample dataset and enter a question for chat.");

        const workflowId = `dataset-profile-${crypto.randomUUID()}` as const;
        if (pathname === "/api/profiles") {
          const started = await startDatasetProfile(
            coordinator,
            { ...parsed.data, workflowId },
            request.signal,
          );
          return Response.json({ workflowId: started }, { status: 202 });
        }

        const upstream = await coordinator(`/api/agents/${dataQualityAgentId}/stream`, {
          method: "POST",
          headers: { "content-type": "application/json", accept: "text/event-stream" },
          body: JSON.stringify({
            task: JSON.stringify({ ...parsed.data, workflowId }),
            namespaceId: "data-quality-demo",
            resourceId: "sample-data",
          }),
          signal: request.signal,
        });
        if (!upstream.ok || !upstream.headers.get("content-type")?.includes("text/event-stream")) {
          return error(502, "The data-quality agent is unavailable. Try again shortly.");
        }
        return new Response(upstream.body, {
          headers: {
            "content-type": "text/event-stream",
            "cache-control": "no-cache",
            "x-profile-run-id": workflowId,
          },
        });
      }
      return error(404, "Not found.");
    } catch (cause) {
      console.error("[data-quality]", cause);
      return error(
        502,
        "The request could not be completed. Check that Zorya and its workers are ready.",
      );
    }
  };
}

function error(status: number, message: string): Response {
  return Response.json({ message }, { status });
}

if (import.meta.main) {
  const key = process.env.ZORYA_API_KEY;
  if (!key) throw new Error("ZORYA_API_KEY is required");
  const coordinator = createCoordinatorFetch(process.env.ZORYA_URL ?? "http://central:4100", key);
  const server = Bun.serve({
    hostname: "0.0.0.0",
    port: Number(process.env.PORT ?? 4300),
    maxRequestBodySize: 8_192,
    fetch: createDataQualityHandler(coordinator),
  });
  console.log(`[data-quality] listening on ${server.url}`);
}
