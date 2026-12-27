import { Readable } from "node:stream";
import type { IncomingMessage, ServerResponse } from "node:http";
import type { ZoryaServer } from "./server.ts";
import type { ZoryaFetchOptions } from "./server-config.ts";

/** Framework-neutral Fetch API adapter for Hono, Elysia, Bun, Deno and Node web frameworks. */
export function createZoryaFetchHandler(
  server: ZoryaServer,
  options: ZoryaFetchOptions = {},
): (request: Request) => Promise<Response> {
  return (request) => server.fetch(request, options);
}

/** Node 22 `http.createServer` adapter. Worker WebSocket upgrades remain transport-owned. */
export function createZoryaNodeHandler(
  server: ZoryaServer,
  options: ZoryaFetchOptions = {},
): (request: IncomingMessage, response: ServerResponse) => Promise<void> {
  const handle = createZoryaFetchHandler(server, options);
  return async (request, response) => {
    const method = request.method ?? "GET";
    const host = request.headers.host ?? "localhost";
    const url = new URL(request.url ?? "/", `http://${host}`);
    const headers = new Headers();
    for (const [name, value] of Object.entries(request.headers)) {
      if (Array.isArray(value)) for (const item of value) headers.append(name, item);
      else if (value !== undefined) headers.set(name, value);
    }
    const body = method === "GET" || method === "HEAD" ? undefined : Readable.toWeb(request);
    const result = await handle(
      new Request(url.href, {
        method,
        headers,
        ...(body !== undefined && {
          body: body as unknown as RequestInit["body"],
          duplex: "half" as never,
        }),
      }),
    );
    response.statusCode = result.status;
    response.statusMessage = result.statusText;
    result.headers.forEach((value, name) => response.setHeader(name, value));
    if (!result.body) return void response.end();
    for await (const chunk of Readable.fromWeb(result.body as never)) response.write(chunk);
    response.end();
  };
}
