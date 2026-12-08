// ---------------------------------------------------------------------------
// connectMcpEndpointInProcess — an `McpClient` for a host's own MCP endpoint
// that speaks the real protocol (initialize, tools/list, tools/call over the
// Streamable HTTP transport) without a socket: the client transport's
// `fetch` answers through `handleMcpEndpointRequest` in this process.
//
// Used to benchmark an endpoint version exactly as an outside client sees
// it, in a scope the caller chose.
// ---------------------------------------------------------------------------

import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { connectMcpClient } from "../mcp/mcp-client.ts";
import type { McpClient } from "../mcp/types.ts";
import {
  handleMcpEndpointRequest,
  type HandleMcpEndpointRequestParams,
} from "./mcp-endpoint-handler.ts";

/** Base URL the in-process transport addresses; never resolved. */
const IN_PROCESS_ORIGIN = "http://in-process.mcp.invalid";

export async function connectMcpEndpointInProcess(
  params: Omit<HandleMcpEndpointRequestParams, "req">,
): Promise<McpClient> {
  const url = new URL(`/mcp/${encodeURIComponent(params.endpoint.id)}`, IN_PROCESS_ORIGIN);
  const transport = new StreamableHTTPClientTransport(url, {
    fetch: (input, init) =>
      handleMcpEndpointRequest({ ...params, req: new Request(String(input), init) }),
  });
  return connectMcpClient({
    transport,
    ...(params.clock !== undefined && { clock: params.clock }),
  });
}
