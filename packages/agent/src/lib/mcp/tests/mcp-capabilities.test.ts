import { describe, expect, it } from "bun:test";
import { InMemoryTransport } from "@modelcontextprotocol/sdk/inMemory.js";
import { Server } from "@modelcontextprotocol/sdk/server/index.js";
import {
  GetPromptRequestSchema,
  ListPromptsRequestSchema,
  ListResourceTemplatesRequestSchema,
  ListResourcesRequestSchema,
  ReadResourceRequestSchema,
} from "@modelcontextprotocol/sdk/types.js";
import { connectMcpClient, createMcpTransport } from "../mcp-client.ts";
import { McpClientPool } from "../mcp-client-pool.ts";
import type { McpClient, McpOAuthProviderFactory } from "../types.ts";

async function capabilityClient(): Promise<{ client: McpClient; server: Server }> {
  const server = new Server(
    { name: "capabilities", version: "1.0.0" },
    { capabilities: { resources: {}, prompts: {} } },
  );
  server.setRequestHandler(ListResourcesRequestSchema, async (request) =>
    request.params?.cursor === "next"
      ? { resources: [{ uri: "docs://two", name: "two", mimeType: "text/plain", size: 3 }] }
      : {
          resources: [{ uri: "docs://one", name: "one", description: "First document" }],
          nextCursor: "next",
        },
  );
  server.setRequestHandler(ReadResourceRequestSchema, async (request) => ({
    contents: [
      { uri: request.params.uri, text: "hello", mimeType: "text/plain" },
      { uri: `${request.params.uri}/raw`, blob: "aGk=", mimeType: "application/octet-stream" },
    ],
  }));
  server.setRequestHandler(ListResourceTemplatesRequestSchema, async () => ({
    resourceTemplates: [
      {
        uriTemplate: "docs://{slug}",
        name: "document",
        description: "Document by slug",
        mimeType: "text/plain",
      },
    ],
  }));
  server.setRequestHandler(ListPromptsRequestSchema, async () => ({
    prompts: [
      {
        name: "review",
        description: "Review a change",
        arguments: [{ name: "diff", description: "Patch to review", required: true }],
      },
    ],
  }));
  server.setRequestHandler(GetPromptRequestSchema, async (request) => ({
    description: "Rendered review",
    messages: [
      { role: "user", content: { type: "text", text: String(request.params.arguments?.["diff"]) } },
    ],
  }));
  const [clientTransport, serverTransport] = InMemoryTransport.createLinkedPair();
  await server.connect(serverTransport);
  return { client: await connectMcpClient({ transport: clientTransport }), server };
}

describe("MCP resources and prompts", () => {
  it("lists paginated resources and reads text and binary contents", async () => {
    const { client, server } = await capabilityClient();
    expect(await client.listResources()).toEqual([
      { uri: "docs://one", name: "one", description: "First document" },
      { uri: "docs://two", name: "two", mimeType: "text/plain", size: 3 },
    ]);
    expect(await client.readResource({ uri: "docs://one" })).toEqual([
      { uri: "docs://one", text: "hello", mimeType: "text/plain" },
      { uri: "docs://one/raw", blob: "aGk=", mimeType: "application/octet-stream" },
    ]);
    expect(await client.listResourceTemplates()).toEqual([
      {
        uriTemplate: "docs://{slug}",
        name: "document",
        description: "Document by slug",
        mimeType: "text/plain",
      },
    ]);
    await client.close();
    await server.close();
  });

  it("lists prompts and renders one with arguments", async () => {
    const { client, server } = await capabilityClient();
    expect(await client.listPrompts()).toEqual([
      {
        name: "review",
        description: "Review a change",
        arguments: [{ name: "diff", description: "Patch to review", required: true }],
      },
    ]);
    expect(await client.getPrompt({ name: "review", arguments: { diff: "+ safe" } })).toEqual({
      description: "Rendered review",
      messages: [{ role: "user", content: { type: "text", text: "+ safe" } }],
    });
    await client.close();
    await server.close();
  });
});

describe("MCP OAuth provider isolation", () => {
  it("resolves one provider per complete caller scope and passes it to the connector", async () => {
    const resolved: string[] = [];
    const connected: unknown[] = [];
    const resolveOAuthProvider: McpOAuthProviderFactory = async (params) => {
      resolved.push(`${params.server.name}:${params.namespaceId}:${params.resourceId}`);
      return {} as never;
    };
    const fakeClient = (): McpClient => ({
      closed: false,
      listTools: async () => [],
      listResources: async () => [],
      listResourceTemplates: async () => [],
      readResource: async () => [],
      listPrompts: async () => [],
      getPrompt: async () => ({ messages: [] }),
      callTool: async () => ({ content: [] }),
      close: async () => {},
    });
    const pool = new McpClientPool({
      resolveOAuthProvider,
      connect: async (params) => {
        connected.push(params.authProvider);
        return fakeClient();
      },
    });
    const server = {
      name: "docs",
      transport: "http" as const,
      url: "https://mcp.example.test",
      oauthProviderRef: "workforce",
    };
    await pool.server({ server, namespaceId: "acme", resourceId: "alice" }).listResources();
    await pool.server({ server, namespaceId: "acme", resourceId: "bob" }).listResources();
    expect(resolved).toEqual(["docs:acme:alice", "docs:acme:bob"]);
    expect(connected).toHaveLength(2);
    await pool.closeAll();
  });

  it("refuses simultaneous bearer and OAuth authentication", () => {
    expect(() =>
      createMcpTransport({
        server: { name: "docs", transport: "http", url: "https://mcp.example.test" },
        credential: "bearer",
        authProvider: {} as never,
      }),
    ).toThrow(/both bearer and OAuth/i);
  });
});
