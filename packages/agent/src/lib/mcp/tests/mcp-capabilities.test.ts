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
import { completeMcpOAuth, connectMcpClient, createMcpTransport } from "../mcp-client.ts";
import { McpCapabilityUnsupportedError, McpClientPool } from "../mcp-client-pool.ts";
import type { McpClient, McpOAuthProvider, McpOAuthProviderFactory } from "../types.ts";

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
    expect(await client.listResources!()).toEqual([
      { uri: "docs://one", name: "one", description: "First document" },
      { uri: "docs://two", name: "two", mimeType: "text/plain", size: 3 },
    ]);
    expect(await client.readResource!({ uri: "docs://one" })).toEqual([
      { uri: "docs://one", text: "hello", mimeType: "text/plain" },
      { uri: "docs://one/raw", blob: "aGk=", mimeType: "application/octet-stream" },
    ]);
    expect(await client.listResourceTemplates!()).toEqual([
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
    expect(await client.listPrompts!()).toEqual([
      {
        name: "review",
        description: "Review a change",
        arguments: [{ name: "diff", description: "Patch to review", required: true }],
      },
    ]);
    expect(await client.getPrompt!({ name: "review", arguments: { diff: "+ safe" } })).toEqual({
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

  it("refuses static MCP headers with OAuth so they cannot reach another origin", () => {
    expect(() =>
      createMcpTransport({
        server: {
          name: "docs",
          transport: "http",
          url: "https://mcp.example.test",
          headers: { "x-private": "secret" },
        },
        authProvider: {} as never,
      }),
    ).toThrow(/static headers with OAuth/i);
  });

  it("exchanges an authorization code through the SDK and stores the scoped tokens", async () => {
    let tokenBody = "";
    const authServer = Bun.serve({
      port: 0,
      fetch: async (request) => {
        tokenBody = await request.text();
        return Response.json({ access_token: "access-1", token_type: "bearer", expires_in: 3600 });
      },
    });
    const origin = `http://127.0.0.1:${authServer.port}`;
    let saved: unknown;
    const provider: McpOAuthProvider = {
      redirectUrl: "http://client.example.test/oauth/callback",
      clientMetadata: {
        client_name: "test client",
        redirect_uris: ["http://client.example.test/oauth/callback"],
      },
      clientInformation: () => ({ client_id: "client-1" }),
      tokens: () => undefined,
      saveTokens: (tokens) => {
        saved = tokens;
      },
      redirectToAuthorization: () => {},
      saveCodeVerifier: () => {},
      codeVerifier: () => "verifier-1",
      discoveryState: () => ({
        authorizationServerUrl: origin,
        authorizationServerMetadata: {
          issuer: origin,
          authorization_endpoint: `${origin}/authorize`,
          token_endpoint: `${origin}/token`,
          response_types_supported: ["code"],
        },
      }),
    };
    try {
      await completeMcpOAuth({
        server: {
          name: "docs",
          transport: "http",
          url: `${origin}/mcp`,
          allowPrivateNetwork: true,
          oauthProviderRef: "workforce",
        },
        authProvider: provider,
        authorizationCode: "code-1",
      });
      expect(saved).toMatchObject({ access_token: "access-1", token_type: "bearer" });
      expect(new URLSearchParams(tokenBody).get("code")).toBe("code-1");
      expect(new URLSearchParams(tokenBody).get("code_verifier")).toBe("verifier-1");
    } finally {
      authServer.stop(true);
    }
  });

  it("keeps old custom connectors working and reports unsupported new capabilities", async () => {
    const legacy: McpClient = {
      closed: false,
      listTools: async () => [],
      callTool: async () => ({ content: [] }),
      close: async () => {},
    };
    const pool = new McpClientPool({ connect: async () => legacy });
    const handle = pool.server({
      server: { name: "legacy", transport: "stdio", command: "legacy" },
    });
    expect(await handle.listTools()).toEqual([]);
    await expect(handle.listResources()).rejects.toBeInstanceOf(McpCapabilityUnsupportedError);
    await pool.closeAll();
  });
});
