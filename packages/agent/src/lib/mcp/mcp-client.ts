// ---------------------------------------------------------------------------
// SDK-backed `McpClient` and the transports it runs over.
//
//   createMcpTransport  — stdio (spawn the operator's command) or Streamable
//                         HTTP (every request through the outbound fetch, so
//                         the SSRF policy and DNS pinning apply).
//   connectMcpClient    — connect an SDK `Client` over any transport (tests
//                         pass the SDK's in-memory transport) and narrow it
//                         to `McpClient`.
//
// The client marks itself `closed` when the transport closes (a stdio
// server exited) or a request fails below the protocol (a network error),
// so the pool replaces it on the next call.
//
// What a server sends is bounded: `tools/list` stops after
// `MAX_TOOL_LIST_PAGES` pages or `MAX_LISTED_TOOLS` tools and runs under one
// overall deadline; http responses are cut at `maxResponseBytes`; output
// schemas are never compiled (see mcp-schema-validator.ts); the client
// advertises no capabilities, so the server can't ask for sampling or roots.
// ---------------------------------------------------------------------------

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { auth, type OAuthClientProvider } from "@modelcontextprotocol/sdk/client/auth.js";
import type { Transport } from "@modelcontextprotocol/sdk/shared/transport.js";
import {
  ErrorCode,
  McpError,
  PromptListChangedNotificationSchema,
  ResourceListChangedNotificationSchema,
  ToolListChangedNotificationSchema,
} from "@modelcontextprotocol/sdk/types.js";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import { createOutboundFetch } from "../outbound/outbound-fetch.ts";
import type { OutboundPolicy } from "../outbound/outbound-policy.ts";
import { ACCEPT_ANY_OUTPUT } from "./mcp-schema-validator.ts";
import { ProcessGroupStdioTransport } from "./mcp-stdio-transport.ts";
import {
  DEFAULT_MCP_TIMEOUT_MS,
  type McpCallOptions,
  type McpClient,
  type McpContentBlock,
  type McpPromptDefinition,
  type McpPromptResult,
  type McpResourceContent,
  type McpResourceDefinition,
  type McpResourceTemplateDefinition,
  type McpServerConfig,
  type McpToolDefinition,
  type McpToolResult,
} from "./types.ts";

/** Most `tools/list` pages read from one server. */
export const MAX_TOOL_LIST_PAGES = 16;
/** Most tools read from one server's `tools/list`; more fails the listing. */
export const MAX_LISTED_TOOLS = 1_024;
/** Most pages read for any MCP list operation. */
export const MAX_MCP_LIST_PAGES = 16;
/** Most resources, templates or prompts accepted from one server. */
export const MAX_LISTED_MCP_ITEMS = 1_024;
/** Default cap on one http response body from an MCP server. */
export const DEFAULT_MCP_MAX_RESPONSE_BYTES = 8 * 1024 * 1024;

/** An http response body larger than allowed. */
export class McpResponseTooLargeError extends Error {
  constructor(limit: number) {
    super(`MCP server response exceeds ${limit} bytes`);
    this.name = "McpResponseTooLargeError";
  }
}

const CLIENT_INFO = { name: "promin-agent", version: "0.1.0" };

/**
 * Build the transport for `server`. `credential` is the resolved
 * `credentialRef`: a bearer token for http, the `credentialEnv` variable
 * for stdio. `policy` governs which hosts an http server may live on.
 */
export function createMcpTransport(params: {
  readonly server: McpServerConfig;
  readonly credential?: string;
  /** Host-resolved OAuth session for this complete caller scope. */
  readonly authProvider?: OAuthClientProvider;
  readonly policy?: OutboundPolicy;
  /** Cap on each http response body. Default `DEFAULT_MCP_MAX_RESPONSE_BYTES`. */
  readonly maxResponseBytes?: number;
  /** Receives a stdio server's stderr lines. */
  readonly onStderr?: (line: string) => void;
  readonly clock?: WallClock;
}): Transport {
  const { server, credential } = params;
  if (server.transport === "stdio") {
    if (credential !== undefined && server.credentialEnv === undefined) {
      throw new Error(
        `MCP server '${server.name}' has a credentialRef but no credentialEnv to pass it in.`,
      );
    }
    const env: Record<string, string> = { ...server.env };
    if (credential !== undefined && server.credentialEnv !== undefined) {
      env[server.credentialEnv] = credential;
    }
    return new ProcessGroupStdioTransport({
      command: server.command,
      args: server.args ?? [],
      env,
      ...(server.cwd !== undefined && { cwd: server.cwd }),
      ...(params.onStderr !== undefined && { onStderr: params.onStderr }),
      ...(params.clock !== undefined && { clock: params.clock }),
    });
  }
  const policy: OutboundPolicy = {
    ...params.policy,
    ...(server.allowPrivateNetwork === true && { allowPrivateNetworks: true }),
  };
  const outbound = createOutboundFetch({ policy, maxRedirects: 0 });
  const limit = params.maxResponseBytes ?? DEFAULT_MCP_MAX_RESPONSE_BYTES;
  const headers: Record<string, string> = { ...server.headers };
  if (credential !== undefined && params.authProvider !== undefined) {
    throw new Error(`MCP server '${server.name}' cannot use both bearer and OAuth authentication.`);
  }
  if (params.authProvider !== undefined && Object.keys(headers).length > 0) {
    throw new Error(
      `MCP server '${server.name}' cannot use static headers with OAuth authentication.`,
    );
  }
  if (credential !== undefined) headers["authorization"] = `Bearer ${credential}`;
  return new StreamableHTTPClientTransport(new URL(server.url), {
    fetch: async (url, init) => capResponse({ response: await outbound(String(url), init), limit }),
    requestInit: { headers },
    ...(params.authProvider !== undefined && { authProvider: params.authProvider }),
  });
}

/**
 * Complete an interactive OAuth authorization-code flow outside the hidden
 * transport, then reconnect through the pool. The host must resolve
 * `authProvider` for the same complete caller scope that began the flow.
 */
export async function completeMcpOAuth(params: {
  readonly server: Extract<McpServerConfig, { readonly transport: "http" }>;
  readonly authProvider: OAuthClientProvider;
  readonly authorizationCode: string;
  readonly policy?: OutboundPolicy;
  readonly signal?: AbortSignal;
  readonly timeoutMs?: number;
  readonly maxResponseBytes?: number;
}): Promise<void> {
  if (params.server.headers && Object.keys(params.server.headers).length > 0) {
    throw new Error(
      `MCP server '${params.server.name}' cannot use static headers with OAuth authentication.`,
    );
  }
  const policy: OutboundPolicy = {
    ...params.policy,
    ...(params.server.allowPrivateNetwork === true && { allowPrivateNetworks: true }),
  };
  const outbound = createOutboundFetch({ policy, maxRedirects: 0 });
  const timeout = AbortSignal.timeout(params.timeoutMs ?? DEFAULT_MCP_TIMEOUT_MS);
  const limit = params.maxResponseBytes ?? DEFAULT_MCP_MAX_RESPONSE_BYTES;
  const result = await auth(params.authProvider, {
    serverUrl: params.server.url,
    authorizationCode: params.authorizationCode,
    fetchFn: async (url, init) => {
      const signals = [timeout, params.signal, init?.signal].filter(
        (signal): signal is AbortSignal => signal !== undefined && signal !== null,
      );
      return capResponse({
        response: await outbound(String(url), {
          ...init,
          signal: signals.length === 1 ? signals[0] : AbortSignal.any(signals),
        }),
        limit,
      });
    },
  });
  if (result !== "AUTHORIZED") {
    throw new Error(`MCP server '${params.server.name}' OAuth authorization did not complete.`);
  }
}

/** `response` with its body cut off (as an error) past `limit` bytes. */
function capResponse(params: { response: Response; limit: number }): Response {
  const { response, limit } = params;
  const declared = Number(response.headers.get("content-length") ?? "NaN");
  if (Number.isFinite(declared) && declared > limit) {
    void response.body?.cancel().catch(() => {});
    throw new McpResponseTooLargeError(limit);
  }
  if (!response.body) return response;
  let seen = 0;
  const counted = response.body.pipeThrough(
    new TransformStream<Uint8Array, Uint8Array>({
      transform(chunk, controller) {
        seen += chunk.byteLength;
        if (seen > limit) controller.error(new McpResponseTooLargeError(limit));
        else controller.enqueue(chunk);
      },
    }),
  );
  return new Response(counted, {
    status: response.status,
    statusText: response.statusText,
    headers: response.headers,
  });
}

/** Connect an SDK client over `transport`. Throws when the handshake fails. */
export async function connectMcpClient(params: {
  readonly transport: Transport;
  readonly timeoutMs?: number;
  /** Time source for the `tools/list` deadline. Default `SystemWallClock`. */
  readonly clock?: WallClock;
  /**
   * Treat a timed-out or aborted request as fatal to the connection, so the
   * pool closes the transport. Streamable HTTP needs it: the SDK keeps a
   * request's response stream open after giving up on the request, and
   * only closing the transport cancels it.
   */
  readonly closeOnTimeout?: boolean;
}): Promise<McpClient> {
  const client = new Client(CLIENT_INFO, {
    capabilities: {},
    jsonSchemaValidator: ACCEPT_ANY_OUTPUT,
  });
  const wrapped = new SdkMcpClient({
    client,
    clock: params.clock ?? SystemWallClock,
    closeOnTimeout: params.closeOnTimeout === true,
  });
  try {
    await client.connect(params.transport, {
      ...(params.timeoutMs !== undefined && { timeout: params.timeoutMs }),
    });
  } catch (err) {
    await client.close().catch(() => {});
    throw err;
  }
  return wrapped;
}

class SdkMcpClient implements McpClient {
  private dead = false;
  private toolList: Promise<McpToolDefinition[]> | undefined;
  private resourceList: Promise<McpResourceDefinition[]> | undefined;
  private resourceTemplateList: Promise<McpResourceTemplateDefinition[]> | undefined;
  private promptList: Promise<McpPromptDefinition[]> | undefined;
  private readonly client: Client;
  private readonly clock: WallClock;
  private readonly closeOnTimeout: boolean;

  constructor(params: { client: Client; clock: WallClock; closeOnTimeout: boolean }) {
    this.client = params.client;
    this.clock = params.clock;
    this.closeOnTimeout = params.closeOnTimeout;
    const client = params.client;
    client.onclose = () => {
      this.dead = true;
    };
    client.setNotificationHandler(ToolListChangedNotificationSchema, () => {
      this.toolList = undefined;
    });
    client.setNotificationHandler(ResourceListChangedNotificationSchema, () => {
      this.resourceList = undefined;
      this.resourceTemplateList = undefined;
    });
    client.setNotificationHandler(PromptListChangedNotificationSchema, () => {
      this.promptList = undefined;
    });
  }

  get closed(): boolean {
    return this.dead;
  }

  get instructions(): string | undefined {
    return this.client.getInstructions();
  }

  listTools(options?: McpCallOptions): Promise<McpToolDefinition[]> {
    if (options?.signal !== undefined || options?.timeoutMs !== undefined) {
      return this.fetchTools(options);
    }
    // Cached for the connection's life; a `tools/list_changed`
    // notification drops the cache.
    this.toolList ??= this.fetchTools(options);
    const pending = this.toolList;
    pending.catch(() => {
      if (this.toolList === pending) this.toolList = undefined;
    });
    return pending;
  }

  listResources(options?: McpCallOptions): Promise<McpResourceDefinition[]> {
    if (options?.signal !== undefined || options?.timeoutMs !== undefined) {
      return this.fetchResources(options);
    }
    this.resourceList ??= this.fetchResources(options);
    const pending = this.resourceList;
    pending.catch(() => {
      if (this.resourceList === pending) this.resourceList = undefined;
    });
    return pending;
  }

  private async fetchResources(options?: McpCallOptions): Promise<McpResourceDefinition[]> {
    return this.fetchPaged({
      what: "resources/list",
      options,
      page: async (cursor, timeout) => {
        const result = await this.client.listResources(
          cursor === undefined ? undefined : { cursor },
          requestOptions({ ...options, timeoutMs: timeout }),
        );
        return {
          items: result.resources.map((resource) => ({
            uri: resource.uri,
            name: resource.name,
            ...(resource.title !== undefined && { title: resource.title }),
            ...(resource.description !== undefined && { description: resource.description }),
            ...(resource.mimeType !== undefined && { mimeType: resource.mimeType }),
            ...(resource.size !== undefined && { size: resource.size }),
          })),
          nextCursor: result.nextCursor,
        };
      },
    });
  }

  listResourceTemplates(options?: McpCallOptions): Promise<McpResourceTemplateDefinition[]> {
    if (options?.signal !== undefined || options?.timeoutMs !== undefined) {
      return this.fetchResourceTemplates(options);
    }
    this.resourceTemplateList ??= this.fetchResourceTemplates(options);
    const pending = this.resourceTemplateList;
    pending.catch(() => {
      if (this.resourceTemplateList === pending) this.resourceTemplateList = undefined;
    });
    return pending;
  }

  private async fetchResourceTemplates(
    options?: McpCallOptions,
  ): Promise<McpResourceTemplateDefinition[]> {
    return this.fetchPaged({
      what: "resources/templates/list",
      options,
      page: async (cursor, timeout) => {
        const result = await this.client.listResourceTemplates(
          cursor === undefined ? undefined : { cursor },
          requestOptions({ ...options, timeoutMs: timeout }),
        );
        return {
          items: result.resourceTemplates.map((resource) => ({
            uriTemplate: resource.uriTemplate,
            name: resource.name,
            ...(resource.title !== undefined && { title: resource.title }),
            ...(resource.description !== undefined && { description: resource.description }),
            ...(resource.mimeType !== undefined && { mimeType: resource.mimeType }),
          })),
          nextCursor: result.nextCursor,
        };
      },
    });
  }

  async readResource(params: {
    readonly uri: string;
    readonly options?: McpCallOptions;
  }): Promise<McpResourceContent[]> {
    const result = await this.guard({
      signal: params.options?.signal,
      run: () => this.client.readResource({ uri: params.uri }, requestOptions(params.options)),
    });
    return result.contents.map((content) => ({
      uri: content.uri,
      ...(content.mimeType !== undefined && { mimeType: content.mimeType }),
      ...("text" in content && { text: content.text }),
      ...("blob" in content && { blob: content.blob }),
    }));
  }

  listPrompts(options?: McpCallOptions): Promise<McpPromptDefinition[]> {
    if (options?.signal !== undefined || options?.timeoutMs !== undefined) {
      return this.fetchPrompts(options);
    }
    this.promptList ??= this.fetchPrompts(options);
    const pending = this.promptList;
    pending.catch(() => {
      if (this.promptList === pending) this.promptList = undefined;
    });
    return pending;
  }

  private async fetchPrompts(options?: McpCallOptions): Promise<McpPromptDefinition[]> {
    return this.fetchPaged({
      what: "prompts/list",
      options,
      page: async (cursor, timeout) => {
        const result = await this.client.listPrompts(
          cursor === undefined ? undefined : { cursor },
          requestOptions({ ...options, timeoutMs: timeout }),
        );
        return {
          items: result.prompts.map((prompt) => ({
            name: prompt.name,
            ...(prompt.title !== undefined && { title: prompt.title }),
            ...(prompt.description !== undefined && { description: prompt.description }),
            ...(prompt.arguments !== undefined && {
              arguments: prompt.arguments.map((argument) => ({
                name: argument.name,
                ...(argument.description !== undefined && { description: argument.description }),
                ...(argument.required !== undefined && { required: argument.required }),
              })),
            }),
          })),
          nextCursor: result.nextCursor,
        };
      },
    });
  }

  async getPrompt(params: {
    readonly name: string;
    readonly arguments?: Readonly<Record<string, string>>;
    readonly options?: McpCallOptions;
  }): Promise<McpPromptResult> {
    const result = await this.guard({
      signal: params.options?.signal,
      run: () =>
        this.client.getPrompt(
          {
            name: params.name,
            ...(params.arguments !== undefined && { arguments: { ...params.arguments } }),
          },
          requestOptions(params.options),
        ),
    });
    return {
      ...(result.description !== undefined && { description: result.description }),
      messages: result.messages.map((message) => ({
        role: message.role,
        content: normalizeContentBlock(message.content as unknown as Record<string, unknown>),
      })),
    };
  }

  private async fetchPaged<T>(params: {
    readonly what: string;
    readonly options?: McpCallOptions;
    readonly page: (
      cursor: string | undefined,
      timeout: number,
    ) => Promise<{ readonly items: T[]; readonly nextCursor?: string }>;
  }): Promise<T[]> {
    const deadline =
      this.clock.currentTimeMs() + (params.options?.timeoutMs ?? DEFAULT_MCP_TIMEOUT_MS);
    const items: T[] = [];
    const cursors = new Set<string>();
    let cursor: string | undefined;
    for (let page = 0; ; page += 1) {
      if (page >= MAX_MCP_LIST_PAGES) {
        throw new Error(`${params.what} returned more than ${MAX_MCP_LIST_PAGES} pages`);
      }
      const remaining = deadline - this.clock.currentTimeMs();
      if (remaining <= 0) throw new Error(`${params.what} did not finish in time`);
      if (cursor !== undefined) {
        if (cursors.has(cursor)) throw new Error(`${params.what} returned a cursor cycle`);
        cursors.add(cursor);
      }
      const response = await this.guard({
        signal: params.options?.signal,
        run: () => params.page(cursor, remaining),
      });
      items.push(...response.items);
      if (items.length > MAX_LISTED_MCP_ITEMS) {
        throw new Error(`${params.what} returned more than ${MAX_LISTED_MCP_ITEMS} items`);
      }
      cursor = response.nextCursor;
      if (cursor === undefined) return items;
    }
  }

  /** Every page of `tools/list`, bounded in pages, tools and total time. */
  private async fetchTools(options?: McpCallOptions): Promise<McpToolDefinition[]> {
    const deadline = this.clock.currentTimeMs() + (options?.timeoutMs ?? DEFAULT_MCP_TIMEOUT_MS);
    const tools: McpToolDefinition[] = [];
    const cursors = new Set<string>();
    let cursor: string | undefined;
    for (let page = 0; ; page += 1) {
      if (page >= MAX_TOOL_LIST_PAGES) {
        throw new Error(`tools/list returned more than ${MAX_TOOL_LIST_PAGES} pages`);
      }
      const remaining = deadline - this.clock.currentTimeMs();
      if (remaining <= 0) throw new Error("tools/list did not finish in time");
      const pageCursor = cursor;
      if (pageCursor !== undefined) {
        if (cursors.has(pageCursor)) throw new Error("tools/list returned a cursor cycle");
        cursors.add(pageCursor);
      }
      const result = await this.guard({
        signal: options?.signal,
        run: () =>
          this.client.listTools(pageCursor !== undefined ? { cursor: pageCursor } : undefined, {
            ...(options?.signal !== undefined && { signal: options.signal }),
            timeout: remaining,
          }),
      });
      for (const t of result.tools) {
        tools.push({
          name: t.name,
          ...(t.description !== undefined && { description: t.description }),
          inputSchema: t.inputSchema as Readonly<Record<string, unknown>>,
        });
      }
      if (tools.length > MAX_LISTED_TOOLS) {
        throw new Error(`tools/list returned more than ${MAX_LISTED_TOOLS} tools`);
      }
      cursor = result.nextCursor;
      if (cursor === undefined) return tools;
    }
  }

  async callTool(params: {
    readonly name: string;
    readonly arguments: Readonly<Record<string, unknown>>;
    readonly options?: McpCallOptions;
  }): Promise<McpToolResult> {
    const response = await this.guard({
      signal: params.options?.signal,
      run: () =>
        this.client.callTool(
          { name: params.name, arguments: { ...params.arguments } },
          undefined,
          requestOptions(params.options),
        ),
    });
    const content = Array.isArray(response.content) ? response.content : [];
    return {
      ...(response.isError === true && { isError: true }),
      content: content.map((block) => normalizeContentBlock(block as Record<string, unknown>)),
    };
  }

  async close(): Promise<void> {
    this.dead = true;
    await this.client.close().catch(() => {});
  }

  /**
   * Run a request; a failure that is not an MCP protocol error (the
   * server answered with an error, the request timed out) and not the
   * caller's own abort means the connection itself broke, so the client is
   * marked dead. With `closeOnTimeout`, a timeout or abort does too.
   */
  private async guard<T>(params: {
    readonly signal: AbortSignal | undefined;
    readonly run: () => Promise<T>;
  }): Promise<T> {
    try {
      return await params.run();
    } catch (err) {
      const protocolError = err instanceof McpError && err.code !== ErrorCode.ConnectionClosed;
      const aborted = params.signal?.aborted === true;
      const timedOut = err instanceof McpError && err.code === ErrorCode.RequestTimeout;
      if (!protocolError && !aborted) this.dead = true;
      if (this.closeOnTimeout && (aborted || timedOut)) this.dead = true;
      throw err;
    }
  }
}

function requestOptions(options: McpCallOptions | undefined) {
  return {
    ...(options?.signal !== undefined && { signal: options.signal }),
    ...(options?.timeoutMs !== undefined && { timeout: options.timeoutMs }),
  };
}

function normalizeContentBlock(block: Record<string, unknown>): McpContentBlock {
  const type = typeof block["type"] === "string" ? block["type"] : "text";
  if (type === "image") {
    return {
      type: "image",
      data: typeof block["data"] === "string" ? block["data"] : "",
      mimeType:
        typeof block["mimeType"] === "string" ? block["mimeType"] : "application/octet-stream",
    };
  }
  if (type === "resource") {
    const resource = (block["resource"] as Record<string, unknown> | undefined) ?? {};
    return {
      type: "resource",
      resource: {
        uri: typeof resource["uri"] === "string" ? resource["uri"] : "",
        ...(typeof resource["text"] === "string" && { text: resource["text"] }),
        ...(typeof resource["blob"] === "string" && { blob: resource["blob"] }),
        ...(typeof resource["mimeType"] === "string" && { mimeType: resource["mimeType"] }),
      },
    };
  }
  if (type === "text") {
    return { type: "text", text: typeof block["text"] === "string" ? block["text"] : "" };
  }
  // Unknown content type (audio, resource_link, …): keep it visible as text.
  return { type: "text", text: JSON.stringify(block) };
}
