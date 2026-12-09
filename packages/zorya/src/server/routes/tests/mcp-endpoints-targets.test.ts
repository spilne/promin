// ---------------------------------------------------------------------------
// MCP endpoints exposing agents and workflows, end to end: a real
// ZoryaServer with LocalAgents over a scripted LLM and LocalWorkflows, and
// an MCP SDK client talking to it through `server.handle`. The scope
// authorizer lets a caller act only in the namespace its `x-tenant` header
// names, and keeps the "globex-bot" agent to the globex namespace.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import {
  InMemoryAgentRegistry,
  InMemoryMcpEndpointRegistry,
  InMemoryMemoryStore,
  InMemoryPendingApprovalStore,
  resolveLocalAgent,
  tool,
  type LLMProvider,
  type RegisteredAgent,
} from "@promin/agent";
import { succeed } from "@spilne/perfect-core";
import {
  FakeWallClock,
  InMemoryNamespaceRegistry,
  InMemoryWorkflowStorage,
  createWorkflowRunner,
  workflow,
  type Workflow,
} from "@promin/workflow";
import { z } from "zod";
import { ZoryaServer } from "../../server.ts";
import {
  principalRef,
  type Principal,
  type SecurityPermission,
  type ZoryaSecurity,
} from "../../security/index.ts";
import { ZoryaAgents } from "../../services/agents/index.ts";
import { ZoryaMcpEndpoints } from "../../services/mcp-endpoints/index.ts";
import { LocalWorkflows } from "../../services/workflows/index.ts";
import type { ScopeAuthorizer } from "../agent-gateway-kit.ts";

const API_KEY = "operator-key";

const backend = (tools: string[] = []) => ({
  type: "local" as const,
  model: { provider: "anthropic", id: "claude-sonnet-4-6" },
  role: { inline: { systemPrompt: "Helpful", tools } },
});

const authorizeScope: ScopeAuthorizer = ({ req, scope }) =>
  scope.kind === "operator"
    ? req.headers.get("x-operator") === "yes"
    : req.headers.get("x-tenant") === scope.namespaceId &&
      (scope.agentId !== "globex-bot" || scope.namespaceId === "globex");

/** Echoes the last user message; asks for the approval-gated `deploy` when told to deploy. */
const llm: LLMProvider = {
  chat: async ({ messages }) => {
    const users = messages.filter((m) => m.role === "user");
    const last = users[users.length - 1];
    const text = typeof last?.content === "string" ? last.content : "";
    if (text.includes("deploy")) {
      return {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [{ id: "call-1", name: "deploy", input: { env: "prod" } }],
      };
    }
    return { content: `you said: ${text} (turn ${users.length})`, finishReason: "stop" };
  },
};

const deploy = tool({
  name: "deploy",
  description: "Deploy a service.",
  parameters: z.object({ env: z.string() }),
  requireApproval: true,
  execute: async ({ env }) => `deployed to ${env}`,
});

const add = tool({
  name: "add",
  description: "Add two numbers.",
  parameters: z.object({ a: z.number(), b: z.number() }),
  execute: async ({ a, b }) => a + b,
});

const double = workflow<{ n: number }>({ name: "double" })
  .step("double", ({ input }) => succeed(input.n * 2))
  .build() as Workflow<unknown, unknown>;

const gate = workflow<unknown>({ name: "gate" })
  .waitForSignal("wait", { signalName: "go" })
  .build() as Workflow<unknown, unknown>;

async function boot(params: { security?: ZoryaSecurity } = {}) {
  const storage = new InMemoryWorkflowStorage();
  const runner = createWorkflowRunner({ storage });
  const workflows = new LocalWorkflows({
    storage,
    runner,
    definitions: { double, gate },
    sleepScanIntervalMs: 0,
    signalScanIntervalMs: 0,
  });
  const memory = new InMemoryMemoryStore();
  const approvals = new InMemoryPendingApprovalStore();
  const agentRegistry = new InMemoryAgentRegistry();
  await agentRegistry.register({
    id: "helper",
    backend: backend(["deploy"]),
    metadata: { description: "Helps with anything.", capabilities: [], tags: [] },
  });
  await agentRegistry.register({ id: "globex-bot", backend: backend() });
  const agents = new ZoryaAgents({
    registry: agentRegistry,
    approvals,
    memory,
    resolve: (recipe: RegisteredAgent) =>
      resolveLocalAgent(recipe, {
        runner,
        memory,
        approvals,
        llm: () => llm,
        tools: { deploy },
      }),
    authorizeScope,
  });
  const namespaces = new InMemoryNamespaceRegistry();
  await namespaces.create({ id: "acme" });
  await namespaces.create({ id: "globex" });
  const clock = FakeWallClock.create(0);
  const registry = new InMemoryMcpEndpointRegistry();
  await registry.register({
    id: "ops",
    title: "Ops",
    tools: [
      { kind: "tool", tool: "add" },
      { kind: "agent", agent: "helper" },
      { kind: "agent", agent: "globex-bot" },
      { kind: "workflow", workflow: "double" },
      { kind: "workflow", workflow: "gate", name: "hold" },
    ],
  });
  const endpoints = new ZoryaMcpEndpoints({
    registry,
    tools: [{ add }],
    clock,
    maxWorkflowWaitMs: 2_000,
    workflowInputSchema: ({ workflow: name }) =>
      name === "double"
        ? { type: "object", properties: { n: { type: "integer" } }, required: ["n"] }
        : null,
    onToolError: () => {},
  });
  const server = new ZoryaServer({
    ...(params.security ? { security: params.security } : { apiKeys: [API_KEY] }),
    workflows,
    agents,
    namespaces,
    mcpEndpoints: endpoints,
  });
  return { server, storage, clock, memory };
}

async function connect(params: {
  server: ZoryaServer;
  path: string;
  headers?: Record<string, string>;
}): Promise<Client> {
  const transport = new StreamableHTTPClientTransport(new URL(`http://zorya.test${params.path}`), {
    requestInit: {
      headers: { authorization: `Bearer ${API_KEY}`, ...params.headers },
    },
    fetch: (url, init) => params.server.handle(new Request(String(url), init)),
  });
  const client = new Client({ name: "test", version: "1" });
  await client.connect(transport);
  return client;
}

const acme = { "x-tenant": "acme", "x-zorya-resource": "alice" };

/** Yield to the event loop until `predicate` holds, bounded by iterations. */
async function until(predicate: () => boolean | Promise<boolean>): Promise<void> {
  for (let i = 0; i < 2_000; i++) {
    if (await predicate()) return;
    await new Promise((r) => setTimeout(r, 0));
  }
  throw new Error("condition never held");
}

describe("MCP endpoints exposing agents", () => {
  it("lists only the agents the tenant's namespace may use", async () => {
    const { server } = await boot();
    const client = await connect({ server, path: "/ns/acme/mcp/ops", headers: acme });
    const names = (await client.listTools()).tools.map((t) => t.name);
    expect(names).toEqual(["add", "helper", "double", "double_status", "hold", "hold_status"]);
    const refused = await client.callTool({ name: "globex-bot", arguments: { message: "hi" } });
    expect(refused.isError).toBe(true);
    await client.close();

    const globex = await connect({
      server,
      path: "/ns/globex/mcp/ops",
      headers: { "x-tenant": "globex", "x-zorya-resource": "gina" },
    });
    expect((await globex.listTools()).tools.map((t) => t.name)).toContain("globex-bot");
    const reply = await globex.callTool({ name: "globex-bot", arguments: { message: "hi" } });
    expect(reply.structuredContent).toMatchObject({ status: "completed" });
    await globex.close();
  });

  it("runs a thread turn, continues it, and keeps the thread to its resource", async () => {
    const { server, memory } = await boot();
    const client = await connect({ server, path: "/ns/acme/mcp/ops", headers: acme });
    const first = await client.callTool({ name: "helper", arguments: { message: "hello" } });
    expect(first.isError).toBeFalsy();
    const reply = first.structuredContent as { threadId: string; text: string; status: string };
    expect(reply).toMatchObject({ status: "completed", text: "you said: hello (turn 1)" });

    const second = await client.callTool({
      name: "helper",
      arguments: { message: "again", threadId: reply.threadId },
    });
    expect(second.structuredContent).toMatchObject({
      threadId: reply.threadId,
      text: "you said: again (turn 2)",
    });
    const threads = await memory.listThreads({ namespaceId: "acme", resourceId: "alice" });
    expect(threads.map((t) => t.threadId)).toContain(reply.threadId);
    await client.close();

    const bob = await connect({
      server,
      path: "/ns/acme/mcp/ops",
      headers: { "x-tenant": "acme", "x-zorya-resource": "bob" },
    });
    const stolen = await bob.callTool({
      name: "helper",
      arguments: { message: "let me in", threadId: reply.threadId },
    });
    expect(stolen.isError).toBe(true);
    expect(JSON.stringify(stolen.content)).toContain("thread_not_found");
    await bob.close();
  });

  it("answers with the approvals a turn waits for instead of blocking", async () => {
    const { server } = await boot();
    const client = await connect({ server, path: "/ns/acme/mcp/ops", headers: acme });
    const result = await client.callTool({
      name: "helper",
      arguments: { message: "please deploy", threadId: "t-deploy" },
    });
    expect(result.isError).toBeFalsy();
    expect(result.structuredContent).toMatchObject({
      status: "awaiting_approval",
      threadId: "t-deploy",
      approvals: [{ toolName: "deploy", input: { env: "prod" } }],
    });
    await client.close();
  });

  it("needs a tenant and a resource", async () => {
    const { server } = await boot();
    const noResource = await connect({
      server,
      path: "/ns/acme/mcp/ops",
      headers: { "x-tenant": "acme" },
    });
    const missing = await noResource.callTool({ name: "helper", arguments: { message: "hi" } });
    expect(missing.isError).toBe(true);
    expect(JSON.stringify(missing.content)).toContain("X-Zorya-Resource");
    await noResource.close();

    const operator = await connect({ server, path: "/mcp/ops", headers: { "x-operator": "yes" } });
    const global = await operator.callTool({ name: "helper", arguments: { message: "hi" } });
    expect(global.isError).toBe(true);
    await operator.close();
  });
});

describe("MCP endpoints exposing workflows", () => {
  it("starts a run with validated input in the tenant's namespace and reads its result", async () => {
    const { server, storage } = await boot();
    const client = await connect({ server, path: "/ns/acme/mcp/ops", headers: acme });
    const listed = await client.listTools();
    expect(listed.tools.find((t) => t.name === "double")?.inputSchema).toMatchObject({
      properties: { input: { required: ["n"] }, waitMs: { maximum: 2_000 } },
      required: ["input"],
    });

    const bad = await client.callTool({ name: "double", arguments: { input: { n: "x" } } });
    expect(bad.isError).toBe(true);

    const started = await client.callTool({ name: "double", arguments: { input: { n: 21 } } });
    const { runId } = started.structuredContent as { runId: string };
    const stored = await storage.loadWorkflow(runId);
    expect(stored).toMatchObject({ workflowName: "double", namespace: "acme" });
    expect(stored?.runSource).toBe("api");
    await until(async () => (await storage.loadWorkflow(runId))?.status === "completed");

    const status = await client.callTool({ name: "double_status", arguments: { runId } });
    expect(status.structuredContent).toEqual({
      runId,
      status: "completed",
      ended: true,
      result: 42,
    });
    await client.close();
  });

  it("does not read runs of another namespace or another workflow", async () => {
    const { server } = await boot();
    const globex = await connect({
      server,
      path: "/ns/globex/mcp/ops",
      headers: { "x-tenant": "globex", "x-zorya-resource": "gina" },
    });
    const started = await globex.callTool({ name: "double", arguments: { input: { n: 1 } } });
    const { runId } = started.structuredContent as { runId: string };
    await globex.close();

    const client = await connect({ server, path: "/ns/acme/mcp/ops", headers: acme });
    const foreign = await client.callTool({ name: "double_status", arguments: { runId } });
    expect(foreign.isError).toBe(true);
    const otherWorkflow = await client.callTool({ name: "hold_status", arguments: { runId } });
    expect(otherWorkflow.isError).toBe(true);
    await client.close();
  });

  it("waits a bounded time for a run, and stops waiting when the request aborts", async () => {
    const { server, storage, clock } = await boot();
    const client = await connect({ server, path: "/ns/acme/mcp/ops", headers: acme });
    // The call's own timeout timer is pending while the tool runs; the wait
    // adds its sleep. The requested minute is capped at maxWorkflowWaitMs.
    let settled = false;
    const waiting = client
      .callTool({ name: "hold", arguments: { waitMs: 60_000 } })
      .finally(() => (settled = true));
    let advanced = 0;
    while (!settled) {
      await until(() => settled || clock.pendingCount() >= 2);
      if (settled) break;
      clock.advance(500);
      advanced += 500;
    }
    const timedOut = (await waiting).structuredContent as { runId: string; ended: boolean };
    expect(timedOut.ended).toBe(false);
    expect(advanced).toBe(2_000);
    await client.close();

    const controller = new AbortController();
    const aborted = server.handle(
      new Request("http://zorya.test/ns/acme/mcp/ops", {
        method: "POST",
        signal: controller.signal,
        headers: {
          "content-type": "application/json",
          accept: "application/json, text/event-stream",
          authorization: `Bearer ${API_KEY}`,
          ...acme,
        },
        body: JSON.stringify({
          jsonrpc: "2.0",
          id: 1,
          method: "tools/call",
          params: { name: "hold_status", arguments: { runId: timedOut.runId, waitMs: 2_000 } },
        }),
      }),
    );
    await until(() => clock.pendingCount() >= 2);
    controller.abort(new Error("client went away"));
    await aborted;
    await until(() => clock.pendingCount() === 0);
    // Only the wait stopped: the run still waits for its signal.
    expect((await storage.loadWorkflow(timedOut.runId))?.status).not.toBe("cancelled");
  });

  it("refuses a start the security policy does not allow", async () => {
    const denied: string[] = [];
    const service: Principal = {
      kind: "service-account",
      id: "ide",
      accessRoles: {},
      canActFor: true,
    };
    const user = (id: string): Principal => ({
      kind: "user",
      id,
      accessRoles: {},
      canActFor: false,
    });
    const security: ZoryaSecurity = {
      authenticate: async () => service,
      resolvePrincipal: async (ref) => (ref.kind === "user" ? user(ref.id) : undefined),
      resolveIdentity: async ({ actor, asserted }) => ({
        actor,
        effective: asserted ?? principalRef(actor),
      }),
      identityFilter: async ({ namespaceId }) => ({ kind: "namespace", namespaceId }),
      authorize: async ({ permission, resource }) => {
        const p: SecurityPermission = permission;
        if (
          p.resource === "run" &&
          p.action === "trigger" &&
          resource.namespaceId === "globex" &&
          resource.id === "double"
        ) {
          denied.push(`${p.resource}:${p.action}:${resource.id}`);
          return { allowed: false, reason: "permission_denied" };
        }
        return { allowed: true, reason: "access_role_allow" };
      },
      recordAudit: async () => {},
    };
    const { server } = await boot({ security });
    const globex = await connect({
      server,
      path: "/ns/globex/mcp/ops",
      headers: { "x-tenant": "globex", "x-zorya-resource": "gina" },
    });
    const refused = await globex.callTool({ name: "double", arguments: { input: { n: 1 } } });
    expect(refused.isError).toBe(true);
    expect(JSON.stringify(refused.content)).toContain("Permission denied");
    expect(denied).toEqual(["run:trigger:double"]);
    // Agents still run there: only the start was refused.
    const reply = await globex.callTool({ name: "globex-bot", arguments: { message: "hi" } });
    expect(reply.structuredContent).toMatchObject({ status: "completed" });
    await globex.close();
  });
});

describe("/api/mcp-endpoints with agents and workflows", () => {
  const api = (path: string) =>
    new Request(`http://zorya.test${path}`, {
      headers: { authorization: `Bearer ${API_KEY}`, "x-operator": "yes" },
    });

  it("lists agents and workflows in the catalog", async () => {
    const { server } = await boot();
    const res = await server.handle(api("/api/mcp-endpoints/_catalog"));
    const body = (await res.json()) as {
      agents: Array<{ id: string; description: string | null; enabled: boolean }>;
      workflows: Array<{ name: string }>;
    };
    expect(body.agents.map((a) => a.id)).toEqual(["globex-bot", "helper"]);
    expect(body.agents.find((a) => a.id === "helper")?.description).toBe("Helps with anything.");
    expect(body.workflows).toEqual([{ name: "double" }, { name: "gate" }]);
  });

  it("previews agent and workflow tools with their bindings", async () => {
    const { server } = await boot();
    const res = await server.handle(api("/api/mcp-endpoints/ops/tools"));
    const body = (await res.json()) as {
      tools: Array<{ name: string; kind: string; ref: string }>;
    };
    expect(body.tools.map((t) => `${t.name}:${t.kind}:${t.ref}`)).toEqual([
      "add:tool:add",
      "helper:agent:helper",
      "globex-bot:agent:globex-bot",
      "double:workflow:double",
      "double_status:workflow:double",
      "hold:workflow:gate",
      "hold_status:workflow:gate",
    ]);
  });
});
