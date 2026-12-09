// ---------------------------------------------------------------------------
// Agent and workflow bindings: how they are stored, compiled from
// definitions, resolved through their hosts into MCP tools, and served.
// The hosts are manual fakes that record what they were asked.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { FakeWallClock } from "@promin/workflow";
import { z } from "zod";
import { tool } from "../../tool.ts";
import { InMemoryMcpEndpointRegistry } from "../../versioned-registry/in-memory-registries.ts";
import { RegistryInputError } from "../../versioned-registry/types.ts";
import { compileMcpEndpoint, mcpEndpoint } from "../define-mcp-endpoint.ts";
import { McpEndpoint } from "../mcp-endpoint-builder.ts";
import { handleMcpEndpointRequest } from "../mcp-endpoint-handler.ts";
import { waitForMcpWorkflowRun } from "../mcp-endpoint-target-tools.ts";
import { resolveMcpEndpointTools } from "../resolve-mcp-endpoint-tools.ts";
import type {
  McpEndpointAgentHost,
  McpEndpointAgentRunParams,
  McpEndpointAgentRunResult,
  McpEndpointBinding,
  McpEndpointWorkflowHost,
  McpEndpointWorkflowRun,
  RegisteredMcpEndpoint,
  ResolvedMcpEndpointTools,
} from "../types.ts";

const add = tool({
  name: "add",
  description: "Add two numbers.",
  parameters: z.object({ a: z.number(), b: z.number() }),
  execute: async ({ a, b }) => a + b,
});

function fakeAgents(params: {
  readonly agents: Record<string, { description: string | null; enabled: boolean }>;
  readonly run?: (p: McpEndpointAgentRunParams) => Promise<McpEndpointAgentRunResult>;
}): McpEndpointAgentHost & { readonly calls: McpEndpointAgentRunParams[] } {
  const calls: McpEndpointAgentRunParams[] = [];
  return {
    calls,
    describe: async (binding) => params.agents[binding.agent] ?? null,
    run: async (p) => {
      calls.push(p);
      return (
        params.run?.(p) ??
        Promise.resolve({
          status: "completed",
          threadId: p.threadId,
          text: `echo: ${p.message}`,
          finishReason: "stop",
        })
      );
    },
  };
}

function fakeWorkflows(params: {
  readonly workflows: Record<string, Readonly<Record<string, unknown>> | null>;
}): McpEndpointWorkflowHost & {
  readonly started: Array<{ workflow: string; input: unknown; waitMs: number; ns?: string }>;
  readonly runs: Map<string, McpEndpointWorkflowRun>;
} {
  const started: Array<{ workflow: string; input: unknown; waitMs: number; ns?: string }> = [];
  const runs = new Map<string, McpEndpointWorkflowRun>();
  return {
    started,
    runs,
    describe: async (binding) =>
      Object.hasOwn(params.workflows, binding.workflow)
        ? { description: null, inputSchema: params.workflows[binding.workflow] ?? null }
        : null,
    start: async (p) => {
      started.push({
        workflow: p.binding.workflow,
        input: p.input,
        waitMs: p.waitMs,
        ...(p.scope.namespaceId !== undefined && { ns: p.scope.namespaceId }),
      });
      const run = { runId: `run-${started.length}`, status: "running", ended: false };
      runs.set(run.runId, run);
      return run;
    },
    status: async (p) => {
      const run = runs.get(p.runId);
      if (!run) throw new Error(`no run ${p.runId}`);
      return run;
    },
  };
}

function registered(tools: ReadonlyArray<McpEndpointBinding>): Promise<RegisteredMcpEndpoint> {
  return new InMemoryMcpEndpointRegistry().register({ id: "demo", tools });
}

async function connect(params: {
  endpoint: RegisteredMcpEndpoint;
  tools: ResolvedMcpEndpointTools;
  scope?: { namespaceId?: string; resourceId?: string };
}): Promise<Client> {
  const transport = new StreamableHTTPClientTransport(new URL("http://zorya.test/mcp/demo"), {
    fetch: (url, init) =>
      handleMcpEndpointRequest({
        req: new Request(String(url), init),
        endpoint: params.endpoint,
        tools: params.tools,
        scope: params.scope ?? {},
      }),
  });
  const client = new Client({ name: "test", version: "1" });
  await client.connect(transport);
  return client;
}

describe("agent and workflow bindings in the registry", () => {
  it("stores agent and workflow bindings with their pins and overrides", async () => {
    const registry = new InMemoryMcpEndpointRegistry();
    const entry = await registry.register({
      id: "ops",
      tools: [
        { kind: "agent", agent: "support", version: "v2", name: "ask_support" },
        { kind: "workflow", workflow: "refund", description: "Refund an order." },
      ],
    });
    expect(entry.tools).toEqual([
      { kind: "agent", agent: "support", version: "v2", name: "ask_support" },
      { kind: "workflow", workflow: "refund", description: "Refund an order." },
    ]);
  });

  it("rejects entries without a kind, a reference or with a tool version", async () => {
    const registry = new InMemoryMcpEndpointRegistry();
    for (const bad of [
      { tool: "add" },
      { kind: "agent" },
      { kind: "workflow", workflow: "" },
      { kind: "tool", tool: "add", version: "v1" },
      { kind: "agent", agent: "a", version: "" },
      { kind: "nope", tool: "add" },
    ]) {
      await expect(
        registry.register({ id: "ops", tools: [bad as unknown as McpEndpointBinding] }),
      ).rejects.toBeInstanceOf(RegistryInputError);
    }
  });
});

describe("agent and workflow entries in definitions", () => {
  it("compiles agent and workflow entries into bindings", () => {
    const compiled = compileMcpEndpoint({
      definition: mcpEndpoint({
        id: "ops",
        tools: ["add", { agent: "support", name: "ask" }, { workflow: "refund", version: "v3" }],
      }),
    });
    expect(compiled.input.tools).toEqual([
      { kind: "tool", tool: "add" },
      { kind: "agent", agent: "support", name: "ask" },
      { kind: "workflow", workflow: "refund", version: "v3" },
    ]);
  });

  it("builds agent and workflow entries and checks the status tool name", () => {
    const def = McpEndpoint.builder("ops")
      .agent("support")
      .workflow({ workflow: "refund" })
      .build();
    expect(def.tools).toEqual([{ agent: "support" }, { workflow: "refund" }]);
    expect(() =>
      McpEndpoint.builder("ops")
        .workflow({ workflow: "refund", name: "r".repeat(125) })
        .build(),
    ).toThrow(/not a valid MCP tool name/);
  });
});

describe("resolving agent and workflow bindings", () => {
  it("leaves agents and workflows out without a host", async () => {
    const resolved = await resolveMcpEndpointTools({
      endpoint: await registered([
        { kind: "agent", agent: "support" },
        { kind: "workflow", workflow: "refund" },
      ]),
      shared: {},
    });
    expect(resolved.tools.size).toBe(0);
    expect(resolved.skipped).toEqual([
      { kind: "agent", ref: "support", private: false, code: "unsupported" },
      { kind: "workflow", ref: "refund", private: false, code: "unsupported" },
    ]);
  });

  it("exposes one tool per agent and two per workflow, with reasons for the rest", async () => {
    const resolved = await resolveMcpEndpointTools({
      endpoint: await registered([
        { kind: "agent", agent: "support" },
        { kind: "agent", agent: "missing" },
        { kind: "agent", agent: "off" },
        { kind: "workflow", workflow: "refund" },
        { kind: "workflow", workflow: "unknown" },
        { kind: "tool", tool: "add", name: "refund_status" },
        { kind: "workflow", workflow: "refund", name: "support" },
        { kind: "workflow", workflow: "refund", name: "w".repeat(125) },
      ]),
      shared: { add },
      agents: fakeAgents({
        agents: {
          support: { description: "Answers support questions.", enabled: true },
          off: { description: null, enabled: false },
        },
      }),
      workflows: fakeWorkflows({ workflows: { refund: null } }),
    });
    expect([...resolved.tools.keys()]).toEqual(["support", "refund", "refund_status"]);
    expect(resolved.tools.get("support")).toMatchObject({ kind: "agent", ref: "support" });
    expect(resolved.tools.get("support")?.tool.kind).toBe("scoped");
    expect(resolved.tools.get("support")?.description).toContain("Answers support questions.");
    expect(resolved.skipped.map((s) => `${s.kind}:${s.ref}:${s.code}`)).toEqual([
      "agent:missing:not_found",
      "agent:off:disabled",
      "workflow:unknown:not_found",
      "tool:add:name_taken",
      "workflow:refund:name_taken",
      "workflow:refund:invalid_name",
    ]);
  });
});

describe("serving agent tools", () => {
  it("runs a turn on a new thread and continues it", async () => {
    const agents = fakeAgents({ agents: { support: { description: null, enabled: true } } });
    const endpoint = await registered([{ kind: "agent", agent: "support" }]);
    const tools = await resolveMcpEndpointTools({ endpoint, shared: {}, agents });
    const client = await connect({
      endpoint,
      tools,
      scope: { namespaceId: "acme", resourceId: "alice" },
    });
    const listed = await client.listTools();
    expect(listed.tools[0]?.inputSchema).toMatchObject({ required: ["message"] });

    const first = await client.callTool({ name: "support", arguments: { message: "hi" } });
    const reply = first.structuredContent as { threadId: string; text: string; status: string };
    expect(reply).toMatchObject({ status: "completed", text: "echo: hi" });
    expect(reply.threadId).toMatch(/^mcp-/);

    await client.callTool({
      name: "support",
      arguments: { message: "again", threadId: reply.threadId },
    });
    expect(agents.calls.map((c) => [c.threadId, c.message, c.scope.resourceId])).toEqual([
      [reply.threadId, "hi", "alice"],
      [reply.threadId, "again", "alice"],
    ]);
    await client.close();
  });

  it("needs a namespace and a resource", async () => {
    const agents = fakeAgents({ agents: { support: { description: null, enabled: true } } });
    const endpoint = await registered([{ kind: "agent", agent: "support" }]);
    const tools = await resolveMcpEndpointTools({ endpoint, shared: {}, agents });
    const client = await connect({ endpoint, tools, scope: { namespaceId: "acme" } });
    const result = await client.callTool({ name: "support", arguments: { message: "hi" } });
    expect(result.isError).toBe(true);
    expect(agents.calls).toHaveLength(0);
    await client.close();
  });

  it("answers with the approvals a suspended turn waits for", async () => {
    const agents = fakeAgents({
      agents: { support: { description: null, enabled: true } },
      run: async (p) => ({
        status: "awaiting_approval",
        threadId: p.threadId,
        approvals: [{ toolCallId: "c1", toolName: "refund", input: { id: 1 }, expiresAt: null }],
      }),
    });
    const endpoint = await registered([{ kind: "agent", agent: "support" }]);
    const tools = await resolveMcpEndpointTools({ endpoint, shared: {}, agents });
    const client = await connect({
      endpoint,
      tools,
      scope: { namespaceId: "acme", resourceId: "alice" },
    });
    const result = await client.callTool({
      name: "support",
      arguments: { message: "refund order 1", threadId: "t-1" },
    });
    expect(result.isError).toBeFalsy();
    expect(result.structuredContent).toMatchObject({
      status: "awaiting_approval",
      threadId: "t-1",
      approvals: [{ toolCallId: "c1", toolName: "refund" }],
    });
    await client.close();
  });

  it("answers `running` when the turn outlives its wait, without cancelling it", async () => {
    const clock = FakeWallClock.create(0);
    const finish = Promise.withResolvers<McpEndpointAgentRunResult>();
    const agents = fakeAgents({
      agents: { support: { description: null, enabled: true } },
      run: () => finish.promise,
    });
    const endpoint = await registered([{ kind: "agent", agent: "support" }]);
    const tools = await resolveMcpEndpointTools({
      endpoint,
      shared: {},
      agents,
      agentWaitMs: 1_000,
      clock,
    });
    const client = await connect({
      endpoint,
      tools,
      scope: { namespaceId: "acme", resourceId: "alice" },
    });
    const pending = client.callTool({
      name: "support",
      arguments: { message: "slow", threadId: "t-9" },
    });
    for (let i = 0; i < 1_000 && clock.pendingCount() === 0; i++) {
      await new Promise((r) => setTimeout(r, 0));
    }
    clock.advance(1_000);
    const result = await pending;
    expect(result.structuredContent).toMatchObject({ status: "running", threadId: "t-9" });
    expect(agents.calls[0]?.signal.aborted).toBe(false);
    finish.resolve({ status: "completed", threadId: "t-9", text: "done", finishReason: "stop" });
    await client.close();
  });
});

describe("serving workflow tools", () => {
  it("starts runs with a plain object input and reads them", async () => {
    const workflows = fakeWorkflows({ workflows: { refund: null } });
    const endpoint = await registered([{ kind: "workflow", workflow: "refund" }]);
    const tools = await resolveMcpEndpointTools({
      endpoint,
      shared: {},
      workflows,
      maxWorkflowWaitMs: 5_000,
    });
    const client = await connect({ endpoint, tools, scope: { namespaceId: "acme" } });
    const listed = await client.listTools();
    expect(listed.tools.find((t) => t.name === "refund")?.inputSchema).toMatchObject({
      properties: { input: { type: "object" }, waitMs: { maximum: 5_000 } },
    });

    const started = await client.callTool({
      name: "refund",
      arguments: { input: { order: 7 }, waitMs: 60_000 },
    });
    expect(started.structuredContent).toMatchObject({ runId: "run-1", ended: false });
    expect(workflows.started).toEqual([
      { workflow: "refund", input: { order: 7 }, waitMs: 5_000, ns: "acme" },
    ]);
    const bare = await client.callTool({ name: "refund", arguments: {} });
    expect(bare.isError).toBeFalsy();
    expect(workflows.started[1]?.input).toEqual({});

    workflows.runs.set("run-1", { runId: "run-1", status: "completed", ended: true, result: 42 });
    const status = await client.callTool({ name: "refund_status", arguments: { runId: "run-1" } });
    expect(status.structuredContent).toEqual({
      runId: "run-1",
      status: "completed",
      ended: true,
      result: 42,
    });
    const missing = await client.callTool({ name: "refund_status", arguments: { runId: "nope" } });
    expect(missing.isError).toBe(true);
    await client.close();
  });

  it("validates input against the workflow's schema and advertises it", async () => {
    const schema = {
      type: "object",
      properties: { order: { type: "integer" } },
      required: ["order"],
      additionalProperties: false,
    };
    const workflows = fakeWorkflows({ workflows: { refund: schema } });
    const endpoint = await registered([{ kind: "workflow", workflow: "refund" }]);
    const tools = await resolveMcpEndpointTools({ endpoint, shared: {}, workflows });
    const client = await connect({ endpoint, tools });
    const listed = await client.listTools();
    expect(listed.tools.find((t) => t.name === "refund")?.inputSchema).toMatchObject({
      properties: { input: schema },
      required: ["input"],
    });
    const bad = await client.callTool({ name: "refund", arguments: { input: { order: "x" } } });
    expect(bad.isError).toBe(true);
    expect(JSON.stringify(bad.content)).toContain("Invalid input for refund");
    const good = await client.callTool({ name: "refund", arguments: { input: { order: 3 } } });
    expect(good.isError).toBeFalsy();
    expect(workflows.started.map((s) => s.input)).toEqual([{ order: 3 }]);
    await client.close();
  });
});

describe("waitForMcpWorkflowRun", () => {
  const until = async (condition: () => boolean) => {
    for (let i = 0; i < 1_000 && !condition(); i++) await new Promise((r) => setTimeout(r, 0));
  };

  it("reads until the run ends", async () => {
    const clock = FakeWallClock.create(0);
    let reads = 0;
    const waiting = waitForMcpWorkflowRun({
      load: async () => {
        reads += 1;
        return { runId: "r", status: reads >= 3 ? "completed" : "running", ended: reads >= 3 };
      },
      waitMs: 10_000,
      intervalMs: 100,
      clock,
    });
    for (let step = 0; step < 2; step++) {
      await until(() => clock.pendingCount() > 0);
      clock.advance(100);
    }
    expect(await waiting).toEqual({ runId: "r", status: "completed", ended: true });
    expect(reads).toBe(3);
  });

  it("answers with the last read at the deadline or when aborted", async () => {
    const clock = FakeWallClock.create(0);
    const running = async (): Promise<McpEndpointWorkflowRun> => ({
      runId: "r",
      status: "running",
      ended: false,
    });
    const timedOut = waitForMcpWorkflowRun({ load: running, waitMs: 250, intervalMs: 100, clock });
    for (let step = 0; step < 3; step++) {
      await until(() => clock.pendingCount() > 0);
      clock.advance(100);
    }
    expect((await timedOut).ended).toBe(false);

    const controller = new AbortController();
    const aborted = waitForMcpWorkflowRun({
      load: running,
      waitMs: 60_000,
      clock,
      signal: controller.signal,
    });
    await until(() => clock.pendingCount() > 0);
    controller.abort();
    expect((await aborted).status).toBe("running");
    expect(clock.pendingCount()).toBe(0);
  });
});
