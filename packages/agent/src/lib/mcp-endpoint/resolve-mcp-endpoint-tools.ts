// ---------------------------------------------------------------------------
// resolveMcpEndpointTools — turn an endpoint version's bindings into the
// tools it actually exposes. A tool binding is looked up in its source (the
// shared tools, or the endpoint's own private tools); an agent or workflow
// binding is looked up through its host and becomes the tools of
// `mcp-endpoint-target-tools.ts`. A binding that can't be served safely over
// MCP is dropped, with a reason:
//
//   not_found          the source or host has no such tool, agent or workflow
//   disabled           the operator kill-switched it (`enabled: false`)
//   requires_approval  it waits for a human approval and the endpoint does
//                      not trust the client's confirmation prompt
//   delegated          a sub-agent tool — only the agent engine can run it
//   capability_missing an elevated tool whose capability the endpoint lacks
//   invalid_name       an exposed name is not a valid MCP tool name
//   name_taken         an earlier binding already exposes that name
//   unsupported        an agent or workflow binding, and the host serves none
// ---------------------------------------------------------------------------

import type { WallClock } from "@promin/workflow";
import { McpInputValidators } from "../mcp/mcp-schema-validator.ts";
import { IMPLICIT_ELEVATED_CAPABILITY, mayNeedApproval, type AgentTool } from "../tool.ts";
import { createMcpAgentTool, createMcpWorkflowTools } from "./mcp-endpoint-target-tools.ts";
import {
  MCP_ENDPOINT_TOOL_NAME,
  MCP_ENDPOINT_WORKFLOW_STATUS_SUFFIX,
  mcpEndpointBindingRef,
  type McpEndpointAgentHost,
  type McpEndpointRecipe,
  type McpEndpointResolvedTool,
  type McpEndpointSkipCode,
  type McpEndpointSkippedTool,
  type McpEndpointToolSource,
  type McpEndpointWorkflowHost,
  type ResolvedMcpEndpointTools,
} from "./types.ts";

/** Read a tool source as a record (a `ToolRegistry` is read live). */
export function readToolSource(
  source: McpEndpointToolSource | undefined,
): Readonly<Record<string, AgentTool<any, any>>> {
  if (source === undefined) return {};
  const getTools = (source as { getTools?: unknown }).getTools;
  if (typeof getTools === "function") {
    return (source as { getTools(): Readonly<Record<string, AgentTool<any, any>>> }).getTools();
  }
  return source as Readonly<Record<string, AgentTool<any, any>>>;
}

/** Merge several sources; the first to claim a name wins (in-process before file). */
export function mergeToolSources(
  sources: ReadonlyArray<McpEndpointToolSource>,
): Readonly<Record<string, AgentTool<any, any>>> {
  const out: Record<string, AgentTool<any, any>> = {};
  for (const source of sources) {
    for (const [name, tool] of Object.entries(readToolSource(source))) {
      if (!(name in out)) out[name] = tool;
    }
  }
  return out;
}

export interface ResolveMcpEndpointToolsParams {
  readonly endpoint: Pick<McpEndpointRecipe, "tools" | "capabilities" | "trustClientApproval">;
  /** Shared tools, keyed by name. */
  readonly shared: Readonly<Record<string, AgentTool<any, any>>>;
  /** The endpoint's own tools, keyed by name. */
  readonly privateTools?: Readonly<Record<string, AgentTool<any, any>>>;
  /** Runs agent bindings. Without it they are skipped as `unsupported`. */
  readonly agents?: McpEndpointAgentHost;
  /** Runs workflow bindings. Without it they are skipped as `unsupported`. */
  readonly workflows?: McpEndpointWorkflowHost;
  /** How long an agent tool waits for a reply (ms). Default 5 minutes. */
  readonly agentWaitMs?: number;
  /** Cap on a workflow tool's `waitMs`. Default 60 s. */
  readonly maxWorkflowWaitMs?: number;
  /** Compiled workflow input validators, reused across resolutions. */
  readonly validators?: McpInputValidators;
  /** Timer source for agent waits. Default: system clock. */
  readonly clock?: WallClock;
}

export async function resolveMcpEndpointTools(
  params: ResolveMcpEndpointToolsParams,
): Promise<ResolvedMcpEndpointTools> {
  const { endpoint, shared } = params;
  const privateTools = params.privateTools ?? {};
  const validators = params.validators ?? new McpInputValidators();
  const tools = new Map<string, McpEndpointResolvedTool>();
  const skipped: McpEndpointSkippedTool[] = [];

  for (const binding of endpoint.tools) {
    const isPrivate = binding.kind === "tool" && binding.private === true;
    const ref = mcpEndpointBindingRef(binding);
    const skip = (code: McpEndpointSkipCode): void => {
      skipped.push({ kind: binding.kind, ref, private: isPrivate, code });
    };
    const expose = (
      entries: ReadonlyArray<{ name: string; description: string; tool: AgentTool<any, any> }>,
    ): void => {
      if (entries.some((e) => !MCP_ENDPOINT_TOOL_NAME.test(e.name))) return skip("invalid_name");
      if (entries.some((e) => tools.has(e.name))) return skip("name_taken");
      for (const { name, description, tool } of entries) {
        tools.set(name, { name, description, tool, private: isPrivate, kind: binding.kind, ref });
      }
    };

    if (binding.kind === "tool") {
      const source = isPrivate ? privateTools : shared;
      const tool = Object.hasOwn(source, binding.tool) ? source[binding.tool] : undefined;
      if (tool === undefined) {
        skip("not_found");
        continue;
      }
      const refused = toolRefusal({ tool, endpoint });
      if (refused !== undefined) {
        skip(refused);
        continue;
      }
      expose([
        {
          name: binding.name ?? binding.tool,
          description: binding.description ?? tool.description,
          tool,
        },
      ]);
      continue;
    }

    if (binding.kind === "agent") {
      if (!params.agents) {
        skip("unsupported");
        continue;
      }
      const info = await params.agents.describe(binding);
      if (info === null) {
        skip("not_found");
        continue;
      }
      if (!info.enabled) {
        skip("disabled");
        continue;
      }
      const tool = createMcpAgentTool({
        binding,
        name: binding.name ?? binding.agent,
        info,
        host: params.agents,
        ...(params.agentWaitMs !== undefined && { waitMs: params.agentWaitMs }),
        ...(params.clock !== undefined && { clock: params.clock }),
      });
      expose([{ name: tool.name, description: tool.description, tool }]);
      continue;
    }

    if (!params.workflows) {
      skip("unsupported");
      continue;
    }
    const info = await params.workflows.describe(binding);
    if (info === null) {
      skip("not_found");
      continue;
    }
    const name = binding.name ?? binding.workflow;
    if (!MCP_ENDPOINT_TOOL_NAME.test(`${name}${MCP_ENDPOINT_WORKFLOW_STATUS_SUFFIX}`)) {
      skip("invalid_name");
      continue;
    }
    const pair = createMcpWorkflowTools({
      binding,
      name,
      info,
      host: params.workflows,
      validators,
      ...(params.maxWorkflowWaitMs !== undefined && { maxWaitMs: params.maxWorkflowWaitMs }),
    });
    expose([
      { name: pair.start.name, description: pair.start.description, tool: pair.start },
      { name: pair.status.name, description: pair.status.description, tool: pair.status },
    ]);
  }
  return { tools, skipped };
}

/** Why a bound tool can't be served, or undefined when it can. */
function toolRefusal(params: {
  readonly tool: AgentTool<any, any>;
  readonly endpoint: Pick<McpEndpointRecipe, "capabilities" | "trustClientApproval">;
}): McpEndpointSkipCode | undefined {
  const { tool, endpoint } = params;
  if (tool.enabled === false) return "disabled";
  if (mayNeedApproval(tool) && !endpoint.trustClientApproval) return "requires_approval";
  if (tool.delegation !== undefined) return "delegated";
  if (
    tool.kind === "elevated" &&
    !endpoint.capabilities.includes(tool.requires ?? IMPLICIT_ELEVATED_CAPABILITY)
  ) {
    return "capability_missing";
  }
  return undefined;
}
