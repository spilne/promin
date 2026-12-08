// ---------------------------------------------------------------------------
// mcpEndpointTarget — benchmark how well a model uses one MCP server.
//
// The subject is "model × MCP server": per case it connects to the server
// (a fresh connection), lists its tools and runs a minimal agent whose only
// tools are the server's — under their own names, with the server's own
// descriptions and schemas — and whose system prompt is the server's
// instructions. The model therefore sees exactly what an outside MCP client
// would, and nothing of any host agent's role. The agent is the real promin
// loop (on an in-memory runner and memory store), so results carry over to
// how promin agents use MCP. The run maps through `toEvalOutput`, so the
// trace (tool calls with their arguments), tokens and cost ride along.
//
// Tools really run: a server tool with side effects acts. Tool names a
// provider would reject (`.` in them, over 64 characters) are sanitized;
// expectations should then use the sanitized name.
// ---------------------------------------------------------------------------

import {
  InMemoryMemoryStore,
  normalizeToolJsonSchema,
  PROVIDER_TOOL_NAME,
  resolveLocalAgent,
  type AgentInput,
  type AgentTool,
  type LLMProvider,
  type McpClient,
  type McpContentBlock,
  type ModelCostRates,
  type RegisteredAgent,
} from "@promin/agent";
import {
  createWorkflowRunner,
  InMemoryWorkflowStorage,
  SystemWallClock,
  type WallClock,
} from "@promin/workflow";
import { z } from "zod";
import type { EvalCase, EvalTarget } from "../types.ts";
import { defaultAgentInput } from "./agent-target.ts";
import { toEvalOutput } from "./to-eval-output.ts";

/** Default most model steps (think + tool calls) per case. */
export const DEFAULT_MCP_BENCHMARK_MAX_STEPS = 8;

export interface McpEndpointTargetModel {
  readonly provider: string;
  readonly id: string;
  readonly llm: LLMProvider;
}

export interface McpEndpointTargetConfig {
  readonly id: string;
  /** Version of the server under test (an endpoint version), for run identity. */
  readonly version?: string;
  /** Open a connection to the server. Called once per case; closed after it. */
  readonly connect: () => Promise<McpClient>;
  readonly model: McpEndpointTargetModel;
  /**
   * System prompt. Default: the server's `initialize` instructions. `null`
   * runs with none.
   */
  readonly instructions?: string | null;
  /** Most model steps per case. Default `DEFAULT_MCP_BENCHMARK_MAX_STEPS`. */
  readonly maxStepsPerTurn?: number;
  /** Per-call limit for the server's tools (ms). Default 60 000. */
  readonly toolTimeoutMs?: number;
  /** Map a case into the agent's input. Default: the input as the task text. */
  readonly toInput?: (evalCase: EvalCase) => AgentInput;
  /** Per-model cost rates — when supplied, runs report `metrics.costUsd`. */
  readonly rates?: ModelCostRates;
  /** Time source for `latencyMs`. Default `SystemWallClock`. */
  readonly clock?: WallClock;
}

const MAX_NAME_LENGTH = 64;
const DEFAULT_TOOL_TIMEOUT_MS = 60_000;

/** Build an `EvalTarget` that runs a model against one MCP server per case. */
export function mcpEndpointTarget(config: McpEndpointTargetConfig): EvalTarget {
  const clock = config.clock ?? SystemWallClock;
  const toInput = config.toInput ?? defaultAgentInput;
  return {
    id: config.id,
    ...(config.version !== undefined && { version: config.version }),
    async run(evalCase, opts) {
      const startedAt = clock.currentTimeMs();
      let client: McpClient | undefined;
      try {
        client = await config.connect();
        const tools = await clientTools({
          client,
          timeoutMs: config.toolTimeoutMs ?? DEFAULT_TOOL_TIMEOUT_MS,
          ...(opts?.signal !== undefined && { signal: opts.signal }),
        });
        const instructions =
          config.instructions !== undefined ? config.instructions : (client.instructions ?? null);
        const agent = await resolveLocalAgent(
          benchmarkRecipe({ config, instructions, toolNames: Object.keys(tools) }),
          {
            runner: createWorkflowRunner({ storage: new InMemoryWorkflowStorage() }),
            memory: new InMemoryMemoryStore(),
            llm: () => config.model.llm,
            tools,
          },
        );
        const run = await agent.invoke(toInput(evalCase), {
          ...(opts?.signal !== undefined && { signal: opts.signal }),
        });
        return await toEvalOutput({
          run,
          latencyMs: clock.currentTimeMs() - startedAt,
          ...(config.rates !== undefined && { rates: config.rates }),
        });
      } catch (err) {
        return {
          output: undefined,
          metrics: { latencyMs: clock.currentTimeMs() - startedAt },
          error: err instanceof Error ? err.message : String(err),
        };
      } finally {
        await client?.close().catch(() => {});
      }
    },
  };
}

function benchmarkRecipe(params: {
  config: McpEndpointTargetConfig;
  instructions: string | null;
  toolNames: ReadonlyArray<string>;
}): RegisteredAgent {
  const { config } = params;
  return {
    id: config.id,
    version: config.version ?? "v1",
    backend: {
      type: "local",
      model: { provider: config.model.provider, id: config.model.id },
      role: { inline: { systemPrompt: params.instructions, tools: [...params.toolNames] } },
      maxStepsPerTurn: config.maxStepsPerTurn ?? DEFAULT_MCP_BENCHMARK_MAX_STEPS,
    },
    metadata: { description: null, capabilities: [], tags: [] },
    createdAt: 0,
    active: true,
    enabled: true,
    trust: "trusted",
  };
}

/**
 * The server's tools as agent tools, under their own names (sanitized when
 * a provider would reject them) with the server's descriptions and schemas
 * verbatim. A tool whose schema can't be used, or whose name collides after
 * sanitizing, is left out.
 */
export async function clientTools(params: {
  readonly client: McpClient;
  readonly timeoutMs: number;
  readonly signal?: AbortSignal;
}): Promise<Record<string, AgentTool<Record<string, unknown>, string>>> {
  const { client, timeoutMs } = params;
  const definitions = await client.listTools({
    timeoutMs,
    ...(params.signal !== undefined && { signal: params.signal }),
  });
  const tools: Record<string, AgentTool<Record<string, unknown>, string>> = {};
  for (const def of definitions) {
    const name = providerSafeName(def.name);
    if (tools[name] !== undefined) continue;
    let jsonSchema: Record<string, unknown>;
    try {
      jsonSchema = normalizeToolJsonSchema(def.inputSchema);
    } catch {
      continue;
    }
    tools[name] = {
      name,
      description: def.description ?? "",
      // The server validates; the schema the model sees is `jsonSchema`.
      parameters: z.record(z.string(), z.unknown()),
      jsonSchema,
      timeoutMs,
      execute: async (input, ctx) => {
        const result = await client.callTool({
          name: def.name,
          arguments: input,
          options: {
            ...(ctx?.signal !== undefined && { signal: ctx.signal }),
            timeoutMs: ctx?.timeoutMs ?? timeoutMs,
          },
        });
        const text = contentText(result.content);
        if (result.isError === true) throw new Error(text || `${def.name} failed`);
        return text;
      },
    };
  }
  return tools;
}

function providerSafeName(name: string): string {
  if (PROVIDER_TOOL_NAME.test(name)) return name;
  return name.replace(/[^a-zA-Z0-9_-]/g, "_").slice(0, MAX_NAME_LENGTH) || "tool";
}

function contentText(content: ReadonlyArray<McpContentBlock>): string {
  return content
    .map((block) => {
      if (block.type === "text") return block.text;
      if (block.type === "resource") return block.resource.text ?? block.resource.uri;
      return `[${block.mimeType} image]`;
    })
    .join("\n");
}
