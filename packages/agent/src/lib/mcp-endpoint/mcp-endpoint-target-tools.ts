// ---------------------------------------------------------------------------
// The MCP tools an agent or workflow binding becomes. Each one is a plain
// `AgentTool` that calls the host (`McpEndpointAgentHost`,
// `McpEndpointWorkflowHost`), so the request handler serves it like any
// other tool: input validated, scope and abort signal passed through.
//
//   agent      <name>         { message, threadId? } → the agent's reply on
//                             the thread, or the approvals the turn waits for.
//                             Scoped: it needs a namespace and a resource,
//                             which own the thread. Without `threadId` a new
//                             conversation starts and its id is returned.
//   workflow   <name>         { input?, waitMs? } → start a run; wait up to
//                             `waitMs` (capped) for it to end
//              <name>_status  { runId, waitMs? } → the run's status, and its
//                             result or error once it ended
//
// Waiting is bounded and never cancels anything: when the wait (or the MCP
// request) ends first, the agent turn or workflow run continues durably and
// the answer says how to pick it up later.
// ---------------------------------------------------------------------------

import { SystemWallClock, type WallClock } from "@promin/workflow";
import { z } from "zod";
import { McpInputValidators } from "../mcp/mcp-schema-validator.ts";
import type { AgentTool } from "../tool.ts";
import {
  MCP_ENDPOINT_WORKFLOW_STATUS_SUFFIX,
  type McpEndpointAgentBinding,
  type McpEndpointAgentHost,
  type McpEndpointAgentInfo,
  type McpEndpointAgentRunResult,
  type McpEndpointWorkflowBinding,
  type McpEndpointWorkflowHost,
  type McpEndpointWorkflowInfo,
  type McpEndpointWorkflowRun,
} from "./types.ts";

/** How long an agent tool waits for the turn's reply before answering `running` (ms). */
export const DEFAULT_MCP_ENDPOINT_AGENT_WAIT_MS = 300_000;

/** Cap on a workflow tool's `waitMs` (ms). */
export const DEFAULT_MCP_ENDPOINT_MAX_WAIT_MS = 60_000;

/** Interval between run reads while a workflow tool waits (ms). */
export const DEFAULT_MCP_ENDPOINT_WAIT_POLL_MS = 500;

/** Longest accepted agent message, in characters. */
export const MAX_MCP_ENDPOINT_AGENT_MESSAGE_CHARS = 100_000;

/** Headroom between a tool's own bounded wait and the handler's call timeout (ms). */
const TIMEOUT_GRACE_MS = 10_000;

const ThreadIdSchema = z
  .string()
  .regex(/^[A-Za-z0-9_.:-]{1,200}$/, "letters, digits, _ . : and -, at most 200");

/** What an agent tool answers when the turn outlives its wait. */
export interface McpEndpointAgentRunning {
  readonly status: "running";
  readonly threadId: string;
  readonly message: string;
}

export function createMcpAgentTool(params: {
  readonly binding: McpEndpointAgentBinding;
  /** Exposed name. */
  readonly name: string;
  readonly info: McpEndpointAgentInfo;
  readonly host: McpEndpointAgentHost;
  /** How long to wait for the reply. Default `DEFAULT_MCP_ENDPOINT_AGENT_WAIT_MS`. */
  readonly waitMs?: number;
  readonly clock?: WallClock;
}): AgentTool<
  { message: string; threadId?: string | undefined },
  McpEndpointAgentRunResult | McpEndpointAgentRunning
> {
  const { binding, host } = params;
  const clock = params.clock ?? SystemWallClock;
  const waitMs = params.waitMs ?? DEFAULT_MCP_ENDPOINT_AGENT_WAIT_MS;
  const own = params.info.description ? ` ${params.info.description}` : "";
  return {
    name: params.name,
    description:
      binding.description ??
      `Send a message to the "${binding.agent}" agent and get its reply.${own} ` +
        "Pass the threadId of an earlier reply to continue that conversation.",
    parameters: z.object({
      message: z
        .string()
        .min(1)
        .max(MAX_MCP_ENDPOINT_AGENT_MESSAGE_CHARS)
        .describe("Your message."),
      threadId: ThreadIdSchema.optional().describe(
        "Continue this conversation (the threadId of an earlier reply). Omit to start a new one.",
      ),
    }),
    // The turn's thread belongs to a namespace and a resource.
    kind: "scoped",
    timeoutMs: waitMs + TIMEOUT_GRACE_MS,
    execute: async (input, ctx) => {
      const threadId = input.threadId ?? `mcp-${crypto.randomUUID()}`;
      const run = host.run({
        binding,
        message: input.message,
        threadId,
        scope: ctx?.scope ?? {},
        signal: ctx?.signal ?? new AbortController().signal,
      });
      const running: McpEndpointAgentRunning = {
        status: "running",
        threadId,
        message:
          "The agent is still working on this turn and will finish it. " +
          "Send another message on this thread later to read the outcome.",
      };
      return raceWait({ work: run, waitMs, clock, onTimeout: () => running });
    },
  };
}

type WorkflowStartInput = { input?: unknown; waitMs?: number | undefined };
type WorkflowStatusInput = { runId: string; waitMs?: number | undefined };

/** The start and status tools of a workflow binding. */
export function createMcpWorkflowTools(params: {
  readonly binding: McpEndpointWorkflowBinding;
  /** Exposed name of the start tool; the status tool adds `_status`. */
  readonly name: string;
  readonly info: McpEndpointWorkflowInfo;
  readonly host: McpEndpointWorkflowHost;
  /** Cap on `waitMs`. Default `DEFAULT_MCP_ENDPOINT_MAX_WAIT_MS`. */
  readonly maxWaitMs?: number;
  /** Compiled input validators, shared across resolutions. */
  readonly validators?: McpInputValidators;
}): {
  readonly start: AgentTool<WorkflowStartInput, McpEndpointWorkflowRun>;
  readonly status: AgentTool<WorkflowStatusInput, McpEndpointWorkflowRun>;
} {
  const { binding, host, info } = params;
  const maxWaitMs = params.maxWaitMs ?? DEFAULT_MCP_ENDPOINT_MAX_WAIT_MS;
  const statusName = `${params.name}${MCP_ENDPOINT_WORKFLOW_STATUS_SUFFIX}`;
  const waitSchema = {
    type: "integer",
    minimum: 0,
    maximum: maxWaitMs,
    description: `Wait up to this many milliseconds (at most ${maxWaitMs}) for the run to end. Default 0: answer right away. The run continues either way.`,
  };
  const waitParam = z.number().int().min(0).optional();
  const capWait = (waitMs: number | undefined) => Math.min(waitMs ?? 0, maxWaitMs);

  const inputSchema = info.inputSchema;
  const validate =
    inputSchema !== null
      ? (params.validators ?? new McpInputValidators()).get(inputSchema)
      : undefined;
  const own = info.description ? ` ${info.description}` : "";

  const start: AgentTool<WorkflowStartInput, McpEndpointWorkflowRun> = {
    name: params.name,
    description:
      binding.description ??
      `Start a run of the "${binding.workflow}" workflow.${own} ` +
        `Answers with the run id; read it later with ${statusName}.`,
    parameters: z.object({
      input: inputSchema !== null ? z.unknown() : z.record(z.string(), z.unknown()).optional(),
      waitMs: waitParam,
    }),
    jsonSchema: {
      type: "object",
      properties: {
        input: inputSchema ?? {
          type: "object",
          additionalProperties: true,
          description: "The run's input.",
        },
        waitMs: waitSchema,
      },
      ...(inputSchema !== null && { required: ["input"] }),
    },
    timeoutMs: maxWaitMs + TIMEOUT_GRACE_MS,
    execute: async (args, ctx) => {
      const input = inputSchema !== null ? args.input : (args.input ?? {});
      if (validate) {
        const checked = validate(input);
        if (!checked.valid) {
          throw new Error(
            `Invalid input for ${binding.workflow}: ${checked.errorMessage ?? "does not match its schema"}`,
          );
        }
      }
      return host.start({
        binding,
        input,
        scope: ctx?.scope ?? {},
        waitMs: capWait(args.waitMs),
        signal: ctx?.signal ?? new AbortController().signal,
      });
    },
  };

  const status: AgentTool<WorkflowStatusInput, McpEndpointWorkflowRun> = {
    name: statusName,
    description:
      `Read a run of the "${binding.workflow}" workflow (started with ${params.name}): ` +
      "its status, and its result or error once it ended.",
    parameters: z.object({ runId: z.string().min(1).max(256), waitMs: waitParam }),
    jsonSchema: {
      type: "object",
      properties: {
        runId: { type: "string", description: `The runId ${params.name} answered with.` },
        waitMs: waitSchema,
      },
      required: ["runId"],
    },
    idempotent: true,
    timeoutMs: maxWaitMs + TIMEOUT_GRACE_MS,
    execute: async (args, ctx) =>
      host.status({
        binding,
        runId: args.runId,
        scope: ctx?.scope ?? {},
        waitMs: capWait(args.waitMs),
        signal: ctx?.signal ?? new AbortController().signal,
      }),
  };
  return { start, status };
}

/**
 * Read a run until it ends, `waitMs` passes or `signal` aborts, whichever
 * comes first, and answer with the last read. For hosts implementing
 * `McpEndpointWorkflowHost`. Stops waiting only: the run is never touched.
 */
export async function waitForMcpWorkflowRun(params: {
  /** Read the run's current state. */
  readonly load: () => Promise<McpEndpointWorkflowRun>;
  readonly waitMs: number;
  readonly signal?: AbortSignal;
  readonly clock?: WallClock;
  /** Between reads. Default `DEFAULT_MCP_ENDPOINT_WAIT_POLL_MS`. */
  readonly intervalMs?: number;
}): Promise<McpEndpointWorkflowRun> {
  const clock = params.clock ?? SystemWallClock;
  const intervalMs = params.intervalMs ?? DEFAULT_MCP_ENDPOINT_WAIT_POLL_MS;
  const deadline = clock.currentTimeMs() + params.waitMs;
  let run = await params.load();
  while (!run.ended && !params.signal?.aborted) {
    const left = deadline - clock.currentTimeMs();
    if (left <= 0) break;
    await sleep({ ms: Math.min(intervalMs, left), clock, signal: params.signal });
    if (params.signal?.aborted) break;
    run = await params.load();
  }
  return run;
}

/** `work`'s outcome, or `onTimeout()` when it takes longer than `waitMs`. */
async function raceWait<T, U>(params: {
  readonly work: Promise<T>;
  readonly waitMs: number;
  readonly clock: WallClock;
  readonly onTimeout: () => U;
}): Promise<T | U> {
  let timer: { clear(): void } | undefined;
  const timeout = new Promise<U>((resolve) => {
    timer = params.clock.setTimeout(() => resolve(params.onTimeout()), params.waitMs);
  });
  try {
    return await Promise.race([params.work, timeout]);
  } finally {
    timer?.clear();
    // The work outlives the wait; its late failure must not go unhandled.
    params.work.catch(() => {});
  }
}

function sleep(params: {
  readonly ms: number;
  readonly clock: WallClock;
  readonly signal: AbortSignal | undefined;
}): Promise<void> {
  return new Promise<void>((resolve) => {
    const onAbort = () => {
      handle.clear();
      resolve();
    };
    const handle = params.clock.setTimeout(() => {
      params.signal?.removeEventListener("abort", onAbort);
      resolve();
    }, params.ms);
    params.signal?.addEventListener("abort", onAbort, { once: true });
  });
}
