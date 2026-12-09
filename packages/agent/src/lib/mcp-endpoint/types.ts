// ---------------------------------------------------------------------------
// MCP endpoints — promin tools, agents and workflows served over the Model
// Context Protocol.
//
// The other direction from `../mcp/`: there agents are MCP *clients* of
// operator-allowlisted servers; here a host publishes named, versioned
// bundles of what it runs and serves each one as an MCP server
// (`handleMcpEndpointRequest`).
//
// An endpoint version is pure data — it lives in a shared `VersionedRegistry`
// like agents and roles — so it never holds code. Its bindings name what it
// exposes:
//
//   - shared tools, by their name in the host's tool sources (the in-process
//     record, a `createFileToolRegistry`): `{ kind: "tool", tool: "calculate" }`;
//   - the endpoint's own tools, defined inline in its file or in its
//     folder's `tools/`: `{ kind: "tool", tool: "lookupInvoice", private: true }`.
//     The scanner keeps those in a process-local `McpEndpointPrivateTools`,
//     keyed by endpoint id; every replica scans the same folder, as with `tools/`;
//   - registered agents: `{ kind: "agent", agent: "support" }`, one MCP tool
//     that sends a message on a thread and answers with the agent's reply;
//   - registered workflows: `{ kind: "workflow", workflow: "refund" }`, two
//     MCP tools: start a run (optionally waiting a bounded time for it to
//     end) and read a run's status and result.
//
// Agents and workflows run through the host (`McpEndpointAgentHost`,
// `McpEndpointWorkflowHost`), which applies the same scope and permission
// checks as its own APIs; without a host such bindings are left out
// (`unsupported`).
// ---------------------------------------------------------------------------

import type { AgentTool, ToolScope } from "../tool.ts";
import type {
  RegisterVersionInput,
  Versioned,
  VersionedRegistry,
} from "../versioned-registry/types.ts";

/** Endpoint ids: URL-safe, no leading `_` (reserved for literal route segments). */
export const MCP_ENDPOINT_ID_PATTERN = /^[A-Za-z0-9][A-Za-z0-9_-]{0,63}$/;

/** Names a tool may be exposed under (the MCP spec's recommended tool-name charset). */
export const MCP_ENDPOINT_TOOL_NAME = /^[A-Za-z0-9_.-]{1,128}$/;

/** Suffix of the run-status tool a workflow binding exposes next to its start tool. */
export const MCP_ENDPOINT_WORKFLOW_STATUS_SUFFIX = "_status";

/** A promin tool, exposed as one MCP tool. */
export interface McpEndpointToolBinding {
  readonly kind: "tool";
  /** The tool's name in its source (the shared tools, or the endpoint's own). */
  readonly tool: string;
  /** The endpoint's own tool (file-defined), not a shared one. Default `false`. */
  readonly private?: boolean;
  /** Name the MCP client sees. Default: `tool`. */
  readonly name?: string;
  /** Description the MCP client sees. Default: the tool's own. */
  readonly description?: string;
}

/**
 * A registered agent, exposed as one MCP tool: it takes a message (and a
 * thread id to continue a conversation) and answers with the agent's reply,
 * or with the approvals the turn waits for.
 */
export interface McpEndpointAgentBinding {
  readonly kind: "agent";
  /** Registered agent id. */
  readonly agent: string;
  /** Pin an agent version. Default: the version active at call time. */
  readonly version?: string;
  /** Name the MCP client sees. Default: the agent id. */
  readonly name?: string;
  /** Description the MCP client sees. Default: one built from the agent's own. */
  readonly description?: string;
}

/**
 * A registered workflow, exposed as two MCP tools: `<name>` starts a run
 * (and may wait a bounded time for it to end), `<name>_status` reads a run
 * of it.
 */
export interface McpEndpointWorkflowBinding {
  readonly kind: "workflow";
  /** Registered workflow name. */
  readonly workflow: string;
  /** Run this workflow version. Default: the one the host routes new runs to. */
  readonly version?: string;
  /** Name of the start tool; the status tool is `<name>_status`. Default: the workflow name. */
  readonly name?: string;
  /** Description of the start tool. Default: one built from the workflow's. */
  readonly description?: string;
}

/** One thing an endpoint exposes. */
export type McpEndpointBinding =
  | McpEndpointToolBinding
  | McpEndpointAgentBinding
  | McpEndpointWorkflowBinding;

export type McpEndpointBindingKind = McpEndpointBinding["kind"];

/** What a binding refers to: the tool name, agent id or workflow name. */
export function mcpEndpointBindingRef(binding: McpEndpointBinding): string {
  switch (binding.kind) {
    case "tool":
      return binding.tool;
    case "agent":
      return binding.agent;
    case "workflow":
      return binding.workflow;
  }
}

/** What an endpoint version stores. */
export interface McpEndpointRecipe {
  /** Human-readable name, sent as the server's `title`. */
  readonly title: string | null;
  /** Sent to the client in `initialize` as the server's `instructions`. */
  readonly instructions: string | null;
  /** What the endpoint exposes, in order; each binding becomes one or more MCP tools. */
  readonly tools: ReadonlyArray<McpEndpointBinding>;
  /**
   * Capabilities that unlock elevated tools, as on a role: an elevated tool
   * is exposed only when its `requires` (default `"elevated"`) is listed.
   */
  readonly capabilities: ReadonlyArray<string>;
  /** Namespaces (tenants) that may use the endpoint. `null`: every namespace. */
  readonly namespaces: ReadonlyArray<string> | null;
  /**
   * Expose tools that require approval, trusting the MCP client's own
   * confirmation prompt instead of a zorya approval. Default `false`: such
   * tools are left out. It does not reach the tools an exposed agent calls:
   * a turn that waits for an approval answers with it, and the approval is
   * decided in the host.
   */
  readonly trustClientApproval: boolean;
  readonly metadata: McpEndpointMetadata;
}

export interface McpEndpointMetadata {
  readonly description: string | null;
  readonly tags: ReadonlyArray<string>;
}

/** `register` input body: everything but `tools` defaults when omitted. */
export interface McpEndpointRecipeInput {
  readonly title?: string | null;
  readonly instructions?: string | null;
  readonly tools: ReadonlyArray<McpEndpointBinding>;
  readonly capabilities?: ReadonlyArray<string>;
  readonly namespaces?: ReadonlyArray<string> | null;
  readonly trustClientApproval?: boolean;
  readonly metadata?: Partial<McpEndpointMetadata>;
}

/** A stored endpoint version. `enabled` is the kill switch (disabled: 410). */
export type RegisteredMcpEndpoint = Versioned<McpEndpointRecipe>;

export type RegisterMcpEndpointInput = RegisterVersionInput<McpEndpointRecipeInput>;

export interface McpEndpointFilter {
  readonly tag?: string;
}

export type McpEndpointRegistry = VersionedRegistry<
  McpEndpointRecipe,
  McpEndpointFilter,
  McpEndpointRecipeInput
>;

/**
 * Where shared tools come from: a tool record, or anything with
 * `getTools()` (a `ToolRegistry`). Read on every resolution, so a
 * hot-reloading registry is seen live.
 */
export type McpEndpointToolSource =
  | Readonly<Record<string, AgentTool<any, any>>>
  | { getTools(): Readonly<Record<string, AgentTool<any, any>>> };

/** Why a binding was left out of an endpoint's tool list. */
export type McpEndpointSkipCode =
  | "not_found"
  | "disabled"
  | "requires_approval"
  | "delegated"
  | "capability_missing"
  | "invalid_name"
  | "name_taken"
  | "unsupported";

export interface McpEndpointSkippedTool {
  readonly kind: McpEndpointBindingKind;
  /** The tool name, agent id or workflow name the binding names. */
  readonly ref: string;
  readonly private: boolean;
  readonly code: McpEndpointSkipCode;
}

/** One tool as an endpoint exposes it. */
export interface McpEndpointResolvedTool {
  /** Name the client sees. */
  readonly name: string;
  readonly description: string;
  /** The tool that runs: the bound tool, or one built for an agent or workflow. */
  readonly tool: AgentTool<any, any>;
  readonly private: boolean;
  /** Kind of the binding this tool comes from. */
  readonly kind: McpEndpointBindingKind;
  /** The tool name, agent id or workflow name the binding names. */
  readonly ref: string;
}

export interface ResolvedMcpEndpointTools {
  /** Keyed by exposed name. */
  readonly tools: ReadonlyMap<string, McpEndpointResolvedTool>;
  readonly skipped: ReadonlyArray<McpEndpointSkippedTool>;
}

// ---------------------------------------------------------------------------
// Hosts — how agent and workflow bindings run. The host owns lookup,
// authorization (the scope and permission checks its own APIs apply) and
// execution; the endpoint only turns MCP calls into these calls.
// ---------------------------------------------------------------------------

/** What a host knows about an agent a binding names. */
export interface McpEndpointAgentInfo {
  readonly description: string | null;
  /** False when the agent is kill-switched: the binding is left out. */
  readonly enabled: boolean;
}

export interface McpEndpointAgentRunParams {
  readonly binding: McpEndpointAgentBinding;
  readonly message: string;
  /** Always set: the client's, or a fresh one for a new conversation. */
  readonly threadId: string;
  /** The MCP call's scope (namespace and resource). */
  readonly scope: ToolScope;
  /** Aborted when the MCP call ends early; the turn itself continues. */
  readonly signal: AbortSignal;
}

/** An approval a suspended agent turn waits for. */
export interface McpEndpointPendingApproval {
  readonly toolCallId: string;
  readonly toolName: string;
  readonly input: unknown;
  /** Unix ms; null when it never expires. */
  readonly expiresAt: number | null;
}

export type McpEndpointAgentRunResult =
  | {
      readonly status: "completed";
      readonly threadId: string;
      readonly text: string;
      readonly finishReason: string;
    }
  | {
      readonly status: "awaiting_approval";
      readonly threadId: string;
      readonly approvals: ReadonlyArray<McpEndpointPendingApproval>;
    };

/** Runs the agents endpoints expose. Throw to answer the call with a tool error. */
export interface McpEndpointAgentHost {
  /** The agent, or null when it (or the pinned version) is not registered. */
  describe(binding: McpEndpointAgentBinding): Promise<McpEndpointAgentInfo | null>;
  /**
   * Run one thread turn and answer with its reply, or with the approvals it
   * waits for. Must not block on an approval.
   */
  run(params: McpEndpointAgentRunParams): Promise<McpEndpointAgentRunResult>;
}

/** What a host knows about a workflow a binding names. */
export interface McpEndpointWorkflowInfo {
  readonly description: string | null;
  /** JSON Schema of the run input, when the workflow registers one. */
  readonly inputSchema: Readonly<Record<string, unknown>> | null;
}

/** A run as the workflow tools report it. */
export interface McpEndpointWorkflowRun {
  readonly runId: string;
  readonly status: string;
  /** Whether the run has ended (completed, failed, cancelled, ...). */
  readonly ended: boolean;
  /** The run's result, once it completed. */
  readonly result?: unknown;
  /** Why it failed, once it failed. */
  readonly error?: string;
}

export interface McpEndpointWorkflowCallParams {
  readonly binding: McpEndpointWorkflowBinding;
  readonly scope: ToolScope;
  /**
   * Wait up to this long (ms, already capped) for the run to end before
   * answering; 0 answers right away. The run continues either way.
   */
  readonly waitMs: number;
  /** Aborted when the MCP call ends early: stop waiting, never the run. */
  readonly signal: AbortSignal;
}

/** Starts and reads the workflow runs endpoints expose. Throw to answer with a tool error. */
export interface McpEndpointWorkflowHost {
  /** The workflow, or null when it is not registered. */
  describe(binding: McpEndpointWorkflowBinding): Promise<McpEndpointWorkflowInfo | null>;
  /** Start a run with `input` (already checked against `inputSchema`). */
  start(
    params: McpEndpointWorkflowCallParams & { readonly input: unknown },
  ): Promise<McpEndpointWorkflowRun>;
  /** A run of this workflow visible in `scope`; throw when there is none. */
  status(
    params: McpEndpointWorkflowCallParams & { readonly runId: string },
  ): Promise<McpEndpointWorkflowRun>;
}
