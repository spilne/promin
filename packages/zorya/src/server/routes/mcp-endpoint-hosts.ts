// ---------------------------------------------------------------------------
// How an MCP endpoint runs the agents and workflows it exposes: one
// `McpEndpointAgentHost` and one `McpEndpointWorkflowHost` per MCP request,
// bound to that request so every call goes through the checks the REST API
// applies to the same caller.
//
// Agents   a tool call is one thread turn, run by `runThreadTurn` exactly as
//          `POST /api/agents/:id/threads/:threadId` runs it: the security
//          policy's `thread:send` on the thread, the scope authorizer with
//          the agent id (so a tenant reaches only agents its namespace may
//          use), the kill switch, the active namespace, thread ownership by
//          resource (`X-Zorya-Resource`), budgets and the turn lease. A turn
//          that suspends on an approval answers with the approvals; nothing
//          here decides them.
// Workflows  starting a run checks `run:trigger` in the endpoint's namespace
//          (the run lands there; none on the global path) and records the
//          caller as the run's starter, like `POST /api/workflows/:name/runs`.
//          Reading a run checks `run:read` and answers only for a run of the
//          bound workflow in the caller's namespace — others read as missing.
//
// Waiting (an agent's reply, a run's end) is bounded and stops when the MCP
// request aborts; the turn or run itself continues durably.
// ---------------------------------------------------------------------------

import {
  waitForMcpWorkflowRun,
  type McpEndpointAgentHost,
  type McpEndpointWorkflowHost,
  type McpEndpointWorkflowRun,
} from "@promin/agent";
import {
  isTerminalWorkflowStatus,
  type WallClock,
  type WorkflowState,
  type WorkflowStorage,
} from "@promin/workflow";
import type { Logger } from "../server-config.ts";
import {
  ORG_WIDE_NAMESPACE,
  requestPrincipal,
  requestRunSecurityContext,
  requestSecurityContext,
  snapshotAuthorizationDecision,
  snapshotSecurityContext,
  snapshotSecurityPermission,
  snapshotSecurityResource,
  type AuthorizationRequest,
  type SecurityAuditEvent,
  type SecurityPermission,
  type SecurityResourceRef,
  type ZoryaSecurity,
} from "../security/index.ts";
import { UnknownWorkflowError, WorkflowIdConflictError } from "../services/workflows/errors.ts";
import type { ZoryaWorkflows } from "../services/workflows/zorya-workflows.ts";
import { deriveScope } from "./agents/agent-scope.ts";
import { runThreadTurn } from "./agents/agent-turns.ts";
import type { AgentGatewayDeps } from "./agents/agent-gateway-deps.ts";

/** What the hosts run on: the server's agent gateway deps and workflows chain. */
export interface McpEndpointHostDeps {
  /** The agent gateway's deps (`mountAgents`); absent without agents. */
  readonly agents?: AgentGatewayDeps;
  readonly workflows: ZoryaWorkflows;
  readonly storage: WorkflowStorage;
  readonly security: ZoryaSecurity;
  readonly clock: WallClock;
  readonly logger: Pick<Logger, "error">;
  /** JSON Schema of a workflow's input, when one is registered. */
  readonly workflowInputSchema?: (params: {
    readonly workflow: string;
    readonly version?: string;
  }) => Promise<Readonly<Record<string, unknown>> | null>;
}

/** Hosts bound to one MCP request to endpoint `endpointId`. */
export function createMcpEndpointHosts(params: {
  readonly deps: McpEndpointHostDeps;
  readonly req: Request;
  readonly endpointId: string;
  /**
   * The tenant the request acts for (`/ns/:namespace/mcp/:id`): agents the
   * scope authorizer refuses there are not listed. Unset on the global path
   * and in previews.
   */
  readonly tenant?: { readonly namespaceId: string; readonly resourceId?: string };
}): { readonly agents?: McpEndpointAgentHost; readonly workflows: McpEndpointWorkflowHost } {
  const agents = params.deps.agents;
  return {
    ...(agents !== undefined && { agents: agentHost({ ...params, agents }) }),
    workflows: workflowHost(params),
  };
}

function agentHost(params: {
  readonly deps: McpEndpointHostDeps;
  readonly agents: AgentGatewayDeps;
  readonly req: Request;
  readonly tenant?: { readonly namespaceId: string; readonly resourceId?: string };
}): McpEndpointAgentHost {
  const { deps, agents, req, tenant } = params;
  return {
    describe: async (binding) => {
      const recipe = await agents.registry.get({
        id: binding.agent,
        ...(binding.version !== undefined && { version: binding.version }),
      });
      if (!recipe) return null;
      // A tenant does not see agents its namespace may not use; the run
      // would be refused by the same check anyway.
      if (
        tenant !== undefined &&
        agents.authorizeScope !== undefined &&
        !(await agents.authorizeScope({
          req,
          scope: { kind: "tenant", ...tenant, agentId: binding.agent },
        }))
      ) {
        return null;
      }
      return { description: recipe.metadata.description, enabled: recipe.enabled };
    },
    run: async ({ binding, message, threadId, scope }) => {
      // Same scope derivation as the REST body: an end-user principal acts
      // only as itself; a principal that may act for others names the
      // resource (here, `X-Zorya-Resource`).
      const derived = deriveScope({
        principal: requestPrincipal(req),
        requested: { namespaceId: scope.namespaceId, resourceId: scope.resourceId },
      });
      if ("error" in derived) throw new Error(refusalText(derived.error, derived.message));
      await authorize({
        deps,
        req,
        permission: { resource: "thread", action: "send" },
        resource: { kind: "thread", namespaceId: derived.namespaceId, id: threadId },
      });
      const outcome = await runThreadTurn({
        deps: agents,
        req,
        agentId: binding.agent,
        ...(binding.version !== undefined && { version: binding.version }),
        threadId,
        scope: derived,
        task: message,
      });
      if (outcome.kind === "refused") throw await responseError(outcome.response);
      if (outcome.kind === "suspended") {
        return {
          status: "awaiting_approval",
          threadId: outcome.body.threadId,
          approvals: outcome.body.approvals.map((a) => ({
            toolCallId: a.toolCallId,
            toolName: a.toolName,
            input: a.input,
            expiresAt: a.expiresAt,
          })),
        };
      }
      return {
        status: "completed",
        threadId: outcome.body.threadId,
        text: outcome.body.text,
        finishReason: outcome.body.finishReason,
      };
    },
  };
}

function workflowHost(params: {
  readonly deps: McpEndpointHostDeps;
  readonly req: Request;
  readonly endpointId: string;
}): McpEndpointWorkflowHost {
  const { deps, req } = params;
  const load = async (runId: string): Promise<McpEndpointWorkflowRun> => {
    const state = await deps.storage.loadWorkflow(runId);
    if (!state) throw new Error(`Run "${runId}" was removed.`);
    return runView(state);
  };
  return {
    describe: async (binding) => {
      if (!(await isKnownWorkflow({ workflows: deps.workflows, name: binding.workflow }))) {
        return null;
      }
      const inputSchema =
        (await deps.workflowInputSchema?.({
          workflow: binding.workflow,
          ...(binding.version !== undefined && { version: binding.version }),
        })) ?? null;
      return { description: null, inputSchema };
    },
    start: async ({ binding, input, scope, waitMs, signal }) => {
      const namespace = scope.namespaceId;
      await authorize({
        deps,
        req,
        permission: { resource: "run", action: "trigger" },
        resource: {
          kind: "run",
          namespaceId: namespace ?? ORG_WIDE_NAMESPACE,
          id: binding.workflow,
        },
      });
      const securityContext = requestRunSecurityContext(req);
      let workflowId: string;
      try {
        ({ workflowId } = await deps.workflows.trigger(binding.workflow, input, {
          ...(namespace !== undefined && { namespace }),
          ...(binding.version !== undefined && { version: binding.version }),
          runSource: "api",
          runSourceId: `mcp:${params.endpointId}`,
          ...(securityContext !== undefined && { securityContext }),
        }));
      } catch (err) {
        if (err instanceof UnknownWorkflowError) {
          throw new Error(`Workflow "${binding.workflow}" is not registered.`, { cause: err });
        }
        if (err instanceof WorkflowIdConflictError) throw new Error(err.message, { cause: err });
        throw err;
      }
      return waitForMcpWorkflowRun({
        load: () => load(workflowId),
        waitMs,
        signal,
        clock: deps.clock,
      });
    },
    status: async ({ binding, runId, scope, waitMs, signal }) => {
      const state = await deps.storage.loadWorkflow(runId);
      // A run of another workflow, or (on a tenant path) another namespace,
      // answers like a missing one so run ids can't be probed.
      if (
        !state ||
        state.workflowName !== binding.workflow ||
        (scope.namespaceId !== undefined && state.namespace !== scope.namespaceId)
      ) {
        throw new Error(`No run "${runId}" of workflow "${binding.workflow}".`);
      }
      await authorize({
        deps,
        req,
        permission: { resource: "run", action: "read" },
        resource: { kind: "run", namespaceId: state.namespace ?? ORG_WIDE_NAMESPACE, id: runId },
      });
      return waitForMcpWorkflowRun({ load: () => load(runId), waitMs, signal, clock: deps.clock });
    },
  };
}

/** Whether some layer of the chain runs `name` (and it is not internal). */
export async function isKnownWorkflow(params: {
  readonly workflows: ZoryaWorkflows;
  readonly name: string;
}): Promise<boolean> {
  const names = await knownWorkflowNames(params.workflows);
  return names.includes(params.name);
}

/** Names of the workflows the chain runs: definitions and live advertisements, internal ones left out. */
export async function knownWorkflowNames(workflows: ZoryaWorkflows): Promise<string[]> {
  const names = new Set<string>();
  for (const layer of workflows.layers()) {
    for (const name of Object.keys(layer.definitions ?? {})) names.add(name);
    if (layer.advertisements) {
      for (const adv of await layer.advertisements.distinct()) names.add(adv.name);
    }
  }
  return [...names].filter((name) => !workflows.isInternal(name)).sort();
}

function runView(state: WorkflowState): McpEndpointWorkflowRun {
  return {
    runId: state.workflowId,
    status: state.status,
    ended: isTerminalWorkflowStatus(state.status),
    ...(state.status === "completed" && { result: state.result }),
    ...(typeof state.error === "string" && state.error.length > 0 && { error: state.error }),
  };
}

/**
 * Check the security policy for a permission the REST route would declare,
 * and audit the decision like the route guard. Throws (a tool error) when
 * denied.
 */
async function authorize(params: {
  readonly deps: McpEndpointHostDeps;
  readonly req: Request;
  readonly permission: SecurityPermission;
  readonly resource: SecurityResourceRef;
}): Promise<void> {
  const { deps, req } = params;
  const requestContext = requestSecurityContext(req);
  if (!requestContext) throw new Error("Permission denied.");
  const context = snapshotSecurityContext(requestContext);
  const permission = snapshotSecurityPermission(params.permission);
  const resource = snapshotSecurityResource(params.resource);
  const decision = snapshotAuthorizationDecision(
    await deps.security.authorize({ context, permission, resource } as AuthorizationRequest),
  );
  const event: SecurityAuditEvent = Object.freeze({
    event: "authorization",
    occurredAt: deps.clock.now().toISOString(),
    context,
    namespaceId: resource.namespaceId,
    resource,
    permission,
    decision,
    metadata: Object.freeze({
      method: req.method,
      path: new URL(req.url).pathname,
      mcp: true,
    }),
  });
  try {
    await deps.security.recordAudit(event);
  } catch (error) {
    try {
      deps.logger.error("[zorya] MCP endpoint authorization audit failed", error);
    } catch {}
    // An allowed call that can't be audited does not run.
    if (decision.allowed) throw new Error("Security audit is unavailable; try again later.");
  }
  if (!decision.allowed) {
    throw new Error(`Permission denied: ${permission.resource}:${permission.action}.`);
  }
}

/** A refused REST answer (`{ error, message? }`) as a tool error. */
async function responseError(response: Response): Promise<Error> {
  let body: { error?: unknown; message?: unknown } = {};
  try {
    body = (await response.json()) as typeof body;
  } catch {
    // Not JSON: fall back to the status.
  }
  const code = typeof body.error === "string" ? body.error : `http_${response.status}`;
  return new Error(refusalText(code, typeof body.message === "string" ? body.message : undefined));
}

function refusalText(code: string, message: string | undefined): string {
  return message !== undefined && message.length > 0 ? `${code}: ${message}` : code;
}
