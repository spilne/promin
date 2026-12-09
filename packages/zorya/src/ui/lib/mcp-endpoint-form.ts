import type { McpEndpointBinding } from "../../server/routes/mcp-endpoints.ts";

/** Suffix of the run-status tool a workflow binding exposes (mirrors the server's). */
const WORKFLOW_STATUS_SUFFIX = "_status";

export function formatNamespaces(namespaces: readonly string[] | null): string {
  return namespaces === null ? "*" : namespaces.join(", ");
}

export function parseNamespaces(raw: string): string[] | null {
  return raw.trim() === "*" ? null : parseList(raw);
}

export function parseList(raw: string): string[] {
  return raw
    .split(",")
    .map((s) => s.trim())
    .filter((s) => s.length > 0);
}

/** The tool name, agent id or workflow name a binding names. */
export function bindingRef(binding: McpEndpointBinding): string {
  switch (binding.kind) {
    case "tool":
      return binding.tool;
    case "agent":
      return binding.agent;
    case "workflow":
      return binding.workflow;
  }
}

/** Identity of a binding in the editor: at most one binding per key. */
export function bindingKey(binding: McpEndpointBinding): string {
  const scope = binding.kind === "tool" && binding.private === true ? ":own" : "";
  return `${binding.kind}${scope}:${bindingRef(binding)}`;
}

/** The MCP tool names a binding exposes (a workflow adds its status tool). */
export function exposedNames(binding: McpEndpointBinding): string[] {
  const name = binding.name ?? bindingRef(binding);
  return binding.kind === "workflow" ? [name, `${name}${WORKFLOW_STATUS_SUFFIX}`] : [name];
}

/** Editor input for a binding's overrides; an empty string clears the field. */
export interface BindingPatch {
  readonly name?: string;
  readonly description?: string;
  /** Agents and workflows only. */
  readonly version?: string;
}

/** `binding` with `patch` applied: blank overrides are dropped. */
export function patchBinding(params: {
  readonly binding: McpEndpointBinding;
  readonly patch: BindingPatch;
}): McpEndpointBinding {
  const { binding, patch } = params;
  const pick = (next: string | undefined, current: string | undefined) => {
    const value = next !== undefined ? next : current;
    return value !== undefined && value.length > 0 ? value : undefined;
  };
  const name = pick(patch.name, binding.name);
  const description = pick(patch.description, binding.description);
  const overrides = {
    ...(name !== undefined && { name }),
    ...(description !== undefined && { description }),
  };
  switch (binding.kind) {
    case "tool":
      return {
        kind: "tool",
        tool: binding.tool,
        ...(binding.private === true && { private: true }),
        ...overrides,
      };
    case "agent": {
      const version = pick(patch.version, binding.version);
      return {
        kind: "agent",
        agent: binding.agent,
        ...(version !== undefined && { version }),
        ...overrides,
      };
    }
    case "workflow": {
      const version = pick(patch.version, binding.version);
      return {
        kind: "workflow",
        workflow: binding.workflow,
        ...(version !== undefined && { version }),
        ...overrides,
      };
    }
  }
}
