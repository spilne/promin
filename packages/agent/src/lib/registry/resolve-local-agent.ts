// ---------------------------------------------------------------------------
// `resolveLocalAgent` — turn a `RegisteredAgent` recipe into a live
// `LocalAgent` by combining the JSON-serializable backend config with
// runtime injectables (LLM provider factory, tool implementations,
// runner, memory store).
//
// This is the bridge between "static config in a database" and
// "executable agent in process." Gateways call it once per request to
// materialize the agent, then call `.bind()` for tenancy.
//
// The function is intentionally narrow: it only handles `backend.type === "local"`.
// Future backends (acp, mastra, http) get their own resolvers — the
// gateway picks based on `backend.type`.
// ---------------------------------------------------------------------------

import type { BlobStore, WorkflowRunner } from "@promin/workflow";
import { LocalAgent, type LocalAgentConfig } from "../agent/local-agent.ts";
import type { LLMProvider } from "../llm-provider.ts";
import type { MemoryStore } from "../memory/types.ts";
import type { PendingApprovalStore } from "../approvals/pending-approval-store.ts";
import type { AgentTool } from "../tool.ts";
import type { Consolidator } from "../memory/consolidator.ts";
import type { ConsolidatorRateLimitConfig } from "../memory/rate-limited-consolidator.ts";
import type { AutoCompactConfig, AutoDistillConfig } from "../agent/auto-consolidation.ts";
import type { TokenBudget } from "../memory/types.ts";
import type { SecretsStorage } from "../secrets/types.ts";
import type {
  AutoCompactRecipe,
  AutoDistillRecipe,
  ContextBudgetRecipe,
  LocalAgentBackend,
  RegisteredAgent,
} from "./types.ts";
import type { SkillRegistry } from "../skills/types.ts";
import {
  buildSkillCatalogPrompt,
  type ResolvedSkillEntry,
} from "../skills/resolve-skill-catalog.ts";
import { LOAD_SKILL_TOOL_NAME, createLoadSkillTool } from "../skills/load-skill-tool.ts";
import { resolveSystemPrompt } from "../fragments/resolve-prompt.ts";
import type { FragmentRegistry } from "../fragments/types.ts";
import type { RoleDefinition } from "../role/types.ts";
import type { AgentRetrieverBinding } from "../agent/retriever-bindings.ts";
import type { RetrieverRegistry } from "../rag/retriever-registry.ts";
import type { Retriever, RetrieverCaller } from "../rag/types.ts";
import type { AgentBudgets } from "../budget/agent-budgets.ts";
import type { ModelCostRegistry } from "../metrics/types.ts";

/** Caller-supplied runtime injectables. */
export interface ResolveLocalAgentDeps {
  readonly runner: WorkflowRunner;
  /**
   * Turns what a caller's UI shows (a turn's `clientContext`) into
   * reference data for the model — see `LocalAgentConfig.clientContext`.
   * A host concern (it reads the host's own records), so it is not part
   * of the recipe.
   */
  readonly clientContext?: import("../agent/client-context.ts").ClientContextConfig;
  readonly memory?: MemoryStore;
  /**
   * Pending-approval index the agent's thread turns record into and resume
   * from — see `LocalAgentConfig.approvals`. Pass the host's shared, durable
   * store; omitted, agents over the same runner share an in-memory one.
   */
  readonly approvals?: PendingApprovalStore;
  /** See `LocalAgentConfig.approvalTtlMs`. */
  readonly approvalTtlMs?: number;
  /** See `LocalAgentConfig.blobs`. Pass the host's shared store. */
  readonly blobs?: BlobStore;
  /** See `LocalAgentConfig.blobOffloadMinBytes`. */
  readonly blobOffloadMinBytes?: number;
  /**
   * Resolve `(provider, modelId, apiKey?)` → `LLMProvider`. The host
   * typically builds this from a config map of API keys + provider
   * adapters; the optional `apiKey` arg is the BYOK hook — when set,
   * the factory should construct the provider with that key instead of
   * the host's pooled default. Existing factories that ignore the
   * third arg keep working unchanged.
   */
  readonly llm: (provider: string, modelId: string, apiKey?: string) => LLMProvider;
  /**
   * Pre-resolved BYOK credential, typically sourced from
   * `resolveCredentialRef()` (also in this module) before invoking
   * `resolveLocalAgent`. When unset, the LLM factory uses its baseline.
   * Multi-tenant gateways resolve the credential per-request and pass
   * the value here.
   */
  readonly apiKey?: string;
  /**
   * Tool name → implementation. Tool names referenced by the recipe but
   * absent from this map cause a clear error (see `onUnknownTool`).
   */
  readonly tools: Readonly<Record<string, AgentTool<any, any>>>;
  /**
   * Optional default namespace baked into the resolved agent. Multi-tenant
   * gateways usually leave this unset and `.bind()` per request.
   */
  readonly namespaceId?: string;
  /** Optional default resource. Same caveat as `namespaceId`. */
  readonly resourceId?: string;
  /**
   * Behavior for tool names referenced by the recipe but missing from `tools`.
   * Default `"throw"`. `"skip"` quietly drops them — useful when an agent
   * recipe pins forward-looking tool names that the deployment doesn't have yet.
   */
  readonly onUnknownTool?: "throw" | "skip";
  /**
   * Plug in a custom Consolidator for `compactThread` / `distillThread`.
   * When omitted, LocalAgent auto-builds a `DefaultConsolidator` (using
   * `consolidatorLlm` below or the chat LLM as a fallback).
   */
  readonly consolidator?: Consolidator;
  /**
   * LLM used by the auto-built consolidator. Distillation is summarisation
   * — usually fine to use a cheaper model than the chat LLM.
   */
  readonly consolidatorLlm?: LLMProvider;
  /** Metric labels of `consolidatorLlm` calls; see `LocalAgentConfig.consolidatorLlmProvider`. */
  readonly consolidatorLlmProvider?: string;
  readonly consolidatorLlmModel?: string;
  /**
   * Distill rate limit (manual and auto). Default
   * `DEFAULT_DISTILL_RATE_LIMIT`; `false` turns it off. See
   * `LocalAgentConfig.distillRateLimit`.
   */
  readonly distillRateLimit?: ConsolidatorRateLimitConfig | false;
  /**
   * Auto-compaction config — fires `compactThread` after each thread
   * turn when the configured rule trips. Set to `false` (or leave unset)
   * to keep compaction manual-only via `agent.compactThread()`.
   */
  readonly autoCompact?: AutoCompactConfig | false;
  /**
   * Auto-distillation config — fires `distillThread` after each thread
   * turn when the configured rule trips. Writes a ResourceEpisode +
   * dedup'd resource facts so future threads under the same
   * `(namespace, resource)` see the gist.
   */
  readonly autoDistill?: AutoDistillConfig | false;
  /**
   * Token budget governing `resolveContext`-driven prompt assembly per
   * turn. Set `maxEpisodeTokens > 0` to consume the rollups
   * compactThread / distillThread write so future turns benefit from
   * the trimmed gist instead of seeing the full raw history.
   */
  readonly contextBudget?: TokenBudget;
  /**
   * Optional agents-network wiring. When set, recipes that declare
   * `backend.network` get `findAgent` + `callAgent` auto-attached.
   * Without it, a recipe's `network` field is ignored — the host hasn't
   * opted into the network surface.
   */
  readonly network?: import("../network/runtime.ts").NetworkRuntimeDeps;
  /**
   * Retrievers the recipe's `backend.knowledge[].id` entries resolve
   * against — a plain id → `Retriever` map or a `RetrieverRegistry`, which
   * is read from `namespaceId` (that namespace's rows, then global ones). A
   * recipe naming an id that isn't here throws, like an unknown tool.
   */
  readonly retrievers?: Readonly<Record<string, Retriever>> | RetrieverRegistry;
  /** Return false to leave a recipe's knowledge binding out for this caller. */
  readonly knowledgeAccess?: (params: { readonly id: string }) => boolean | Promise<boolean>;
  /** Authenticated caller passed to every bound retriever search. */
  readonly knowledgeCaller?: RetrieverCaller;
  /**
   * Skill registry the auto-attached `loadSkill` tool reads bodies from.
   * Required for skills to work: a recipe's `backend.skills` is ignored
   * unless both this and `skillCatalog` are supplied.
   */
  readonly skills?: SkillRegistry;
  /**
   * Pre-resolved skill catalog for this recipe — the async output of
   * `resolveSkillCatalog`, sourced before calling this resolver,
   * exactly like `apiKey` via `resolveCredentialRef`. When present and
   * non-empty, its `description` + `whenToUse` are injected into the system
   * prompt and `loadSkill` is auto-attached (bound to this catalog).
   */
  readonly skillCatalog?: ReadonlyArray<ResolvedSkillEntry>;
  /**
   * Optional fragment registry. When a recipe uses the layered system-prompt
   * form (`{ base, layers }`), each layer name is resolved through this
   * registry and concatenated with `base`. A recipe declaring layers
   * without a registry wired here still resolves — only `base` is used and
   * each missing layer logs a warning. Recipes using the plain string form
   * are unaffected.
   */
  readonly fragments?: FragmentRegistry;
  /**
   * Pre-resolved role definition — the behavioral bundle (persona prompt +
   * tools + capabilities) sourced from `resolveRoleBinding()` before calling
   * this resolver, exactly like `skillCatalog` / `apiKey`. When set, it
   * is the source of persona + tools + capabilities, overriding the inline
   * `backend.systemPrompt` / `backend.tools`. A `ref` binding MUST be
   * pre-resolved here; an `inline` binding resolves automatically when this
   * is omitted. Skills still arrive via `skillCatalog` (the host resolves
   * the catalog from the role's `skills` when a role is bound).
   */
  readonly role?: RoleDefinition;
  /**
   * Tools of the recipe's `backend.mcpServers`, pre-resolved by
   * `loadMcpToolsFromRecipe` (async: it connects) before calling this
   * resolver. Every one is attached to the agent. A recipe that declares
   * MCP servers without this throws, so they are never silently dropped.
   */
  readonly mcpTools?: Readonly<Record<string, AgentTool<any, any>>>;
  /**
   * Per-model rates. Prices the agent's spend for `backend.budget.maxCostUsd`
   * (and namespace / thread cost budgets); `catalogCostRegistry` builds one
   * from a `ModelCatalog` whose items carry `pricing`.
   */
  readonly costs?: ModelCostRegistry;
  /** Thread and namespace budgets — see `LocalAgentConfig.budgets`. */
  readonly budgets?: AgentBudgets;
}

/**
 * Materialize a `LocalAgent` from a registered recipe. Throws if
 * `agent.backend.type !== "local"` — callers should branch on backend
 * type before calling this resolver.
 */
export async function resolveLocalAgent(
  agent: RegisteredAgent,
  deps: ResolveLocalAgentDeps,
): Promise<LocalAgent> {
  if (agent.backend.type !== "local") {
    throw new Error(
      `resolveLocalAgent: backend type "${agent.backend.type}" is not supported. ` +
        "Branch on agent.backend.type before resolving.",
    );
  }
  const backend: LocalAgentBackend = agent.backend;

  // The behavioral triple (persona + tools + capabilities) comes from the
  // bound role when there is one, falling back to the inline backend fields
  // so existing recipes resolve unchanged. A `ref` binding must be
  // pre-resolved into `deps.role`; an `inline` binding resolves here.
  const effective = effectiveDefinition(agent, deps.role);

  const tools = pickTools(effective.tools, deps.tools, deps.onUnknownTool ?? "throw");
  attachMcpTools({ agent, backend, tools, mcpTools: deps.mcpTools });

  // Skills: when the recipe declares a catalog AND the host pre-resolved it
  // (deps.skillCatalog, via resolveSkillCatalog) we (a) append the catalog
  // block — description + whenToUse only, never bodies — to the system
  // prompt, and (b) auto-attach `loadSkill` bound to the catalog + registry
  // so the model can pull a body into context on demand. The system prompt
  // is rebuilt from this on every replay (it isn't journaled), so editing
  // the recipe's catalog surfaces on the next turn; bodies stay out of the
  // prompt and travel only through the journaled loadSkill result.
  // Resolve the recipe's systemPrompt to a flat string first (handles
  // plain-string, layered { base, layers }, and null shapes), then append
  // the skill catalog block when there is one.
  const baseSystemPrompt = await resolveSystemPrompt({
    systemPrompt: effective.systemPrompt,
    ...(deps.fragments !== undefined && { fragments: deps.fragments }),
  });
  const catalog = deps.skillCatalog ?? [];
  const catalogBlock = buildSkillCatalogPrompt(catalog);
  const systemPrompt =
    catalogBlock && baseSystemPrompt
      ? `${baseSystemPrompt}\n\n${catalogBlock}`
      : ((catalogBlock || baseSystemPrompt) ?? undefined);
  if (catalog.length > 0 && deps.skills && !(LOAD_SKILL_TOOL_NAME in tools)) {
    tools[LOAD_SKILL_TOOL_NAME] = createLoadSkillTool({ registry: deps.skills, catalog });
  }
  // `loadSkill` is attached here, not picked by the recipe's author: with
  // tool search on it stays offered, never behind a search.
  const toolSearch =
    backend.toolSearch && LOAD_SKILL_TOOL_NAME in tools
      ? {
          ...backend.toolSearch,
          always: [...new Set([...backend.toolSearch.always, LOAD_SKILL_TOOL_NAME])],
        }
      : backend.toolSearch;

  // BYOK: deps.apiKey carries a pre-resolved credential — typically
  // sourced via `resolveCredentialRef()` (this module) before calling
  // resolveLocalAgent; secrets-storage I/O happens in the
  // caller, not here.
  const llm = deps.llm(backend.model.provider, backend.model.id, deps.apiKey);

  // Merge runtime config: recipe wins, host's deps fall back. The recipe
  // carries JSON-serialisable subsets; the host's deps may carry richer
  // shapes (e.g. AutoCompactConfig.when predicate). When the recipe
  // explicitly says `false`, that overrides the host completely.
  const autoCompact = mergeAutoCompact(backend.autoCompact, deps.autoCompact);
  const autoDistill = mergeAutoDistill(backend.autoDistill, deps.autoDistill);
  const contextBudget = mergeContextBudget(backend.contextBudget, deps.contextBudget);
  const retrievers = await resolveKnowledgeBindings({
    knowledge: backend.knowledge,
    available: deps.retrievers,
    namespaceId: deps.namespaceId,
    knowledgeAccess: deps.knowledgeAccess,
    caller: deps.knowledgeCaller,
  });

  const config: LocalAgentConfig = {
    agent: {
      name: agent.id,
      llm,
      tools,
      systemPrompt,
      maxSteps: backend.maxStepsPerTurn,
      ...(toolSearch !== undefined && { toolSearch }),
      ...(backend.budget !== undefined && { budget: backend.budget }),
      // Names the model for pricing (`costs`) and LLM metrics.
      llmProvider: backend.model.provider,
      llmModel: backend.model.id,
      ...(deps.costs !== undefined && { costs: deps.costs }),
    },
    ...(deps.budgets !== undefined && { budgets: deps.budgets }),
    // Threads this agent creates carry the recipe id as their owner stamp.
    agentId: agent.id,
    runner: deps.runner,
    memory: deps.memory,
    ...(deps.approvals !== undefined && { approvals: deps.approvals }),
    ...(deps.approvalTtlMs !== undefined && { approvalTtlMs: deps.approvalTtlMs }),
    ...(deps.blobs && { blobs: deps.blobs }),
    ...(deps.blobOffloadMinBytes !== undefined && {
      blobOffloadMinBytes: deps.blobOffloadMinBytes,
    }),
    namespaceId: deps.namespaceId,
    resourceId: deps.resourceId,
    // Capabilities gate elevated tools — see filterToolsByCapability. Sourced
    // from the role when bound (it describes the behavior), else the recipe's.
    capabilities: effective.capabilities ?? agent.metadata.capabilities,
    consolidator: deps.consolidator,
    consolidatorLlm: deps.consolidatorLlm,
    ...(deps.consolidatorLlmProvider !== undefined && {
      consolidatorLlmProvider: deps.consolidatorLlmProvider,
    }),
    ...(deps.consolidatorLlmModel !== undefined && {
      consolidatorLlmModel: deps.consolidatorLlmModel,
    }),
    ...(deps.distillRateLimit !== undefined && { distillRateLimit: deps.distillRateLimit }),
    autoCompact,
    autoDistill,
    contextBudget,
    ...(retrievers !== undefined && { retrievers }),
    ...(deps.clientContext !== undefined && { clientContext: deps.clientContext }),
    // Auto-attach findAgent / callAgent only when both sides opt in:
    // the recipe declares `backend.network` AND the host wired runtime
    // deps. Recipe alone or deps alone is a no-op.
    ...(backend.network && deps.network ? { network: { deps: deps.network, recipe: agent } } : {}),
  };

  return new LocalAgent(config);
}

/**
 * Add the recipe's pre-resolved MCP tools to `tools`. Throws when the
 * recipe declares MCP servers the host did not resolve, or when an MCP
 * tool name collides with a tool the role already picked.
 */
function attachMcpTools(params: {
  agent: RegisteredAgent;
  backend: LocalAgentBackend;
  tools: Record<string, AgentTool<any, any>>;
  mcpTools: ResolveLocalAgentDeps["mcpTools"];
}): void {
  const { agent, backend, tools, mcpTools } = params;
  if ((backend.mcpServers?.length ?? 0) > 0 && mcpTools === undefined) {
    throw new Error(
      `resolveLocalAgent: recipe "${agent.id}" attaches MCP servers but deps.mcpTools is ` +
        "unset. Load them with loadMcpToolsFromRecipe() and pass the result.",
    );
  }
  for (const [name, tool] of Object.entries(mcpTools ?? {})) {
    if (tools[name] !== undefined) {
      throw new Error(
        `resolveLocalAgent: MCP tool "${name}" collides with a tool of the same name.`,
      );
    }
    tools[name] = tool;
  }
}

/**
 * Turn the recipe's `backend.knowledge` entries into live retriever
 * bindings, looking each id up in the host's retrievers.
 */
async function resolveKnowledgeBindings(params: {
  knowledge: LocalAgentBackend["knowledge"];
  available: ResolveLocalAgentDeps["retrievers"];
  namespaceId: string | undefined;
  knowledgeAccess: ResolveLocalAgentDeps["knowledgeAccess"];
  caller: ResolveLocalAgentDeps["knowledgeCaller"];
}): Promise<Record<string, AgentRetrieverBinding> | undefined> {
  const { knowledge, available, namespaceId, knowledgeAccess, caller } = params;
  if (!knowledge || knowledge.length === 0) return undefined;
  const out: Record<string, AgentRetrieverBinding> = {};
  for (const { id, ...options } of knowledge) {
    if (knowledgeAccess && !(await knowledgeAccess({ id }))) continue;
    const retriever = await lookupRetriever({ available, id, namespaceId });
    if (!retriever) {
      throw new Error(
        `resolveLocalAgent: knowledge retriever "${id}" referenced by the recipe but not ` +
          `provided in deps.retrievers${namespaceId !== undefined ? ` for namespace "${namespaceId}"` : ""}.`,
      );
    }
    out[id] = {
      ...options,
      retriever,
      ...(caller !== undefined && { caller }),
    };
  }
  return Object.keys(out).length > 0 ? out : undefined;
}

async function lookupRetriever(params: {
  available: ResolveLocalAgentDeps["retrievers"];
  id: string;
  namespaceId: string | undefined;
}): Promise<Retriever | undefined> {
  const { available, id, namespaceId } = params;
  if (!available) return undefined;
  if (isRetrieverRegistry(available)) {
    // `resolve` re-reads a store-backed registry on a miss.
    const row = await available.resolve({
      id,
      ...(namespaceId !== undefined && { namespaceId }),
    });
    return row?.retriever;
  }
  return Object.hasOwn(available, id) ? available[id] : undefined;
}

function isRetrieverRegistry(
  value: NonNullable<ResolveLocalAgentDeps["retrievers"]>,
): value is RetrieverRegistry {
  const candidate = value as Partial<RetrieverRegistry>;
  return (
    typeof candidate.get === "function" &&
    typeof candidate.resolve === "function" &&
    typeof candidate.list === "function" &&
    typeof candidate.register === "function"
  );
}

/**
 * The behavioral definition a resolve should use. Precedence:
 *   1. `preResolved` — a role the host resolved via `resolveRoleBinding()`
 *      (the only way a `ref` binding gets here).
 *   2. `backend.role.inline` — resolves with no I/O.
 *
 * Throws on a `ref` binding with nothing pre-resolved — the host must
 * resolve it (async) and pass `deps.role`.
 */
function effectiveDefinition(agent: RegisteredAgent, preResolved?: RoleDefinition): RoleDefinition {
  if (preResolved) return preResolved;
  const binding = (agent.backend as LocalAgentBackend).role;
  if ("inline" in binding) return binding.inline;
  throw new Error(
    `resolveLocalAgent: backend.role is a ref ("${binding.ref.id}") — resolve it via ` +
      "resolveRoleBinding() and pass the result as deps.role.",
  );
}

function pickTools(
  names: ReadonlyArray<string>,
  available: Readonly<Record<string, AgentTool<any, any>>>,
  onUnknown: "throw" | "skip",
): Record<string, AgentTool<any, any>> {
  const out: Record<string, AgentTool<any, any>> = {};
  for (const name of names) {
    const tool = available[name];
    if (!tool) {
      if (onUnknown === "skip") continue;
      throw new Error(
        `resolveLocalAgent: tool "${name}" referenced by the recipe but not provided ` +
          "in deps.tools. Either add the implementation or set onUnknownTool: 'skip'.",
      );
    }
    // Disabled tools are treated like unknown ones — operator kill-
    // switched the implementation. The agent doesn't get a stale
    // reference; the catalog still shows the tool with a 'disabled'
    // badge so operators see the gap.
    if (tool.enabled === false) {
      if (onUnknown === "skip") continue;
      throw new Error(
        `resolveLocalAgent: tool "${name}" is disabled (enabled: false) on the host. ` +
          "Re-enable it or remove the reference from the recipe.",
      );
    }
    out[name] = tool;
  }
  return out;
}

// ---------------------------------------------------------------------------
// Merge helpers — recipe wins, host's deps are fallback.
//
// Convention: recipe `false` is "explicitly off, override host"; recipe
// `undefined` means "inherit host"; recipe object means "use these
// numeric fields, but the host's `when` predicate (if any) carries
// through so power users can compose recipe knobs with custom logic".
// ---------------------------------------------------------------------------

function mergeAutoCompact(
  recipe: AutoCompactRecipe | false | undefined,
  host: AutoCompactConfig | false | undefined,
): AutoCompactConfig | false | undefined {
  if (recipe === false) return false;
  if (recipe === undefined) return host;
  if (host === false || host === undefined) return recipe;
  // Both present — recipe wins on numeric fields, host's `when`
  // predicate carries through for callers that want a numeric gate
  // PLUS a closure (predicate ORs against the threshold check).
  return { ...host, ...recipe };
}

function mergeAutoDistill(
  recipe: AutoDistillRecipe | false | undefined,
  host: AutoDistillConfig | false | undefined,
): AutoDistillConfig | false | undefined {
  if (recipe === false) return false;
  if (recipe === undefined) return host;
  if (host === false || host === undefined) return recipe;
  return { ...host, ...recipe };
}

function mergeContextBudget(
  recipe: ContextBudgetRecipe | undefined,
  host: TokenBudget | undefined,
): TokenBudget | undefined {
  if (recipe === undefined) return host;
  if (host === undefined) return recipe;
  // Recipe wins on the numeric fields; host's `estimate` callbacks
  // (closures) carry through.
  return { ...host, ...recipe };
}

/**
 * BYOK credential resolution. Reads `recipe.backend.model.credentialRef`
 * and looks up the named secret with cascade (resource → namespace →
 * global). Returns `undefined` when the recipe doesn't declare a
 * credentialRef — that's the host-default path. Throws when a ref IS
 * declared but the secret isn't resolvable, so misconfig surfaces
 * loudly instead of silently using the wrong key.
 *
 * This pre-step is the caller's responsibility. The agent gateway
 * pattern is:
 *
 *   const apiKey = await resolveCredentialRef({ recipe, secrets, scope });
 *   const agent = await resolveLocalAgent(recipe, { ...deps, apiKey });
 *
 * Hosts without BYOK (single-tenant, env-var keys) skip this entirely.
 */
export async function resolveCredentialRef(params: {
  readonly recipe: RegisteredAgent;
  readonly secrets?: SecretsStorage;
  readonly scope?: { readonly namespaceId?: string; readonly resourceId?: string };
}): Promise<string | undefined> {
  const { recipe, secrets, scope } = params;
  if (recipe.backend.type !== "local") return undefined;
  const ref = recipe.backend.model.credentialRef;
  if (ref === undefined) return undefined;
  if (!secrets) {
    throw new Error(
      `resolveCredentialRef: recipe "${recipe.id}" declares credentialRef "${ref}" but no ` +
        "SecretsStorage was supplied. Wire one in to enable BYOK.",
    );
  }
  const resolved = await secrets.resolve({
    ...(scope?.namespaceId !== undefined && { namespaceId: scope.namespaceId }),
    ...(scope?.resourceId !== undefined && { resourceId: scope.resourceId }),
    key: ref,
  });
  if (!resolved) {
    throw new Error(
      `resolveCredentialRef: credentialRef "${ref}" not found in any scope ` +
        `(namespace=${scope?.namespaceId ?? "<none>"}, ` +
        `resource=${scope?.resourceId ?? "<none>"}). ` +
        "Set the secret at global scope as a fallback, or per-namespace / per-resource for BYOK.",
    );
  }
  return resolved.value;
}
