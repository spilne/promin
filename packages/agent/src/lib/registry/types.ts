// ---------------------------------------------------------------------------
// `AgentRegistry` — the "who can this gateway invoke" table.
//
// A `VersionedRegistry` of agent recipes: durable, JSON-serializable
// records the gateway resolves into a live `Agent` per request. Static
// config (model spec, role, tool names) lives here; runtime injectables
// (LLMProvider instances, AgentTool implementations, WorkflowRunner,
// MemoryStore) are supplied by the gateway when the recipe is materialised.
//
// Design choices:
//
// 1. Backend is a discriminated union so the registry stays open to other
//    runtimes. `local` and `remote` ship today.
//
// 2. Versions are immutable; the active pointer picks the one invocations
//    use, so operators publish, compare and roll back by promoting.
//
// 3. No tenant column — agents are tenant-agnostic templates. Tenant
//    binding happens at gateway invocation time via `agent.bind()` or
//    per-call opts (see LocalAgent.bind).
// ---------------------------------------------------------------------------

import type { TurnBudget } from "../budget/budget.ts";
import type { NetworkRecipe } from "../network/types.ts";
import type {
  RegisterVersionInput,
  Versioned,
  VersionedRegistry,
} from "../versioned-registry/types.ts";
import type { RoleBinding } from "../role/types.ts";

/**
 * What an agent version stores: the backend recipe plus operator metadata.
 * JSON-serializable; the runtime resolves it into a live `Agent` by
 * combining it with runtime injectables (LLM provider instances, tool
 * implementations, runner, memory store).
 */
export interface AgentRecipe {
  readonly backend: AgentBackend;
  readonly metadata: AgentMetadata;
}

/** `register` input body: metadata fields default when omitted. */
export interface AgentRecipeInput {
  readonly backend: AgentBackend;
  readonly metadata?: Partial<AgentMetadata>;
}

/**
 * A stored agent version. `enabled` (on the entry, per agent id) is the
 * operator kill switch: `false` keeps the agent browsable but refuses new
 * invocations (the gateway answers 410 Gone).
 */
export type RegisteredAgent = Versioned<AgentRecipe>;

export interface AgentMetadata {
  readonly description: string | null;
  readonly capabilities: ReadonlyArray<string>;
  readonly tags: ReadonlyArray<string>;
}

/**
 * Backend-specific recipe. Discriminated by `type`.
 *
 * - `local`  — LocalAgent running in this process (agentAction)
 * - `remote` — thin HTTP proxy forwarding calls to another Zorya deployment
 */
export type AgentBackend = LocalAgentBackend | RemoteAgentBackend;

export interface LocalAgentBackend {
  readonly type: "local";
  /**
   * Model identifier — runtime resolves to an `LLMProvider`.
   *
   * `credentialRef` is the BYOK hook: when set, the resolver fetches
   * the named secret from `SecretsStorage` (cascade: resource →
   * namespace → global) at request time and passes the value as the
   * LLM factory's `apiKey` argument. This lets a tenant supply their
   * own Anthropic / OpenAI / etc. key — they pay their own bills,
   * stay under their own contract, manage their own rate limits.
   * When unset, the host's pooled key is used (today's behaviour).
   */
  readonly model: {
    readonly provider: string;
    readonly id: string;
    readonly credentialRef?: string;
  };
  /**
   * The behavioral half of the recipe — persona prompt (plain or layered
   * over fragments) + tools + skills + capabilities — bound by `ref`
   * (shared, live link to the RoleRegistry) or `inline` (one-off embedded).
   * This is the single source of an agent's behavior; `resolveLocalAgent`
   * resolves it into the live persona, tool set, and capability gate. See
   * ROLE_AGENT_MODEL.
   */
  readonly role: RoleBinding;
  /**
   * MCP servers to attach: operator-configured servers by name
   * (`{ server }`), or http endpoints the host vets with its outbound
   * policy. The host resolves them with `loadMcpToolsFromRecipe` against
   * its allowlist and passes the tools as `resolveLocalAgent`'s
   * `deps.mcpTools`; every tool of an attached server (narrowed by the
   * entry's `tools`) is exposed as `<server>__<tool>`. MCP servers are a
   * deployment concern, so they stay on the agent, not the role.
   */
  readonly mcpServers?: ReadonlyArray<import("../mcp/types.ts").McpServerRecipe>;
  /**
   * RAG bindings. Each entry names a retriever the host supplies through
   * `resolveLocalAgent({ retrievers })` and says whether it is exposed as a
   * search tool, injected as context before every turn, or both. Like MCP
   * servers, retrievers are a deployment concern, so they stay on the agent.
   */
  readonly knowledge?: ReadonlyArray<AgentKnowledgeRecipe>;
  /** Per-turn step cap. Optional, runtime default applies when unset. */
  readonly maxStepsPerTurn?: number;
  /**
   * Offer only the `always` tools up front and load the rest through
   * `_search_tools` (`AgentActionConfig.toolSearch`). Names are tool names
   * as the model sees them (MCP: `<server>__<tool>`). Tools the agent
   * attaches itself (memory, network, retriever search, `loadSkill`) stay
   * offered; anything else not listed is deferred.
   */
  readonly toolSearch?: import("../tool-search.ts").ToolSearchConfig;
  /**
   * What one turn may spend, sub-agents included (`AgentActionConfig.budget`).
   * `maxCostUsd` needs the host to price the recipe's model
   * (`resolveLocalAgent({ costs })`). Unset: unlimited.
   */
  readonly budget?: TurnBudget;
  /**
   * Recipe-level auto-compaction config. JSON-serialisable subset of
   * the runtime `AutoCompactConfig` (no `when` predicate — closures
   * don't survive registry persistence). When set, OVERRIDES the host's
   * resolver-supplied default. Set to `false` to explicitly disable
   * for this recipe even if the host enables it globally. Leave
   * unset to inherit the host's setting.
   */
  readonly autoCompact?: AutoCompactRecipe | false;
  /** Recipe-level auto-distillation config. Same merge semantics as `autoCompact`. */
  readonly autoDistill?: AutoDistillRecipe | false;
  /**
   * Recipe-level token budget for `MemoryStore.resolveContext`. When
   * set, overrides the host default. JSON-serialisable subset (the
   * `estimate` / `estimateEpisode` callbacks are runtime-only and stay
   * host-supplied).
   */
  readonly contextBudget?: ContextBudgetRecipe;
  /**
   * Recipe-level opt-in to the agents network. When set, the resolver
   * auto-attaches `findAgent` and `callAgent` tools so this agent can
   * discover and delegate to peers in the same namespace. Leave unset
   * to keep this agent isolated. See `packages/agent/src/lib/network/types.ts`.
   */
  readonly network?: NetworkRecipe;
  /**
   * Score a sample of this agent's production turns with the host's named
   * live scorers. Unset: the agent's turns are not scored.
   */
  readonly liveScoring?: AgentLiveScoringRecipe;
  /**
   * Environment variable names that must be set at resolve time.
   * `resolveLocalAgent` throws a descriptive error when any are absent;
   * `applyDiscoveredAgents` emits a warning when registering a recipe
   * whose vars aren't in the current environment (but still registers —
   * the recipe is just JSON and can be used once the vars are set).
   */
  readonly requiredEnv?: ReadonlyArray<string>;
  /** Free-form extension knobs the resolver may consume. */
  readonly extra?: Readonly<Record<string, unknown>>;
}

/**
 * Remote backend — forwards all agent calls over HTTP to another Zorya
 * deployment. The local process acts as a pure proxy: it does not run
 * any LLM or memory store for this agent; everything lives on the remote.
 *
 * Use case: cross-org federation where Org A's coordinator delegates to
 * Org B's specialist without either side leaving its own trust boundary.
 */
export interface RemoteAgentBackend {
  readonly type: "remote";
  /** Base URL of the remote Zorya server. Trailing slash is stripped. */
  readonly endpoint: string;
  /** Agent id as registered on the remote server. */
  readonly remoteAgentId: string;
  /**
   * Auth credentials sent with every request. v1 supports bearer tokens
   * only. Pass `undefined` for unauthenticated local dev (same origin).
   */
  readonly auth?: {
    readonly kind: "bearer";
    readonly token: string;
  };
  /** Per-call timeout in ms. No timeout by default. */
  readonly timeoutMs?: number;
}

/**
 * Recipe-level subset of `AutoCompactConfig`. Numeric thresholds + mode
 * persist on the recipe; the predicate-based `when` escape hatch is
 * runtime-only (host can layer it via `resolveLocalAgent.deps.autoCompact.when`).
 */
export interface AutoCompactRecipe {
  readonly messageThreshold?: number;
  readonly tokenThreshold?: number;
  readonly contextLimit?: number;
  readonly compressAt?: number;
  readonly keepRecent?: number;
  readonly mode?: "background" | "blocking";
}

/**
 * Recipe-level subset of `AutoDistillConfig`. Numeric thresholds + mode
 * persist on the recipe; the predicate-based `when` escape hatch is
 * runtime-only (host can layer it via `resolveLocalAgent.deps.autoDistill.when`).
 *
 * Multiple thresholds compose with OR semantics — fires when ANY of
 * `messageThreshold`, `tokenThreshold`, `intervalMs` trips.
 */
export interface AutoDistillRecipe {
  readonly messageThreshold?: number;
  readonly tokenThreshold?: number;
  readonly intervalMs?: number;
  readonly force?: boolean;
  readonly mode?: "background" | "blocking";
}

/**
 * Live scoring of an agent's production turns (`backend.liveScoring`):
 * which of the host's named scorers judge a sample of the agent's turns.
 * Pure JSON. The host resolves `scorerRefs` against its scorer catalog
 * (`liveScoredFromRecipe` / `liveScorerFromRecipe` in `@promin/evals`) and
 * scores each sampled turn after it finishes, off the request path.
 */
export interface AgentLiveScoringRecipe {
  /** Names in the host's live scorer catalog. */
  readonly scorerRefs: ReadonlyArray<string>;
  /** Fraction of turns scored, 0..1, sampled deterministically by run id. Default 1. */
  readonly sampling?: { readonly rate: number };
  /** Most of the agent's sampled turns scored at once; the rest are dropped. */
  readonly maxConcurrent?: number;
}

/** Recipe-level subset of `TokenBudget`. */
export interface ContextBudgetRecipe {
  readonly maxMessageTokens: number;
  readonly maxEpisodeTokens?: number;
}

/**
 * How a knowledge binding reaches the model:
 *   - `tool`             — exposed as a search tool the model calls on demand
 *   - `context`          — searched with the turn's task before every turn and
 *                          injected as a system message
 *   - `tool-and-context` — both
 */
export type AgentKnowledgeMode = "tool" | "context" | "tool-and-context";

/** JSON-serialisable retriever binding on a recipe (`backend.knowledge[]`). */
export interface AgentKnowledgeRecipe {
  /** Key into `ResolveLocalAgentDeps.retrievers`. */
  readonly id: string;
  /** LLM-facing tool name. Default `retrieverToolName(id)` (`search_<id>`). */
  readonly name?: string;
  /** LLM-facing tool description. */
  readonly description?: string;
  /** Results per search. Default: the retriever's own default. */
  readonly topK?: number;
  /** Include source metadata in tool output. Default true. */
  readonly includeSources?: boolean;
  /** Include relevance scores in the model-visible tool output. Default false. */
  readonly includeScores?: boolean;
  /** Truncate each returned chunk to this many characters. */
  readonly maxChunkCharacters?: number;
  /** Filter applied to every search through this binding. */
  readonly filter?: {
    readonly tags?: ReadonlyArray<string>;
    readonly metadata?: Readonly<Record<string, string | number | boolean>>;
  };
  /** Default `tool`. */
  readonly mode?: AgentKnowledgeMode;
}

/** `AgentRegistry.register` input. */
export type RegisterAgentInput = RegisterVersionInput<AgentRecipeInput>;

/** `AgentRegistry.list` filter; every field narrows. */
export interface AgentFilter {
  /** Only agents whose `metadata.capabilities` include this. */
  readonly capability?: string;
  /** Only agents whose `metadata.tags` include this. */
  readonly tag?: string;
  /** Only this backend type. */
  readonly backendType?: AgentBackend["type"];
  /** Designer drafts (`AGENT_DRAFT_ID_PREFIX` ids): hide (`"exclude"`) or list only them. */
  readonly drafts?: "exclude" | "only";
}

/** Versioned store of agent recipes. */
export type AgentRegistry = VersionedRegistry<AgentRecipe, AgentFilter, AgentRecipeInput>;

/** Id prefix of ephemeral Designer drafts. */
export const AGENT_DRAFT_ID_PREFIX = "__draft__";

/** Default `AgentMetadata` shape for new registrations. */
export const DEFAULT_AGENT_METADATA: AgentMetadata = {
  description: null,
  capabilities: [],
  tags: [],
};
