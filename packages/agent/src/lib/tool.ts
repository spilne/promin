import { ProminConfigurationError } from "./agent/configuration-error.ts";
import { z } from "zod";
import type { RunPrincipalRef, RunSecurityContext } from "@promin/workflow";
import type { MediaPart } from "./content-part.ts";
import type { SubAgentDelegation } from "./delegation/types.ts";
import type { ToolAuditEntry, ToolAuditLogger } from "./tool-audit/types.ts";
import type { TurnFence } from "./lease/agent-turn-gate.ts";
import type {
  EpisodeInput,
  EpisodeListParams,
  EpisodicRecord,
  Fact,
  MemoryStore,
  ScopedKey,
  ThreadKey,
} from "./memory/types.ts";

/**
 * Free-form progress sink for long-running tools. Without it, a tool that
 * takes 30s emits `tool.start`, then nothing until `tool.end` — consumers
 * see a frozen spinner. With it, the tool emits incremental payloads that
 * surface as `tool.progress` SessionEvents (labeled with the current
 * turn / step / toolCallId), so the UI can render "downloading… 50%".
 *
 * The writer is injected by the turn engine (`agentAction`).
 * Unit tests that call `tool.execute(input)` directly get `ctx === undefined`
 * — always access via the optional chain.
 *
 * Example:
 *
 *   tool({
 *     name: "download",
 *     parameters: z.object({ url: z.string() }),
 *     execute: async ({ url }, ctx) => {
 *       ctx?.writer?.write({ phase: "connecting" });
 *       const res = await fetch(url);
 *       ctx?.writer?.write({ phase: "downloading", percent: 0 });
 *       // ... emit { percent: 25 }, { percent: 50 } as bytes arrive
 *       ctx?.writer?.write({ phase: "decoding" });
 *       return await decode(res);
 *     },
 *   });
 *
 * `payload` is opaque — producer and consumer agree on shape. Common
 * shapes: `{ percent: number }`, `{ phase: string }`, `{ stepName, ok }`.
 *
 * Sibling concern: `tool.progress` covers the "what's happening" channel.
 * For "the result references a binary / external resource" (image, file,
 * URL embedded in the assistant text), an artifact-marker event is the
 * right shape — deferred until a concrete consumer needs it, since the
 * `ArtifactRef` shape depends on whether refs are signed URLs, storage
 * handles, blob refs, or MCP resource ids.
 */
export interface ToolWriter {
  write(payload: unknown): void;
}

/**
 * Caller scope visible to tool execute bodies — populated by the agent
 * runtime per-call. Lets scope-aware tools (durable scheduler, secrets,
 * audit) act on behalf of the live caller without each tool needing
 * its own per-call construction wrapper.
 */
export interface ToolScope {
  readonly namespaceId?: string;
  readonly resourceId?: string;
  readonly threadId?: string;
  /** Recipe id of the agent the tool is executing under. */
  readonly agentId?: string;
  /** Immutable identity of the durable turn executing this tool. */
  readonly securityContext?: RunSecurityContext;
}

/** Per-call execution context handed to `tool.execute` as an optional second arg. */
export interface ToolExecuteContext {
  /**
   * Progress sink. Always present when the tool is invoked through the
   * agent loop with an event bus; absent in unit tests that call
   * `execute` directly. Tool authors should treat as optional via `?.`.
   */
  readonly writer?: ToolWriter;
  /**
   * Caller scope (namespace, resource, thread, agentId). Populated by
   * the agent runtime — present when invoked through `agentAction` /
   * `LocalAgent`; absent in unit tests that call `execute` directly.
   * Tool authors that need scope should treat it as optional and fall
   * back to a sensible default or throw a clear error.
   */
  readonly scope?: ToolScope;
  /**
   * Audit sink for elevated tools. Populated by the agent runtime from
   * the agent config. `createElevatedTool` emits one record here per
   * `ctx.audit()` call once the tool body completes. Absent → audit
   * calls are still enforced but not persisted.
   */
  readonly toolAuditLogger?: ToolAuditLogger;
  /**
   * Id of the model's tool call this execution answers. Stable across
   * crash recovery: a tool marked `idempotent` that the engine re-runs
   * after a crash sees the same id, so a side-effecting tool can pass it
   * downstream as an idempotency key (payment `Idempotency-Key`, upsert
   * key, message dedupe id). Always set by the agent engine.
   */
  readonly toolCallId?: string;
  /**
   * Aborted when the turn is cancelled or the call exceeds its timeout.
   * Pass it to `fetch` / child processes so the work stops; the engine
   * stops waiting on abort either way and reports the call as failed.
   * Always set by the agent engine.
   */
  readonly signal?: AbortSignal;
  /**
   * Workflow id of the turn, the same on every replay of it. Some providers
   * use a `toolCallId` again in a later turn: together the two are unique.
   */
  readonly turnId?: string;
  /** Turn lease fencing thread-scoped writes, when this is a thread turn. */
  readonly turnFence?: TurnFence;
  /** Time limit the engine enforces on this call, when one applies. */
  readonly timeoutMs?: number;
}

/**
 * Something the caller's UI should do after a tool call: open a record,
 * apply a filter. `type` and the other fields are a contract between the
 * host's tools and its client; the engine only carries them. JSON values.
 */
export type ClientEffect = { readonly type: string } & Readonly<Record<string, unknown>>;

/**
 * Thrown by a tool's `execute` when the change could not be applied
 * because what it targets is not in the state the call assumed (a version
 * moved, a status changed, someone else got there first). The engine turns
 * it into one uniform error result that carries `current`, so the model
 * can decide what to do from the state as it is now.
 */
export class ToolConflictError extends Error {
  /** The target's state now, as the model should see it (JSON-serializable). */
  readonly current?: unknown;

  constructor(params: { message: string; current?: unknown }) {
    super(params.message);
    this.name = "ToolConflictError";
    if (params.current !== undefined) this.current = params.current;
  }
}

/**
 * Verdict of `AgentTool.revalidate`: run the call, or don't because what
 * it targets changed since the call was proposed. `reason` is shown to
 * the model, so say what the current state is.
 */
export type ToolRevalidation =
  | { readonly ok: true }
  | { readonly ok: false; readonly reason: string };

/** Whether a call needs a person's approval, for every input or decided per input. */
export type ApprovalRequirement<TInput> = boolean | ((input: TInput) => boolean | Promise<boolean>);

/** Whether some call of the tool may need approval. */
export function mayNeedApproval(tool: Pick<AgentTool<any, any>, "requireApproval">): boolean {
  return tool.requireApproval !== undefined && tool.requireApproval !== false;
}

export interface AgentTool<TInput = unknown, TOutput = unknown> {
  /** Stable identifier — used as the LLM tool name and registry key. */
  name: string;
  /** What the tool does. Sent verbatim to the LLM. */
  description: string;
  /** When and how to use this tool vs alternatives. Appended to the LLM description. */
  usage?: string;
  /** Few-shot examples shown to the LLM alongside the description. */
  examples?: Array<{ input: TInput; output: string }>;
  parameters: z.ZodType<TInput>;
  /**
   * Raw JSON Schema advertised to the LLM instead of one derived from
   * `parameters` — for tools whose schema already exists as JSON Schema
   * (an MCP server's `inputSchema`). Sent as-is apart from the top-level
   * guards every provider needs (`type: "object"`, no top-level
   * `oneOf`/`anyOf`/`allOf`, no `$schema`). `parameters` still validates
   * the call's input at runtime.
   */
  jsonSchema?: Readonly<Record<string, unknown>>;
  /**
   * Run the tool. The optional `ctx` carries per-call wiring like a
   * progress writer; a tool that needs none of it takes only `input`.
   */
  execute: (input: TInput, ctx?: ToolExecuteContext) => Promise<TOutput>;
  /**
   * Shape of what `execute` returns. The output is parsed with it and the
   * model reads the parsed value, so a plain `z.object` also drops fields
   * the model has no use for. Output that fails it comes back as an error
   * result saying the tool ran (its effects may have happened).
   */
  outputSchema?: z.ZodType<TOutput>;
  /**
   * Ask a person before the call runs: always, or when the function says so
   * for this input (above an amount, outside a folder). The function must not
   * have side effects; its verdict is journaled, and throwing counts as yes.
   */
  requireApproval?: ApprovalRequirement<TInput>;
  /**
   * Checked right before `execute`, after any approval: is the call still
   * valid against the current state? An approval can be decided hours
   * after the model proposed the call; this is where a tool notices that
   * the record it targets has changed since (a status moved, a version
   * bumped). `{ ok: false }` skips `execute` and gives the model `reason`
   * as an error result, so it can re-read and propose again.
   *
   * Must not have side effects: the engine journals the verdict and may
   * ask again after a crash. Throwing counts as "not ok". Not asked for a
   * call whose input fails `parameters`.
   */
  revalidate?: (
    input: TInput,
    ctx?: ToolExecuteContext,
  ) => ToolRevalidation | Promise<ToolRevalidation>;
  /**
   * What a successful call changed, as resource names the host and its
   * clients agree on (`"exceptions"`, `"job:J-12"`): a list, or a function
   * of the call's input and output. The engine sends them on `tool.end`,
   * so a UI showing those resources knows to refresh. Not shown to the
   * model. Nothing is sent for a failed call.
   */
  affects?:
    | ReadonlyArray<string>
    | ((call: { input: TInput; output: TOutput }) => ReadonlyArray<string>);
  /**
   * What the caller's UI should do after a successful call (open a record,
   * apply a filter): a list, or a function of the call's input and output.
   * Sent on `tool.end`; not shown to the model. For tools whose job is to
   * move the screen, so the engine keeps the view steady around writes: a
   * tool that declares this (and no `affects`) is not run in a step that
   * also calls a writing tool (one declaring `affects`, or needing
   * approval), nor later in that turn — the user should not be taken away
   * from a change they are looking at. A tool that declares both
   * `clientEffects` and `affects` runs, and its effects are not sent.
   */
  clientEffects?:
    | ReadonlyArray<ClientEffect>
    | ((call: { input: TInput; output: TOutput }) => ReadonlyArray<ClientEffect>);
  /**
   * Whether the engine may run this tool again for the same call after a
   * crash. A crash between starting a tool and recording its result leaves
   * the outcome unknown:
   *
   * - `true` — the engine re-runs the call with the same
   *   `ctx.toolCallId`. Set it for reads and for tools that dedupe on
   *   `ctx.toolCallId`.
   * - `false` / unset (default) — the engine does not re-run it; the model
   *   gets an error result saying the outcome is unknown and should be
   *   checked before retrying. Side-effecting tools that can't dedupe
   *   stay here, so a crash never repeats a payment or an email.
   */
  idempotent?: boolean;
  /**
   * Per-call time limit in ms. Overrides the agent's `toolTimeoutMs`.
   * On expiry `ctx.signal` aborts and the call fails with a timeout error
   * result. Unset: the agent's default (none unless configured).
   */
  timeoutMs?: number;
  toModelOutput?: (output: TOutput) => string;
  /**
   * Pictures and files the model sees with the result. Point at large ones
   * with a `blob` source: the result is stored with every step of the turn.
   */
  toModelMedia?: (output: TOutput) => ReadonlyArray<MediaPart>;
  /**
   * Set by `subAgentTool`: the agent engines run each call of this tool as
   * a journaled child workflow of the turn (see `SubAgentDelegation`) and
   * never call `execute`.
   */
  readonly delegation?: SubAgentDelegation;
  /**
   * Extract structured side-channel data from the tool's output to
   * persist on the result message's `metadata`. Unlike `toModelOutput`,
   * this is NOT shown to the LLM — it's for the trace / audit layers.
   * `callAgent` uses it to carry the sub-agent run's trace. Return
   * `undefined` to attach no metadata.
   */
  toResultMetadata?: (output: TOutput) => Readonly<Record<string, unknown>> | undefined;
  /**
   * Tool isolation kind — set by `createScopedTool` / `createElevatedTool`
   * factories. Undefined for tools built with the bare `tool()` factory
   * (no scope contract, ctx.scope is best-effort).
   *
   *   - "scoped"   — runtime guarantees a complete (namespaceId, resourceId)
   *                  scope is injected; tool body cannot forge or override
   *                  it. Use for any tool that reads/writes per-user state.
   *   - "elevated" — cross-scope tool (admin, billing, system). Requires
   *                  `ctx.audit()` to be called per invocation; missing
   *                  audit fails the call. Optionally gated by `requires`.
   */
  readonly kind?: "scoped" | "elevated";
  /**
   * For elevated tools: the agent capability needed to expose this tool.
   * `filterToolsByCapability` drops elevated tools whose `requires` is
   * not in the agent's `metadata.capabilities`.
   */
  readonly requires?: string;
  /**
   * Operator-toggleable flag. `enabled !== false` (default) means the
   * tool is wired and pickable by recipes. Setting `enabled: false`
   * keeps the source file (or in-process binding) intact while:
   *   - Hiding the tool from the agent's resolved tool list
   *   - Surfacing it in the catalog with a disabled badge
   *   - Treating recipe references as broken (reconciliation surfaces
   *     them in the orphans panel)
   *
   * Lets operators kill-switch a tool without code changes — useful
   * during incident response or when a tool's external dependency is
   * down and you want the agent to stop trying.
   */
  readonly enabled?: boolean;
  /**
   * Secret-store keys this tool needs to run — the `ref`s of every
   * non-optional entry in a `createScopedTool`/`createElevatedTool`
   * `secrets` config. Set by those factories; absent for bare `tool()`
   * tools and for scoped tools that declare no required secrets.
   * Surfaced in the catalog so operators can see a tool's secret
   * dependencies without reading its source.
   */
  readonly requiredSecrets?: ReadonlyArray<string>;
  /**
   * True when the tool declares any `secrets` refs (required or optional),
   * so it reads values from the secrets vault. Set by the scoped/elevated
   * factories. Captured trace content never records such a tool's results.
   */
  readonly usesSecrets?: boolean;
  /**
   * True when the tool declares a `memory` config (and so receives a
   * scope-bound `ctx.memory`). Set by the scoped/elevated factories.
   */
  readonly usesMemory?: boolean;
  /**
   * Set on tools backed by an MCP server (`createMcpTools`): the server
   * and the tool's original MCP name, which `name` sanitizes.
   */
  readonly mcp?: import("./mcp/types.ts").McpToolOrigin;
}

// ---- scoped + elevated tool factories ----------------------------------
//
// `tool()` is the bare factory: no scope contract, ctx is fully optional,
// the tool body is responsible for whatever scope handling it wants.
//
// `createScopedTool()` and `createElevatedTool()` add type-safe contracts
// on top — the user's `execute` callback receives a context with required
// fields (no optional chains), and the runtime guarantees those fields
// were sourced from the dispatching task's envelope. A tool body cannot
// forge or override its own scope; the factory's adapter wraps the user
// callback so only the runtime can supply the context.

/**
 * Scope-bound memory handle handed to a tool on `ctx.memory` when the
 * tool config declares `memory`. Every call is pre-bound to one scope
 * (namespace / resource / thread — chosen by the config) so the tool
 * body never names a key or risks crossing tenants.
 *
 * Surfaces the two durable `MemoryStore` tiers: `facts` (small plaintext
 * statements) and `episodes` (summarized events with salience/outcome).
 * The agent runtime's own scratchpad (thread working memory) is
 * deliberately not exposed — it's the loop's, not a tool's.
 */
export interface ScopedMemory {
  /**
   * Append a durable plaintext fact at the bound scope. Recorded with
   * `source: "model"` — a tool call is driven by model output.
   */
  recordFact(text: string): Promise<Fact>;
  /** All facts at the bound scope. */
  listFacts(): Promise<Fact[]>;
  /** Remove a fact by id. No-op if it doesn't exist. */
  deleteFact(factId: string): Promise<void>;
  /** Append a summarized episode at the bound scope. */
  recordEpisode(input: EpisodeInput): Promise<EpisodicRecord>;
  /** Episodes at the bound scope, newest/most-salient first per `params`. */
  listEpisodes(params?: EpisodeListParams): Promise<EpisodicRecord[]>;
  /** Remove an episode by id. No-op if it doesn't exist. */
  deleteEpisode(episodeId: string): Promise<void>;
}

/**
 * Per-call context for scoped tools. All identity fields are guaranteed
 * non-empty when this context is passed — runtime enforces it.
 *
 * `secrets` carries the resolved values for any refs declared on the
 * tool config — the factory wrapper resolves them via cascade
 * (resource → namespace → global) at execute time using the live
 * scope, so the user callback sees plaintext values keyed by the
 * declared name. Empty record when no secrets declared.
 *
 * `memory` is a scope-bound `ScopedMemory` handle — present iff the
 * tool config declares `memory`, absent otherwise. (Unlike `secrets`,
 * which has a natural empty value, a memory handle has no meaningful
 * "empty" form, so it's optional rather than always-present.)
 */
export interface ScopedToolContext {
  readonly namespaceId: string;
  readonly resourceId: string;
  readonly threadId?: string;
  readonly agentId?: string;
  readonly writer?: ToolWriter;
  readonly secrets: Readonly<Record<string, string>>;
  readonly memory?: ScopedMemory;
  /** See `ToolExecuteContext.toolCallId`. */
  readonly toolCallId?: string;
  /** See `ToolExecuteContext.signal`. */
  readonly signal?: AbortSignal;
}

/**
 * Per-call context for elevated tools. Extends `ScopedToolContext` with
 * a mandatory `audit` callback — the tool MUST call it at least once
 * per invocation. The factory tracks whether audit was called; if not,
 * the call resolves to an error result so the missing-audit case is
 * loud, not silent.
 */
export interface ElevatedToolContext extends ScopedToolContext {
  /**
   * Record the cross-scope action the tool is ABOUT to take. Call it, and
   * await it, before the side effect: it writes an `intent` record to the
   * audit log right away, so a crash mid-action still leaves a trace.
   * When the body returns or throws, the factory writes a `completed` /
   * `failed` record for every intent. A rejected write rejects here —
   * don't take the action. Missing audit fails the tool call.
   */
  audit(entry: {
    readonly action: string;
    readonly target?: string;
    readonly meta?: Readonly<Record<string, unknown>>;
  }): Promise<void>;
}

/**
 * Declarative secret-injection config for scoped/elevated tools.
 *
 *   secrets: {
 *     storage: secretsStorageInstance,
 *     refs: {
 *       slackToken: { ref: 'SLACK_BOT_TOKEN' },
 *       githubToken: { ref: 'GITHUB_TOKEN', required: false },
 *     },
 *   }
 *
 * At tool execute time the factory wrapper:
 *   1. Reads ctx.scope from the runtime
 *   2. Calls storage.resolve({ ns, res, key: ref }) for each declared
 *   3. Required + unresolved → throws with tool name + ref name
 *   4. Optional + unresolved → silently absent from ctx.secrets
 *   5. Builds ctx.secrets = { name: resolvedValue, ... }
 *   6. Calls user's execute with the populated ctx
 *
 * Storage is captured at construction time (closure), not threaded
 * through ToolExecuteContext at runtime. Hosts that need per-call
 * storage swap should construct multiple tool variants — uncommon
 * enough that the simpler closure pattern is the right default.
 */
export interface ScopedToolSecretsConfig {
  /** SecretsStorage instance the host wires in at construction time. */
  readonly storage: import("./secrets/types.ts").SecretsStorage;
  /** Map: ctx.secrets.<name> → SecretsStorage key + required-ness. */
  readonly refs: Readonly<Record<string, { readonly ref: string; readonly required?: boolean }>>;
}

/**
 * Declarative scoped-memory config for scoped/elevated tools.
 *
 *   memory: {
 *     store: memoryStoreInstance,
 *     scope: 'resource',   // default — see below
 *   }
 *
 * When set, the factory wrapper builds a `ScopedMemory` adapter
 * pre-bound to the live caller scope and hands it to the tool body as
 * `ctx.memory`. Like `secrets.storage`, the `MemoryStore` is captured
 * at construction time (closure), not threaded through the runtime.
 *
 * `scope` selects which memory tier the handle binds to:
 *   - `'resource'` (default) — per-user memory; the common case
 *   - `'namespace'`          — per-tenant memory, shared across users
 *   - `'thread'`             — per-conversation memory; requires a
 *                              `threadId` at call time, else the call
 *                              throws (same loud-failure contract as a
 *                              missing required secret)
 */
export interface ScopedToolMemoryConfig {
  /** MemoryStore instance the host wires in at construction time. */
  readonly store: MemoryStore;
  /** Which memory tier `ctx.memory` binds to. Default `'resource'`. */
  readonly scope?: "namespace" | "resource" | "thread";
}

/**
 * Configuration for `createScopedTool`. Same shape as `AgentTool` minus
 * the kind/requires markers (factory sets them) and with a typed
 * `execute` signature requiring a complete `ScopedToolContext`.
 */
export interface ScopedToolConfig<TInput, TOutput> {
  name: string;
  description: string;
  usage?: string;
  examples?: Array<{ input: TInput; output: string }>;
  parameters: z.ZodType<TInput>;
  /** Raw JSON Schema advertised to the LLM; see `AgentTool.jsonSchema`. */
  jsonSchema?: Readonly<Record<string, unknown>>;
  requireApproval?: ApprovalRequirement<TInput>;
  toModelOutput?: (output: TOutput) => string;
  /**
   * Optional declarative secret injection. When set, the factory
   * wrapper resolves each declared ref at execute time via
   * SecretsStorage cascade and exposes the values on ctx.secrets.
   * Without it, ctx.secrets is an empty record.
   */
  secrets?: ScopedToolSecretsConfig;
  /**
   * Optional declarative scoped-memory injection. When set, the factory
   * wrapper builds a scope-bound `ScopedMemory` adapter and exposes it
   * on ctx.memory. Without it, ctx.memory is undefined.
   */
  memory?: ScopedToolMemoryConfig;
  execute: (input: TInput, ctx: ScopedToolContext) => Promise<TOutput>;
}

/**
 * Configuration for `createElevatedTool`. Like `ScopedToolConfig`, plus
 * an optional `requires` capability marker and an `execute` callback
 * that receives `ElevatedToolContext`.
 */
export interface ElevatedToolConfig<TInput, TOutput> extends Omit<
  ScopedToolConfig<TInput, TOutput>,
  "execute"
> {
  /**
   * Capability required on the agent template's `metadata.capabilities`
   * for this tool to be exposed to the LLM. When omitted, the tool
   * needs the implicit `"elevated"` capability instead. `buildTools`
   * enforces this via `filterToolsByCapability` — a tool whose
   * capability isn't granted is filtered out of the LLM's tool list
   * (the runtime audit/scope guard is a separate, always-on check).
   */
  readonly requires?: string;
  execute: (input: TInput, ctx: ElevatedToolContext) => Promise<TOutput>;
}

/**
 * Build a scoped tool — the runtime guarantees `ctx.namespaceId` and
 * `ctx.resourceId` are non-empty when `execute` runs. If the runtime
 * dispatches without a complete scope, the call fails before reaching
 * the user callback.
 */
export function createScopedTool<TInput, TOutput>(
  config: ScopedToolConfig<TInput, TOutput>,
): AgentTool<TInput, TOutput> {
  const { execute: userExecute, secrets: secretsConfig, memory: memoryConfig, ...rest } = config;
  const requiredSecrets = requiredSecretRefs(secretsConfig);
  return {
    ...rest,
    kind: "scoped",
    ...(requiredSecrets.length > 0 && { requiredSecrets }),
    ...(secretsConfig !== undefined &&
      Object.keys(secretsConfig.refs).length > 0 && {
        usesSecrets: true,
      }),
    ...(memoryConfig !== undefined && { usesMemory: true }),
    execute: async (input: TInput, ctx?: ToolExecuteContext): Promise<TOutput> => {
      const scoped = await scopedContextFrom(ctx, config.name, secretsConfig, memoryConfig);
      if (!scoped) {
        throw new Error(
          `Scoped tool '${config.name}' invoked without complete (namespaceId, resourceId) scope. ` +
            "This indicates a runtime bug — scoped tools must only be dispatched through " +
            "agentAction / LocalAgent with a populated ToolScope.",
        );
      }
      return userExecute(input, scoped);
    },
  };
}

/**
 * Build an elevated tool — same scope guarantees as `createScopedTool`,
 * plus the user's `execute` callback receives an `audit()` callable.
 * The audit hook MUST be invoked at least once per call; if `execute`
 * returns without calling audit, the factory throws so the missing-audit
 * case surfaces as a tool error (not a silent gap in the audit log).
 */
export function createElevatedTool<TInput, TOutput>(
  config: ElevatedToolConfig<TInput, TOutput>,
): AgentTool<TInput, TOutput> {
  const {
    execute: userExecute,
    requires,
    secrets: secretsConfig,
    memory: memoryConfig,
    ...rest
  } = config;
  const requiredSecrets = requiredSecretRefs(secretsConfig);
  return {
    ...rest,
    kind: "elevated",
    ...(requires !== undefined && { requires }),
    ...(requiredSecrets.length > 0 && { requiredSecrets }),
    ...(secretsConfig !== undefined &&
      Object.keys(secretsConfig.refs).length > 0 && {
        usesSecrets: true,
      }),
    ...(memoryConfig !== undefined && { usesMemory: true }),
    execute: async (input: TInput, ctx?: ToolExecuteContext): Promise<TOutput> => {
      const scoped = await scopedContextFrom(ctx, config.name, secretsConfig, memoryConfig);
      if (!scoped) {
        throw new Error(
          `Elevated tool '${config.name}' invoked without complete (namespaceId, resourceId) scope.`,
        );
      }
      // Intent records are written as `ctx.audit()` is called — before the
      // side effect — and each gets an outcome record once the body
      // settles. A logger rejection fails the call: an unrecorded
      // cross-scope action is a compliance gap, not a silent skip. No-op
      // when no logger is wired (audit is still enforced below).
      const toolAuditLogger = ctx?.toolAuditLogger;
      const intents: ToolAuditEntry[] = [];
      const intentWrites: Promise<void>[] = [];
      const audit: ElevatedToolContext["audit"] = (entry) => {
        const intent: ToolAuditEntry = {
          namespaceId: scoped.namespaceId,
          resourceId: scoped.resourceId,
          ...(scoped.agentId !== undefined && { agentId: scoped.agentId }),
          ...(ctx?.scope?.securityContext !== undefined && {
            securityContext: ctx.scope.securityContext,
          }),
          toolName: config.name,
          ...(ctx?.toolCallId !== undefined && { toolCallId: ctx.toolCallId }),
          action: entry.action,
          ...(entry.target !== undefined && { target: entry.target }),
          ...(entry.meta !== undefined && { meta: entry.meta }),
          phase: "intent",
        };
        intents.push(intent);
        const write = toolAuditLogger ? toolAuditLogger.record(intent) : Promise.resolve();
        // Tracked so an un-awaited audit() still fails the call below
        // instead of surfacing as an unhandled rejection.
        intentWrites.push(write);
        write.catch(() => {});
        return write;
      };
      const elevated: ElevatedToolContext = { ...scoped, audit };
      let output: TOutput;
      try {
        output = await userExecute(input, elevated);
      } catch (err) {
        await Promise.allSettled(intentWrites);
        await recordOutcomes({
          logger: toolAuditLogger,
          intents,
          phase: "failed",
          error: err instanceof Error ? err.message : String(err),
        });
        throw err;
      }
      await Promise.all(intentWrites);
      if (intents.length === 0) {
        throw new Error(
          `Elevated tool '${config.name}' completed without calling ctx.audit(). ` +
            "Every elevated invocation must record an audit entry.",
        );
      }
      await recordOutcomes({ logger: toolAuditLogger, intents, phase: "completed" });
      return output;
    },
  };
}

/** Write one outcome record per intent, in order. */
async function recordOutcomes(params: {
  logger: ToolAuditLogger | undefined;
  intents: ReadonlyArray<ToolAuditEntry>;
  phase: "completed" | "failed";
  error?: string;
}): Promise<void> {
  const { logger } = params;
  if (!logger) return;
  for (const intent of params.intents) {
    await logger.record({
      ...intent,
      phase: params.phase,
      ...(params.error !== undefined && { error: params.error }),
    });
  }
}

async function scopedContextFrom(
  ctx: ToolExecuteContext | undefined,
  toolName: string,
  secretsConfig: ScopedToolSecretsConfig | undefined,
  memoryConfig: ScopedToolMemoryConfig | undefined,
): Promise<ScopedToolContext | null> {
  const scope = ctx?.scope;
  if (!scope) return null;
  if (typeof scope.namespaceId !== "string" || scope.namespaceId.length === 0) return null;
  if (typeof scope.resourceId !== "string" || scope.resourceId.length === 0) return null;

  const secrets = await resolveDeclaredSecrets(toolName, secretsConfig, {
    namespaceId: scope.namespaceId,
    resourceId: scope.resourceId,
  });

  const memory = memoryConfig
    ? buildScopedMemory(toolName, memoryConfig, {
        namespaceId: scope.namespaceId,
        resourceId: scope.resourceId,
        ...(scope.threadId !== undefined && { threadId: scope.threadId }),
      })
    : undefined;

  return {
    namespaceId: scope.namespaceId,
    resourceId: scope.resourceId,
    ...(scope.threadId !== undefined && { threadId: scope.threadId }),
    ...(scope.agentId !== undefined && { agentId: scope.agentId }),
    ...(ctx?.writer !== undefined && { writer: ctx.writer }),
    ...(ctx?.toolCallId !== undefined && { toolCallId: ctx.toolCallId }),
    ...(ctx?.signal !== undefined && { signal: ctx.signal }),
    secrets,
    ...(memory !== undefined && { memory }),
  };
}

/**
 * Builds a `ScopedMemory` adapter pre-bound to the live caller scope.
 * `scope` (default `'resource'`) picks the `MemoryStore` tier; the six
 * methods are thin pass-throughs that supply the bound key so the tool
 * body can neither name a key nor cross tenants. Thread scope without
 * a `threadId` throws — the same loud-failure contract as a missing
 * required secret.
 */
function buildScopedMemory(
  toolName: string,
  config: ScopedToolMemoryConfig,
  scope: { namespaceId: string; resourceId: string; threadId?: string },
): ScopedMemory {
  const store = config.store;
  const tier = config.scope ?? "resource";

  if (tier === "namespace") {
    const ns = scope.namespaceId;
    return {
      recordFact: (text) => store.appendNamespaceFact(ns, { text, source: "model" }),
      listFacts: () => store.listNamespaceFacts(ns),
      deleteFact: (id) => store.deleteNamespaceFact(ns, id),
      recordEpisode: (input) => store.appendNamespaceEpisode(ns, input),
      listEpisodes: (params) => store.listNamespaceEpisodes(ns, params),
      deleteEpisode: (id) => store.deleteNamespaceEpisode(ns, id),
    };
  }

  if (tier === "resource") {
    const key: ScopedKey = { namespaceId: scope.namespaceId, resourceId: scope.resourceId };
    return {
      recordFact: (text) => store.appendResourceFact(key, { text, source: "model" }),
      listFacts: () => store.listResourceFacts(key),
      deleteFact: (id) => store.deleteResourceFact(key, id),
      recordEpisode: (input) => store.appendResourceEpisode(key, input),
      listEpisodes: (params) => store.listResourceEpisodes(key, params),
      deleteEpisode: (id) => store.deleteResourceEpisode(key, id),
    };
  }

  // tier === "thread"
  if (typeof scope.threadId !== "string" || scope.threadId.length === 0) {
    throw new Error(
      `Tool '${toolName}' declares thread-scoped memory but was invoked without a threadId. ` +
        "Thread-scoped memory requires the call to run inside a thread — use scope " +
        "'resource' or 'namespace' for tools that can run outside one.",
    );
  }
  const key: ThreadKey = {
    namespaceId: scope.namespaceId,
    resourceId: scope.resourceId,
    threadId: scope.threadId,
  };
  return {
    recordFact: (text) => store.appendThreadFact(key, { text, source: "model" }),
    listFacts: () => store.listThreadFacts(key),
    deleteFact: (id) => store.deleteThreadFact(key, id),
    recordEpisode: (input) => store.appendThreadEpisode(key, input),
    listEpisodes: (params) => store.listThreadEpisodes(key, params),
    deleteEpisode: (id) => store.deleteThreadEpisode(key, id),
  };
}

/**
 * The SecretsStorage keys a tool must have to run — the `ref` of every
 * non-optional entry in its `secrets` config. Drives the catalog's
 * `requiredSecrets`. Optional refs (`required: false`) are excluded:
 * the tool runs without them.
 */
function requiredSecretRefs(secretsConfig: ScopedToolSecretsConfig | undefined): string[] {
  if (!secretsConfig) return [];
  return Object.values(secretsConfig.refs)
    .filter((decl) => decl.required !== false)
    .map((decl) => decl.ref);
}

/**
 * Walks the declared `secrets.refs` and resolves each via cascade. The
 * cascade walk is `secrets.storage.resolve({ ns, res, key })`. Required
 * refs that don't resolve throw with a clear "tool X needs secret Y at
 * any of resource/namespace/global" message; optional refs are silently
 * absent from the result. Returns an empty record when no secrets
 * declared.
 */
async function resolveDeclaredSecrets(
  toolName: string,
  secretsConfig: ScopedToolSecretsConfig | undefined,
  scope: { namespaceId: string; resourceId: string },
): Promise<Readonly<Record<string, string>>> {
  if (!secretsConfig) return {};
  const out: Record<string, string> = {};
  for (const [name, decl] of Object.entries(secretsConfig.refs)) {
    const resolved = await secretsConfig.storage.resolve({
      namespaceId: scope.namespaceId,
      resourceId: scope.resourceId,
      key: decl.ref,
    });
    if (resolved) {
      out[name] = resolved.value;
      continue;
    }
    const required = decl.required !== false; // default true
    if (required) {
      throw new Error(
        `Tool '${toolName}' requires secret '${decl.ref}' (mapped as ctx.secrets.${name}) ` +
          `at scope (namespace=${scope.namespaceId}, resource=${scope.resourceId}). ` +
          "Secret not found at any cascade tier (resource → namespace → global). " +
          "Set the secret via /api/secrets or mark this ref as `required: false`.",
      );
    }
  }
  return out;
}

type ToolOptions = Pick<AgentTool<any>, "idempotent" | "timeoutMs"> & {
  readonly requireApproval?: boolean;
};

/** A reusable tool preset with a known input type. */
export interface ToolDefinitionBuilder<TInput> {
  /** Return a new preset. Only mark a tool idempotent if replaying its call is safe. */
  configure(options: ToolOptions): ToolDefinitionBuilder<TInput>;
  execute<TOutput>(
    callback: (input: TInput, ctx?: ToolExecuteContext) => TOutput | Promise<TOutput>,
  ): AgentTool<TInput, TOutput>;
}

export interface NamedToolBuilder {
  description(description: string): DescribedToolBuilder;
}

export interface DescribedToolBuilder extends ToolDefinitionBuilder<Record<string, never>> {
  /** Omit this step for tools that take no arguments. */
  input<TInput>(schema: z.ZodType<TInput>): ToolDefinitionBuilder<TInput>;
}

/**
 * Identity helper that infers `TInput` and `TOutput` from the Zod `parameters`
 * schema and the `execute` return type, giving full type-safety on the callback.
 *
 * @example
 * ```ts
 * const myTool = tool({
 *   name: "add",
 *   description: "Add two numbers.",
 *   parameters: z.object({ a: z.number(), b: z.number() }),
 *   execute: async ({ a, b }) => a + b,
 * });
 * ```
 */
export function tool<TInput, TOutput, Name extends string>(
  config: AgentTool<TInput, TOutput> & { name: Name },
): AgentTool<TInput, TOutput> & { name: Name };
/** Start an immutable tool definition. The input schema types the execute callback. */
export function tool(name: string): NamedToolBuilder;
/** Keep explicit type arguments and ReturnType<typeof tool> on the object form. */
export function tool<TInput, TOutput>(
  config: AgentTool<TInput, TOutput>,
): AgentTool<TInput, TOutput>;
export function tool<TInput, TOutput>(
  configOrName: AgentTool<TInput, TOutput> | string,
): AgentTool<TInput, TOutput> | NamedToolBuilder {
  if (typeof configOrName !== "string") return configOrName;
  const name = configOrName;
  if (name.trim().length === 0)
    throw new ProminConfigurationError("invalid_name", "Tool name must not be blank.");
  return {
    description(description) {
      const empty = () =>
        makeToolDefinitionBuilder({ name, description, parameters: z.object({}) });
      return {
        configure: (options) => empty().configure(options),
        input(parameters) {
          return makeToolDefinitionBuilder({ name, description, parameters });
        },
        execute(callback) {
          return empty().execute(callback);
        },
      };
    },
  };
}

function makeToolDefinitionBuilder<TInput>(definition: {
  name: string;
  description: string;
  parameters: z.ZodType<TInput>;
  options?: ToolOptions;
}): ToolDefinitionBuilder<TInput> {
  const { name, description, parameters, options = {} } = definition;
  return {
    configure({ requireApproval, idempotent, timeoutMs }) {
      return makeToolDefinitionBuilder({
        ...definition,
        options: {
          ...options,
          ...(requireApproval !== undefined && { requireApproval }),
          ...(idempotent !== undefined && { idempotent }),
          ...(timeoutMs !== undefined && { timeoutMs }),
        },
      });
    },
    execute(callback) {
      return {
        name,
        description,
        parameters,
        ...options,
        execute: async (input, ctx) => callback(input, ctx),
      };
    },
  };
}

export interface ApprovalDecision {
  approved: boolean;
  reason?: string;
  /** Legacy display/audit id retained for signal compatibility. */
  by?: string;
  /** Collision-safe identity of the authenticated approver. */
  byPrincipal?: RunPrincipalRef;
}

/**
 * What a policy says about one tool call: run it without asking, ask a
 * person first, or refuse it with a reason the model reads.
 */
export type ToolVerdict = "run" | "ask" | { readonly deny: string };

/**
 * Rules of the host about tool calls, on top of what each tool asks for
 * itself: who may use what, in which thread, with which input. `undefined`
 * leaves the call to the tool's own `requireApproval`. `"run"` cannot lift
 * the approval of an elevated tool. A throw refuses the call.
 */
export type ToolPolicy = (params: {
  readonly call: { readonly id: string; readonly name: string; readonly input: unknown };
  readonly tool: AgentTool<any, any> | undefined;
  readonly scope: ToolScope | undefined;
}) => ToolVerdict | undefined | Promise<ToolVerdict | undefined>;

export type AutoApprove =
  | boolean
  | string[]
  | ((call: { id: string; name: string; input: unknown }, tool: AgentTool<any, any>) => boolean);

export function shouldAutoApprove(
  policy: AutoApprove | undefined,
  call: { id: string; name: string; input: unknown },
  toolDef: AgentTool<any, any>,
): boolean {
  if (policy === undefined || policy === false) return false;
  if (policy === true) return true;
  if (Array.isArray(policy)) return policy.includes(call.name);
  return policy(call, toolDef);
}

/** Capability an elevated tool needs when it declares no explicit `requires`. */
export const IMPLICIT_ELEVATED_CAPABILITY = "elevated";

/**
 * Drop elevated tools the agent lacks the capability for. An elevated
 * tool is exposed only when the agent's `capabilities` grant the one it
 * needs: its own `requires` when set, otherwise the implicit
 * `"elevated"` capability. Fail closed — the default recipe has no
 * capabilities, so no elevated tool leaks its existence (name +
 * description) into the LLM's tool list; an agent opts in by listing a
 * bespoke capability or `"elevated"` for general elevated tooling.
 *
 * Scoped and bare (`tool()`) tools always pass — capability gating is an
 * elevated-tool concern only.
 */
export function filterToolsByCapability(
  tools: Record<string, AgentTool<any, any>>,
  capabilities: ReadonlyArray<string>,
): Record<string, AgentTool<any, any>> {
  const out: Record<string, AgentTool<any, any>> = {};
  for (const [name, t] of Object.entries(tools)) {
    if (t.kind === "elevated") {
      const required = t.requires ?? IMPLICIT_ELEVATED_CAPABILITY;
      if (!capabilities.includes(required)) continue;
    }
    out[name] = t;
  }
  return out;
}
