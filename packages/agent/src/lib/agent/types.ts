// ---------------------------------------------------------------------------
// Universal `Agent` interface — the contract every backend implements.
//
// Backends (each will live in its own file):
//   - `LocalAgent`   wraps `@promin/agent` agentAction
//   - `ACPAgent`     wraps any ACP-speaking process (Claude Code, Codex,
//                    OpenCode, OpenClaw)
//   - `MastraAgent`  wraps `@mastra/core` Agent
//   - `HTTPAgent`    proxies a remote `Agent` over HTTP
//
// Three call shapes:
//   - `invoke(input)`  — one-shot, stateless. Awaits completion, returns the
//                        result object with already-resolved promises.
//   - `stream(input)`  — one-shot, streaming. Returns synchronously with live
//                        textStream / fullStream and deferred promises.
//   - `thread(id, opts)` — get-or-create a persistent thread. All subsequent
//                          send / stream calls on the thread are bound to it
//                          and (when wired) persist via `MemoryStore`.
//
// `AgentRunOutput` carries the rich result surface (Mastra-style): both a
// streaming view (`textStream`, `fullStream`) and a "fully resolved"
// view (`text`, `toolCalls`, `steps`, `usage`, `finishReason`) as
// promises that resolve at run completion.
// ---------------------------------------------------------------------------

import type { Message, ToolCall } from "../message.ts";
import type { MessageContent } from "../content-part.ts";
import type {
  PendingApproval,
  PendingApprovalBoundary,
} from "../approvals/pending-approval-store.ts";
import type { ApprovalDecision, ClientEffect } from "../tool.ts";
import type { CompactThreadOptions, DistillThreadOptions } from "../memory/consolidator.ts";
import type { EpisodicRecord } from "../memory/types.ts";
import type { TurnFence } from "../lease/agent-turn-gate.ts";
import type { RunSecurityContext } from "@promin/workflow";
import type {
  GuardrailErrorMode,
  GuardrailObservationAction,
  GuardrailStage,
  SafeGuardrailMetadata,
} from "../guardrails/types.ts";

/** Streaming + resolved view of one agent run. */
export interface AgentRunOutput<Output = unknown> {
  /** Text deltas as they stream in. Empty stream when called from `invoke`. */
  readonly textStream: AsyncIterable<string>;
  /** Fully typed event stream — text deltas, tool starts/ends, lifecycle. */
  readonly fullStream: AsyncIterable<AgentEvent>;
  /** Final answer text. Resolves when the run completes. */
  readonly text: Promise<string>;
  /** Structured output when the agent has an `outputSchema`. */
  readonly output: Promise<Output | undefined>;
  /** Tool calls emitted across the run, in order. */
  readonly toolCalls: Promise<ToolCall[]>;
  /** Tool results, paired with the originating call by `toolCallId`. */
  readonly toolResults: Promise<ToolResult[]>;
  /** Per-step records. */
  readonly steps: Promise<Step[]>;
  /** Token + cost accounting. */
  readonly usage: Promise<UsageStats>;
  /** Why the run ended. */
  readonly finishReason: Promise<FinishReason>;
  /**
   * The run's working conversation (seed plus steps), in order. A long
   * turn of an agent with in-turn `compaction` has its older steps folded
   * into a summary here; `toolCalls` / `toolResults` and the persisted
   * thread transcript have them all.
   */
  readonly messages: Promise<Message[]>;
  /** Best-effort cancel. May not interrupt the underlying provider mid-stream. */
  cancel(): Promise<void>;
}

/** Single agent step — one `llm` call, one `tool` invocation, etc. */
export type Step =
  | { readonly type: "llm"; readonly index: number; readonly durationMs: number }
  | {
      readonly type: "tool";
      readonly index: number;
      readonly name: string;
      readonly toolCallId: string;
      readonly input: unknown;
      readonly output?: unknown;
      readonly failed: boolean;
      readonly durationMs: number;
    };

export interface ToolResult {
  readonly toolCallId: string;
  readonly name: string;
  readonly content: string;
  readonly failed: boolean;
  /** Resources the call changed (`AgentTool.affects`), when it declares any. */
  readonly affects?: ReadonlyArray<string>;
  /** What the caller's UI should do (`AgentTool.clientEffects`), when the tool declares any. */
  readonly effects?: ReadonlyArray<ClientEffect>;
}

export interface UsageStats {
  readonly inputTokens: number;
  readonly outputTokens: number;
  /**
   * Tokens served from the provider's prompt cache. Populated when the
   * underlying LLMProvider reports it (the Anthropic adapter does;
   * other adapters fall back to undefined / 0). Useful as observability:
   * a non-zero value means the system + tool prefix from a previous
   * turn was still warm.
   */
  readonly cacheReadTokens?: number;
  /**
   * Tokens written into the provider's prompt cache on this turn — i.e.
   * the cache miss prefix the provider just stored for next time.
   */
  readonly cacheWriteTokens?: number;
}

export type FinishReason =
  | "stop"
  | "tool_use"
  | "length"
  | "max_steps"
  | "budget_exceeded"
  | "output_invalid"
  | "stalled"
  | "cancelled"
  | "error";

/**
 * Streamed events. Discriminated union mirroring the runtime's session
 * event bus. Backends MAY emit a subset; consumers MUST tolerate unknown
 * `type` values by ignoring them (forward-compat).
 */
export type AgentEvent =
  | { readonly type: "text-delta"; readonly delta: string }
  | {
      readonly type: "guardrail-checked";
      readonly guardrailId: string;
      readonly stage: GuardrailStage;
      readonly action: GuardrailObservationAction;
      readonly startedAt: number;
      readonly durationMs: number;
      readonly reason?: string;
      readonly metadata: SafeGuardrailMetadata;
      readonly errorMode?: GuardrailErrorMode;
    }
  | { readonly type: "tool-call"; readonly call: ToolCall }
  | { readonly type: "tool-result"; readonly result: ToolResult }
  | {
      readonly type: "approval-requested";
      readonly toolCallId: string;
      readonly toolName: string;
      /** The tool call's input, so an approval UI can show what will run. */
      readonly input: unknown;
    }
  | {
      /** A context-mode retriever failed; the turn runs without its results. */
      readonly type: "retriever-failed";
      readonly bindingId: string;
      readonly error: string;
      readonly timedOut: boolean;
    }
  | { readonly type: "step-start"; readonly step: Step }
  | { readonly type: "step-end"; readonly step: Step }
  | { readonly type: "finish"; readonly reason: FinishReason; readonly usage: UsageStats }
  | { readonly type: "data"; readonly payload: unknown }
  | { readonly type: "error"; readonly error: { readonly message: string } };

/** Per-call options. Identical for `invoke` / `stream` / thread `send` / `stream`. */
export interface AgentInvokeOpts {
  /** Abort signal — cancels the run when the underlying runtime supports it. */
  readonly signal?: AbortSignal;
  /** Override `resourceId` for this call (rare; usually bound at thread create). */
  readonly resourceId?: string;
  /** Override `namespaceId` for this call (rare; usually bound at agent construct). */
  readonly namespaceId?: string;
  /** Free-form metadata that adapters may surface back on events. */
  readonly metadata?: Readonly<Record<string, unknown>>;
  /**
   * Durable metadata stamped on the run itself. Infrastructure callers use
   * this to identify how an interrupted run may be recovered safely.
   */
  readonly runMetadata?: Readonly<Record<string, unknown>>;
  /** Durable initiating identity for unattended one-shot runs. */
  readonly securityContext?: RunSecurityContext;
  /**
   * Deterministic identity for this run. Backends map this to their own
   * primitive (durable agents → workflow id; remote agents → forwarded as
   * a hint). Pass when the caller already owns a stable id for the run —
   * e.g. a schedule tick uses `scheduleTickRunId(scheduleId, tickNumber)`
   * so a duplicate fire lands on the same row instead of creating a new
   * one. Omitted: backend generates a fresh id.
   */
  readonly runId?: string;
  /**
   * Idempotency key of a thread turn (`send` / `stream`), e.g. a client's
   * `Idempotency-Key`. A turn sent again with the same key on the same
   * thread is the same turn: durable backends answer it from the first
   * attempt (or continue that attempt) instead of running it twice. Scoped
   * to the thread, so clients can't collide across threads or tenants.
   * Ignored when `runId` is set. Omitted: every send is a new turn.
   */
  readonly turnKey?: string;
  /**
   * Thread turns only: the turn lease the caller holds the thread under
   * (`AgentTurnGate.hold`). When its signal aborts — the lease was lost —
   * the turn is cancelled and writes nothing more to the thread; its
   * epoch, when present, rides on the turn's transcript writes so the
   * memory store refuses them after a newer lease has written.
   */
  readonly fence?: TurnFence;
  /**
   * One-shot `invoke` / `stream` only: decides the turn's tool approvals
   * instead of suspending on them (e.g. refuse every approval-gated call
   * where nobody is there to decide). Thread sends ignore it.
   */
  readonly onApprovalRequired?: (call: ToolCall) => Promise<ApprovalDecision>;
  /**
   * One-shot `invoke` / `stream` only: the tools the turn may use, by name.
   * Others are left out of the turn (a call to one answers as an unknown
   * tool). Omitted: every tool of the agent.
   */
  readonly allowedTools?: ReadonlyArray<string>;
}

/**
 * Resume-only options. Gateways pass the immutable approval boundary they
 * authorized so a backend cannot decide a replacement that arrived later.
 */
export interface ApprovalResumeOpts extends AgentInvokeOpts {
  readonly expectedApproval?: PendingApprovalBoundary;
}

/**
 * Thread-metadata key holding the id of the agent that owns the thread.
 * `LocalAgent` stamps it on every thread it creates (from
 * `LocalAgentConfig.agentId`) and keeps it across `setMetadata`, so a
 * gateway that lists or opens threads by agent reaches every thread the
 * agent created — through the gateway, programmatically or from a
 * scheduled dispatch.
 */
export const THREAD_AGENT_METADATA_KEY = "agentId";

/** Set on a forked thread while its copy runs; a thread still carrying it is incomplete and hidden. */
export const FORK_IN_PROGRESS_METADATA_KEY = "forkInProgress";

export interface ThreadOptions {
  /** User / persona key — wires to `MemoryStore` resource layer. */
  readonly resourceId?: string;
  /** Tenant key — wires to `MemoryStore` namespace layer. Defaults to the agent's bound namespace. */
  readonly namespaceId?: string;
  /** Durable initiating identity for newly-created turns on this thread. */
  readonly securityContext?: RunSecurityContext;
  /** Default `true`. When `false`, refuses to create a thread that doesn't exist. */
  readonly createIfMissing?: boolean;
  /**
   * Free-form thread metadata persisted with the thread row when it is
   * created. The agent's own `THREAD_AGENT_METADATA_KEY` stamp wins over
   * one passed here.
   */
  readonly metadata?: Readonly<Record<string, unknown>>;
}

export interface ListThreadsParams {
  readonly resourceId?: string;
  readonly metadataFilter?: Readonly<Record<string, unknown>>;
  /** Case-insensitive substring match on thread id. Pushed to storage. */
  readonly q?: string;
  readonly limit?: number;
  readonly cursor?: string;
  readonly order?: "lastActiveDesc" | "createdAsc" | "createdDesc";
  /** See `ListThreadsParams` in memory/types. Default: hide archived. */
  readonly archived?: boolean;
}

export interface ThreadSummary {
  readonly id: string;
  readonly resourceId: string | null;
  /**
   * Display title (typed first-class field). Optional; UIs fall back to
   * `id` when null.
   */
  readonly title: string | null;
  readonly metadata: Readonly<Record<string, unknown>>;
  /** Unix ms timestamp when the thread was archived. Null means active. */
  readonly archivedAt: number | null;
  readonly messageCount: number;
  readonly lastActiveAt: number;
  readonly createdAt: number;
}

export interface MessageRange {
  readonly fromSeq?: number;
  readonly toSeq?: number;
  readonly limit?: number;
  readonly order?: "asc" | "desc";
}

/**
 * One agent — invoke, stream, or operate on a persistent thread.
 *
 * `Input` is the model-facing input shape (often `{ task: string }`);
 * `Output` is the structured output type (often `unknown` when no
 * `outputSchema` is configured). Backends without per-call structured
 * output use `Output = unknown`.
 */
export interface Agent<Input = AgentInput, Output = unknown> {
  /** One-shot, stateless. Awaits completion. */
  invoke(input: Input, opts?: AgentInvokeOpts): Promise<AgentRunOutput<Output>>;
  /** One-shot, streaming. Returns immediately. */
  stream(input: Input, opts?: AgentInvokeOpts): AgentRunOutput<Output>;
  /** Get or create a persistent thread. */
  thread(threadId: string, opts?: ThreadOptions): Promise<AgentThread<Input, Output>>;
  /** Fork a persisted thread at a message sequence; local backends support this when memory is configured. */
  forkThread?(
    parentThreadId: string,
    newThreadId: string,
    opts?: { readonly atSeq?: number; readonly namespaceId?: string; readonly resourceId?: string },
  ): Promise<AgentThread<Input, Output>>;
  /** List threads visible to this agent (optionally filtered by resource). */
  listThreads(params?: ListThreadsParams): Promise<ThreadSummary[]>;
  /**
   * Roll up the oldest portion of a thread into a `ThreadEpisode`,
   * freeing message budget while keeping the gist queryable. Backends
   * without a consolidator should throw a clear error.
   */
  compactThread(threadId: string, opts?: CompactThreadOptions): Promise<EpisodicRecord>;
  /**
   * Distill a thread into a single `ResourceEpisode` so future threads
   * under the same `(namespaceId, resourceId)` pick up the gist via
   * `resolveContext`'s episode-injection budget. Backends without a
   * consolidator should throw a clear error.
   */
  distillThread(threadId: string, opts?: DistillThreadOptions): Promise<EpisodicRecord>;
  /**
   * Return a tenant-bound view of this agent. Multi-tenant gateways call
   * this per request: `agent.withScope({ namespaceId, resourceId }).invoke(...)`.
   * The original agent is not mutated. Backends without persistent state
   * may return `this` unchanged.
   */
  withScope(scope: AgentScope): Agent<Input, Output>;
}

/** Re-exported here so callers that depend on `Agent` get the option types alongside. */
export type {
  CompactThreadOptions,
  DistillThreadOptions,
  Consolidator,
} from "../memory/consolidator.ts";
export type { EpisodicRecord } from "../memory/types.ts";

/** Tenant binding for `Agent.withScope()`. */
export interface AgentScope {
  readonly namespaceId?: string;
  readonly resourceId?: string;
  /**
   * Owner of `resourceId`, when the caller resolved the resource from an
   * agent instance of that owner. Set it from the authorized caller, never
   * by parsing a resource id: peer delegation (`callAgent`) runs the
   * callee under this owner's instance of the callee. Backends without
   * peer delegation ignore it.
   */
  readonly ownerId?: string;
}

/**
 * What kicked off this turn. The agent loop prefixes the user message
 * with a structured framing line so the model can adjust tone (a
 * scheduled trigger isn't a live user typing) without callers having
 * to mangle the task string themselves. Defaults to a plain user turn
 * when omitted.
 *
 * Producers (durable scheduler, webhook ingress, peer-agent delegation)
 * pass `source` instead of pre-pending text into `task`. The framing
 * stays the loop's responsibility, so changes to the wording are one
 * edit, not N caller updates.
 */
export type AgentInputSource =
  | { readonly kind: "user" }
  | {
      readonly kind: "scheduled";
      /** When the scheduler tick fired. */
      readonly firedAt: Date;
      /** Optional schedule id — useful for log correlation. */
      readonly scheduleId?: string;
    }
  | {
      readonly kind: "webhook";
      /** When the webhook hit the gateway. */
      readonly receivedAt: Date;
      /** Optional source label — `"github"`, `"stripe"`, … */
      readonly origin?: string;
    }
  | {
      readonly kind: "agent";
      /** Recipe id of the agent that delegated this task. */
      readonly callerAgentId: string;
    };

/** Default model-facing input — most backends use this shape. */
export interface AgentInput {
  /**
   * The user's message: a string, or a non-empty list of text / image /
   * file parts (`textPart`, `imagePart`, `filePart`).
   */
  readonly task: MessageContent;
  /** Pre-existing messages to seed the thread / one-shot run. */
  readonly messages?: ReadonlyArray<Message>;
  /**
   * What kicked off the turn. The loop prepends a one-line framing
   * header to the task before sending it as a user message — read by
   * the model so it can adapt tone (notification voice vs chat). Omit
   * for a plain user turn (no framing).
   */
  readonly source?: AgentInputSource;
  /**
   * What the caller's UI is showing (a route, record ids, filters): any
   * JSON value. Passed to the agent's `clientContext.resolve`, whose text
   * the model gets as reference data right before the task. Ignored when
   * the agent has no resolver. Not persisted with the thread.
   */
  readonly clientContext?: unknown;
}

/**
 * A persistent conversation. `send` and `stream` append to the thread;
 * messages are persisted to the underlying `MemoryStore` (when wired).
 */
export interface AgentThread<Input = AgentInput, Output = unknown> {
  readonly id: string;
  /** The resource (user/persona) this thread belongs to, when set. */
  readonly resourceId: string | null;
  /**
   * `true` when this `thread()` call CREATED the thread (no prior state),
   * `false` when it resumed an existing one. Use to branch app logic:
   *
   *     const t = await agent.thread(req.body.threadId, { resourceId });
   *     if (t.isNew) { ...send greeting / onboarding... }
   */
  readonly isNew: boolean;

  /** One conversational turn. Awaits completion. */
  send(input: Input, opts?: AgentInvokeOpts): Promise<AgentRunOutput<Output>>;
  /** One conversational turn, streaming. Returns immediately. */
  stream(input: Input, opts?: AgentInvokeOpts): AgentRunOutput<Output>;

  /**
   * Resolve a tool-call approval that suspended this thread. Looks the
   * suspended turn up in the pending-approval index, records the decision
   * (with `decision.by`, the approver), delivers it to the turn's journal
   * and continues the turn. Returns the resumed turn's `AgentRunOutput`
   * like `send`.
   *
   * Backends may throw:
   *   - `ApprovalNotFoundError` — the thread is not waiting on `callId`
   *   - `ApprovalAlreadyDecidedError` — decided already (e.g. concurrently)
   *   - `ApprovalExpiredError` — expired; it can only be rejected
   *   - `ApprovalNotReadyError` — the turn has not reached the approval
   *     suspension yet (or another process runs it); retry shortly
   *   - when the storage doesn't support journaled signal delivery
   */
  resume?(
    callId: string,
    decision: ApprovalDecision,
    opts?: ApprovalResumeOpts,
  ): Promise<AgentRunOutput<Output>>;
  /**
   * Approvals this thread's turns are suspended on, oldest first — lets a
   * gateway list them, or answer "unknown approval" before it streams a
   * resume. Backends without approvals omit it.
   */
  pendingApprovals?(): Promise<PendingApproval[]>;
  /**
   * Make the thread ready for a new turn, or throw
   * `ThreadAwaitingApprovalError` when an earlier turn still waits for an
   * approval. Settles approvals whose turn ended and finishes expired ones
   * first. `send` / `stream` do this themselves; a gateway calls it to
   * answer before it starts streaming. Backends without approvals omit it.
   */
  prepareTurn?(): Promise<void>;
  /** Streaming variant of `resume`. */
  resumeStream?(
    callId: string,
    decision: ApprovalDecision,
    opts?: ApprovalResumeOpts,
  ): AgentRunOutput<Output>;
  /**
   * Carry on the turn `runId` of this thread after the process running it
   * stopped: the turn continues from what it had recorded, under the same
   * run id. Durable backends implement it; a host calls it from its
   * recovery loop. Backends whose turns are not durable omit it.
   */
  recoverTurn?(runId: string, opts?: AgentInvokeOpts): Promise<AgentRunOutput<Output>>;

  /** Read the persisted message history (paginated). */
  messages(range?: MessageRange): Promise<Message[]>;

  /** Read the markdown scratchpad at the thread layer. */
  workingMemory(): Promise<string | null>;
  /** Replace the markdown scratchpad. */
  setWorkingMemory(markdown: string | null): Promise<void>;

  /** Read the persisted thread metadata bag (or `{}` when none / no store). */
  metadata(): Promise<Readonly<Record<string, unknown>>>;
  /** Patch thread metadata. Merge semantics depend on backend. */
  setMetadata(metadata: Readonly<Record<string, unknown>>): Promise<void>;

  /** Read the thread's display title (or `null` when none / no store). */
  title(): Promise<string | null>;
  /** Set the thread's display title. `null` clears it (UI falls back to threadId). */
  setTitle(title: string | null): Promise<void>;
  /** Archive or restore. Pass `null` to restore (clear archivedAt). */
  setArchived(archivedAt: number | null): Promise<void>;

  /** Permanently delete the thread and its messages / facts / episodes. */
  delete(): Promise<void>;
}
