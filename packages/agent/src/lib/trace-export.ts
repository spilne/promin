import { createHash } from "node:crypto";
import {
  ContentRecorder,
  type AgentContentCaptureOptions,
  type TurnContent,
} from "./observability/content-capture.ts";
import {
  GEN_AI_ATTRIBUTES as G,
  GEN_AI_OPERATIONS,
  GEN_AI_SPAN_NAMES,
  GEN_AI_TOOL_TYPE_FUNCTION,
  PROMIN_AGENT_ATTRIBUTES as P,
  PROMIN_AGENT_SPAN_NAMES,
  genAiInputTokens,
  genAiProviderName,
} from "./observability/gen-ai-conventions.ts";
import type { ToolScope } from "./tool.ts";
import type { TurnSpan, TurnTrace, TurnTraceUsage } from "./trace.ts";

/** Stable identifiers that let a trace backend group turns without seeing messages. */
export interface AgentTraceContext {
  readonly agentName: string;
  readonly workflowId: string;
  readonly scope?: ToolScope;
  /** W3C `traceparent` of the caller's request, when the agent config supplies one. */
  readonly traceparent?: string;
  /** The agent's provider label (`llmProvider`), when configured. */
  readonly provider?: string;
  /** The agent's model id (`llmModel`), when configured. */
  readonly model?: string;
}

/** One completed turn, as the engine hands it to an exporter. */
export interface AgentTraceExport {
  readonly trace: TurnTrace;
  readonly context: AgentTraceContext;
  /** The turn's prompts, responses and tool payloads; only when the exporter sets `captureContent`. */
  readonly content?: TurnContent;
}

/** Default budget for one `exportTurn` call before it is routed to `onError`. */
export const DEFAULT_TRACE_EXPORT_TIMEOUT_MS = 5000;

export interface AgentTraceExporter {
  /** Longest `exportTurn` may run before the turn moves on and `onError` gets a timeout. */
  readonly timeoutMs?: number;
  /**
   * Ask the engine for the turn's content (`AgentTraceExport.content`).
   * Default false: the exporter sees timings, ids, counts and tool names only.
   */
  readonly captureContent?: boolean;
  /** May be called again after a crash during export; deduplicate by workflowId. */
  exportTurn(turn: AgentTraceExport): void | Promise<void>;
  /** Export failures are advisory and never fail the agent turn. */
  onError?(failure: {
    readonly error: unknown;
    readonly context: AgentTraceContext;
  }): void | Promise<void>;
}

type AttributeValue = string | number | boolean | ReadonlyArray<string>;
type Attributes = Record<string, AttributeValue>;

/** The small OpenTelemetry API surface used by this adapter. */
export interface OpenTelemetrySpanLike {
  end(endTime?: Date): void;
  /** Code 2 is `SpanStatusCode.ERROR`. */
  setStatus?(status: { code: number; message?: string }): void;
}

/** Options of one span. `kind` is a `SpanKind` (2 = CLIENT). */
export interface OpenTelemetrySpanOptionsLike {
  readonly startTime: Date;
  readonly attributes: Attributes;
  readonly kind?: number;
}

/** An `@opentelemetry/api` Tracer satisfies this interface. */
export interface OpenTelemetryTracerLike {
  startActiveSpan<T>(
    name: string,
    options: OpenTelemetrySpanOptionsLike,
    fn: (span: OpenTelemetrySpanLike) => T,
  ): T;
  startActiveSpan<T>(
    name: string,
    options: OpenTelemetrySpanOptionsLike,
    context: unknown,
    fn: (span: OpenTelemetrySpanLike) => T,
  ): T;
}

const SPAN_STATUS_ERROR = 2;
const SPAN_KIND_CLIENT = 2;

export interface OpenTelemetryAgentTraceOptions {
  readonly tracer: OpenTelemetryTracerLike;
  /** Return undefined to remove an attribute before it reaches the tracer. */
  readonly filterAttribute?: (key: string, value: AttributeValue) => AttributeValue | undefined;
  readonly onError?: AgentTraceExporter["onError"];
  /** Export deadline, default 5000 ms. A timeout is reported to `onError`. */
  readonly timeoutMs?: number;
  /**
   * Export the raw `promin.resource.id` and `gen_ai.conversation.id` (thread
   * id). By default they are replaced by a stable SHA-256 prefix so turns
   * still group without naming anyone.
   */
  readonly includeIdentifiers?: boolean;
  /** Mixed into the identifier hash so hashes cannot be correlated across deployments. */
  readonly identifierSalt?: string;
  /**
   * Parent for the root span, an `@opentelemetry/api` Context. Typically
   * `propagation.extract(ROOT_CONTEXT, { traceparent: context.traceparent })`.
   * Return undefined to parent on the active context (or start a new trace).
   */
  readonly parentContext?: (context: AgentTraceContext) => unknown;
  /**
   * Record prompts, system instructions, responses and tool payloads on the
   * spans (`gen_ai.input.messages`, `gen_ai.output.messages`,
   * `gen_ai.system_instructions`, `gen_ai.tool.call.arguments`,
   * `gen_ai.tool.call.result`). Default false. Pass options to redact or
   * size-limit what is recorded.
   */
  readonly captureContent?: boolean | AgentContentCaptureOptions;
}

function hashIdentifier(value: string, salt: string | undefined): string {
  return createHash("sha256")
    .update(salt ? `${salt}\0${value}` : value)
    .digest("hex")
    .slice(0, 16);
}

/** Run an export under a deadline; throws on timeout, rejection or a synchronous throw. */
export async function runTraceExport(params: {
  readonly exporter: AgentTraceExporter;
  readonly turn: AgentTraceExport;
}): Promise<void> {
  const timeoutMs = params.exporter.timeoutMs ?? DEFAULT_TRACE_EXPORT_TIMEOUT_MS;
  let timer: ReturnType<typeof setTimeout> | undefined;
  const timeout = new Promise<never>((_, reject) => {
    timer = setTimeout(
      () => reject(new Error(`Agent trace export timed out after ${timeoutMs}ms`)),
      timeoutMs,
    );
  });
  const exported = (async () => params.exporter.exportTurn(params.turn))();
  exported.catch(() => {}); // a late failure after the timeout is already reported
  try {
    await Promise.race([exported, timeout]);
  } finally {
    clearTimeout(timer);
  }
}

function usageAttributes(usage: TurnTraceUsage): Attributes {
  const attrs: Attributes = {
    [G.usageInputTokens]: genAiInputTokens(usage),
    [G.usageOutputTokens]: usage.outputTokens,
  };
  if (usage.cacheReadTokens !== undefined)
    attrs[G.usageCacheReadInputTokens] = usage.cacheReadTokens;
  if (usage.cacheWriteTokens !== undefined) {
    attrs[G.usageCacheCreationInputTokens] = usage.cacheWriteTokens;
  }
  return attrs;
}

/**
 * Export the engine's journaled turn timing as OpenTelemetry spans named and
 * attributed after the GenAI semantic conventions (`GEN_AI_SEMCONV_VERSION`):
 *
 *   invoke_agent {agent}            the turn
 *   ├─ chat {model}                 one per think step (and summarizing compaction)
 *   ├─ execute_tool {tool}          one per tool call
 *   ├─ promin.approval {tool}       one per approval wait
 *   └─ promin.compaction            a compaction without an LLM call
 *
 * Children carry the journaled start and duration, so a replayed turn
 * reports the original timings. By default only ids, timings, counts, usage,
 * cost and tool names are emitted; prompts, answers, tool inputs and results
 * appear only with `captureContent`. The optional filter can redact even
 * these ids.
 */
export function createOpenTelemetryAgentTraceExporter(
  options: OpenTelemetryAgentTraceOptions,
): AgentTraceExporter {
  const attributes = (raw: Attributes): Attributes => {
    if (!options.filterAttribute) return raw;
    return Object.fromEntries(
      Object.entries(raw)
        .map(([key, value]) => [key, options.filterAttribute!(key, value)] as const)
        .filter((entry): entry is readonly [string, AttributeValue] => entry[1] !== undefined),
    );
  };
  const recorder =
    options.captureContent === undefined || options.captureContent === false
      ? undefined
      : new ContentRecorder(options.captureContent === true ? {} : options.captureContent);
  return {
    ...(options.onError && { onError: options.onError }),
    ...(options.timeoutMs !== undefined && { timeoutMs: options.timeoutMs }),
    ...(recorder && { captureContent: true }),
    exportTurn({ trace, context, content }) {
      const scope = context.scope;
      const identifier = (value: string) =>
        options.includeIdentifiers ? value : hashIdentifier(value, options.identifierSalt);
      const model: Attributes = {};
      if (context.provider) model[G.providerName] = genAiProviderName(context.provider);
      if (context.model) model[G.requestModel] = context.model;

      const rootAttributes: Attributes = {
        [G.operationName]: GEN_AI_OPERATIONS.invokeAgent,
        [G.agentName]: context.agentName,
        ...model,
        ...usageAttributes(trace.usage),
        [P.workflowId]: context.workflowId,
        [P.finishReason]: trace.finishReason,
        [P.steps]: trace.steps,
      };
      if (scope?.agentId) rootAttributes[G.agentId] = scope.agentId;
      if (scope?.threadId) rootAttributes[G.conversationId] = identifier(scope.threadId);
      if (scope?.namespaceId) rootAttributes[P.namespaceId] = scope.namespaceId;
      if (scope?.resourceId) rootAttributes[P.resourceId] = identifier(scope.resourceId);
      if (trace.spend) {
        rootAttributes[P.costUsd] = trace.spend.costUsd;
        rootAttributes[P.llmCalls] = trace.spend.llmCalls;
        rootAttributes[P.toolCalls] = trace.spend.toolCalls;
      }
      if (trace.budget?.exceeded)
        rootAttributes[P.budgetExceeded] = trace.budget.exceeded.dimension;
      const llmContent = new Map((content?.llmCalls ?? []).map((call) => [call.step, call]));
      if (recorder && content && content.llmCalls.length > 0) {
        // The turn's input is what its first call saw; its output, the last call's answer.
        const first = recorder.llmCallAttributes(content.llmCalls[0]!);
        const last = recorder.llmCallAttributes(content.llmCalls.at(-1)!);
        for (const key of [G.systemInstructions, G.inputMessages] as const) {
          if (first[key] !== undefined) rootAttributes[key] = first[key];
        }
        rootAttributes[G.outputMessages] = last[G.outputMessages]!;
      }

      const childSpan = (child: TurnSpan): { name: string; attrs: Attributes; kind?: number } => {
        const attrs: Attributes = { [P.step]: child.step };
        if (child.kind === "think") {
          Object.assign(attrs, { [G.operationName]: GEN_AI_OPERATIONS.chat, ...model });
          if (child.usage) Object.assign(attrs, usageAttributes(child.usage));
          if (child.finishReason) attrs[G.responseFinishReasons] = [child.finishReason];
          const call = llmContent.get(child.step);
          if (recorder && call) Object.assign(attrs, recorder.llmCallAttributes(call));
          return { name: GEN_AI_SPAN_NAMES.chat(context.model), attrs, kind: SPAN_KIND_CLIENT };
        }
        if (child.kind === "tool") {
          Object.assign(attrs, {
            [G.operationName]: GEN_AI_OPERATIONS.executeTool,
            [G.toolName]: child.name,
            [G.toolType]: GEN_AI_TOOL_TYPE_FUNCTION,
            [G.toolCallId]: child.toolCallId,
            [P.toolFailed]: child.failed,
          });
          if (child.delegated) attrs[P.toolDelegated] = true;
          if (child.failed) attrs[G.errorType] = "ToolError";
          const call = content?.toolCalls[child.toolCallId];
          if (recorder && call) Object.assign(attrs, recorder.toolCallAttributes(call));
          return { name: GEN_AI_SPAN_NAMES.executeTool(child.name), attrs };
        }
        if (child.kind === "approval") {
          Object.assign(attrs, {
            [G.toolName]: child.toolName,
            [G.toolCallId]: child.toolCallId,
            [P.approvalApproved]: child.approved,
          });
          return { name: PROMIN_AGENT_SPAN_NAMES.approval(child.toolName), attrs };
        }
        if (child.kind === "guardrail") {
          Object.assign(attrs, {
            [P.guardrailId]: child.guardrailId,
            [P.guardrailStage]: child.stage,
            [P.guardrailAction]: child.action,
            [P.guardrailMetadata]: JSON.stringify(child.metadata),
          });
          if (child.reason) attrs[P.guardrailReason] = child.reason;
          if (child.errorMode) attrs[P.guardrailErrorMode] = child.errorMode;
          if (child.action === "block" || (child.action === "error" && child.errorMode === "block"))
            attrs[G.errorType] = "GuardrailError";
          return { name: PROMIN_AGENT_SPAN_NAMES.guardrail(child.guardrailId), attrs };
        }
        attrs[P.compactionCompacted] = child.compacted;
        attrs[P.compactionSummarized] = child.summarized;
        if (!child.summarized) return { name: PROMIN_AGENT_SPAN_NAMES.compaction, attrs };
        // A summarizing compaction is an LLM call of its own.
        Object.assign(attrs, {
          [G.operationName]: GEN_AI_OPERATIONS.chat,
          ...model,
          [P.llmPurpose]: "compaction",
        });
        if (child.usage) Object.assign(attrs, usageAttributes(child.usage));
        return { name: GEN_AI_SPAN_NAMES.chat(context.model), attrs, kind: SPAN_KIND_CLIENT };
      };

      const rootOptions = {
        startTime: new Date(trace.startedAt),
        attributes: attributes(rootAttributes),
      };
      const parent = options.parentContext?.(context);
      const body = (root: OpenTelemetrySpanLike) => {
        try {
          for (const child of trace.spans) {
            if (child.startedAt === undefined || child.durationMs === undefined) continue;
            const { name, attrs, kind } = childSpan(child);
            options.tracer.startActiveSpan(
              name,
              {
                startTime: new Date(child.startedAt),
                attributes: attributes(attrs),
                ...(kind !== undefined && { kind }),
              },
              (span) => {
                if (child.kind === "tool" && child.failed) {
                  span.setStatus?.({ code: SPAN_STATUS_ERROR, message: "tool failed" });
                }
                span.end(new Date(child.startedAt! + child.durationMs!));
              },
            );
          }
        } finally {
          root.end(new Date(trace.endedAt));
        }
      };
      const name = GEN_AI_SPAN_NAMES.invokeAgent(context.agentName);
      if (parent === undefined) options.tracer.startActiveSpan(name, rootOptions, body);
      else options.tracer.startActiveSpan(name, rootOptions, parent, body);
    },
  };
}
