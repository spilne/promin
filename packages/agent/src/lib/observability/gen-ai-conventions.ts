// ---------------------------------------------------------------------------
// OpenTelemetry GenAI semantic conventions — the one place promin names
// GenAI spans, attributes and metrics.
//
// The GenAI conventions are still marked Development upstream and rename
// things between releases, so every `gen_ai.*` string the agent emits comes
// from here, pinned to `GEN_AI_SEMCONV_VERSION`. Updating to a newer release
// means editing this file (and its tests), nothing else.
//
// Attributes with no GenAI equivalent (workflow and run ids, namespace,
// cost, budget, approvals, compaction) use the `promin.*` prefix
// (`PROMIN_AGENT_ATTRIBUTES`).
// ---------------------------------------------------------------------------

/** The semantic-conventions release these names follow. */
export const GEN_AI_SEMCONV_VERSION = "1.41.0";

/** `gen_ai.*` (and shared) attribute keys. */
export const GEN_AI_ATTRIBUTES = {
  operationName: "gen_ai.operation.name",
  providerName: "gen_ai.provider.name",
  requestModel: "gen_ai.request.model",
  requestMaxTokens: "gen_ai.request.max_tokens",
  responseModel: "gen_ai.response.model",
  responseFinishReasons: "gen_ai.response.finish_reasons",
  usageInputTokens: "gen_ai.usage.input_tokens",
  usageOutputTokens: "gen_ai.usage.output_tokens",
  usageCacheReadInputTokens: "gen_ai.usage.cache_read.input_tokens",
  usageCacheCreationInputTokens: "gen_ai.usage.cache_creation.input_tokens",
  agentName: "gen_ai.agent.name",
  agentId: "gen_ai.agent.id",
  conversationId: "gen_ai.conversation.id",
  toolName: "gen_ai.tool.name",
  toolType: "gen_ai.tool.type",
  toolCallId: "gen_ai.tool.call.id",
  toolCallArguments: "gen_ai.tool.call.arguments",
  toolCallResult: "gen_ai.tool.call.result",
  inputMessages: "gen_ai.input.messages",
  outputMessages: "gen_ai.output.messages",
  systemInstructions: "gen_ai.system_instructions",
  tokenType: "gen_ai.token.type",
  errorType: "error.type",
} as const;

/** `gen_ai.operation.name` values. */
export const GEN_AI_OPERATIONS = {
  chat: "chat",
  executeTool: "execute_tool",
  invokeAgent: "invoke_agent",
} as const;

/** `gen_ai.token.type` values. */
export const GEN_AI_TOKEN_TYPES = {
  input: "input",
  output: "output",
} as const;

/** `gen_ai.tool.type` of a promin tool (client-side function). */
export const GEN_AI_TOOL_TYPE_FUNCTION = "function";

/** Span names: `{operation} {target}`, as the conventions define them. */
export const GEN_AI_SPAN_NAMES = {
  invokeAgent: (agentName: string): string => `${GEN_AI_OPERATIONS.invokeAgent} ${agentName}`,
  chat: (model: string | undefined): string =>
    model ? `${GEN_AI_OPERATIONS.chat} ${model}` : GEN_AI_OPERATIONS.chat,
  executeTool: (toolName: string): string => `${GEN_AI_OPERATIONS.executeTool} ${toolName}`,
} as const;

/** Spans with no GenAI operation: policy checks, approvals, and digest compaction. */
export const PROMIN_AGENT_SPAN_NAMES = {
  guardrail: (guardrailId: string): string => `promin.guardrail ${guardrailId}`,
  approval: (toolName: string): string => `promin.approval ${toolName}`,
  compaction: "promin.compaction",
} as const;

/** promin-specific attribute keys on agent spans. */
export const PROMIN_AGENT_ATTRIBUTES = {
  workflowId: "promin.workflow.id",
  namespaceId: "promin.namespace.id",
  resourceId: "promin.resource.id",
  finishReason: "promin.agent.finish_reason",
  steps: "promin.agent.steps",
  step: "promin.agent.step",
  costUsd: "promin.cost.usd",
  llmCalls: "promin.agent.llm_calls",
  toolCalls: "promin.agent.tool_calls",
  budgetExceeded: "promin.budget.exceeded",
  llmPurpose: "promin.llm.purpose",
  toolFailed: "promin.tool.failed",
  toolDelegated: "promin.tool.delegated",
  approvalApproved: "promin.approval.approved",
  guardrailId: "promin.guardrail.id",
  guardrailStage: "promin.guardrail.stage",
  guardrailAction: "promin.guardrail.action",
  guardrailReason: "promin.guardrail.reason",
  guardrailErrorMode: "promin.guardrail.error_mode",
  guardrailMetadata: "promin.guardrail.metadata",
  compactionCompacted: "promin.compaction.compacted",
  compactionSummarized: "promin.compaction.summarized",
  /** Input messages left out of `gen_ai.input.messages` to fit its size limit. */
  contentDroppedMessages: "promin.content.dropped_messages",
} as const;

/** Recommended bucket boundaries of `gen_ai.client.token.usage`. */
export const GEN_AI_TOKEN_USAGE_BUCKETS: ReadonlyArray<number> = [
  1, 4, 16, 64, 256, 1024, 4096, 16384, 65536, 262144, 1048576, 4194304, 16777216, 67108864,
];

/** Recommended bucket boundaries (seconds) of `gen_ai.client.operation.duration`. */
export const GEN_AI_DURATION_BUCKETS_S: ReadonlyArray<number> = [
  0.01, 0.02, 0.04, 0.08, 0.16, 0.32, 0.64, 1.28, 2.56, 5.12, 10.24, 20.48, 40.96, 81.92,
];

/** Metric instrument metadata: name, unit, description and histogram buckets. */
export interface MetricSpec {
  readonly name: string;
  readonly unit: string;
  readonly description: string;
  readonly buckets?: ReadonlyArray<number>;
}

/** GenAI client metrics. */
export const GEN_AI_METRICS = {
  tokenUsage: {
    name: "gen_ai.client.token.usage",
    unit: "{token}",
    description: "Number of input and output tokens used.",
    buckets: GEN_AI_TOKEN_USAGE_BUCKETS,
  },
  operationDuration: {
    name: "gen_ai.client.operation.duration",
    unit: "s",
    description: "GenAI operation duration.",
    buckets: GEN_AI_DURATION_BUCKETS_S,
  },
} as const satisfies Record<string, MetricSpec>;

/**
 * Units and descriptions of the agent runtime's own metrics (`recordChat`,
 * `recordTool`, `recordApproval`), so a meter-backed `AgentMetrics` can
 * describe them.
 */
export const PROMIN_AGENT_METRICS: Readonly<Record<string, MetricSpec>> = {
  "llm.calls": { name: "llm.calls", unit: "{call}", description: "LLM calls." },
  "llm.latency.ms": {
    name: "llm.latency.ms",
    unit: "ms",
    description: "LLM call latency.",
    buckets: [25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000, 120000],
  },
  "llm.tokens.input": { name: "llm.tokens.input", unit: "{token}", description: "Input tokens." },
  "llm.tokens.output": {
    name: "llm.tokens.output",
    unit: "{token}",
    description: "Output tokens.",
  },
  "llm.tokens.cache.read": {
    name: "llm.tokens.cache.read",
    unit: "{token}",
    description: "Prompt-cache read tokens.",
  },
  "llm.tokens.cache.write": {
    name: "llm.tokens.cache.write",
    unit: "{token}",
    description: "Prompt-cache write tokens.",
  },
  "llm.cost.usd": { name: "llm.cost.usd", unit: "USD", description: "Priced LLM spend." },
  "tool.calls": { name: "tool.calls", unit: "{call}", description: "Tool calls." },
  "tool.errors": { name: "tool.errors", unit: "{call}", description: "Tool calls that failed." },
  "tool.latency.ms": {
    name: "tool.latency.ms",
    unit: "ms",
    description: "Tool call latency.",
    buckets: [5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000],
  },
  "approval.requests": {
    name: "approval.requests",
    unit: "{request}",
    description: "Tool approvals requested.",
  },
  "approval.decisions": {
    name: "approval.decisions",
    unit: "{decision}",
    description: "Tool approval decisions, by outcome.",
  },
  [GEN_AI_METRICS.tokenUsage.name]: GEN_AI_METRICS.tokenUsage,
  [GEN_AI_METRICS.operationDuration.name]: GEN_AI_METRICS.operationDuration,
};

/**
 * promin provider labels that differ from the conventions' well-known
 * `gen_ai.provider.name` values. Unlisted labels pass through unchanged.
 */
const PROVIDER_NAMES: Readonly<Record<string, string>> = {
  gemini: "gcp.gemini",
  google: "gcp.gemini",
  vertex: "gcp.vertex_ai",
  bedrock: "aws.bedrock",
  azure: "azure.ai.openai",
  mistral: "mistral_ai",
  xai: "x_ai",
};

/** All input tokens, cached ones included, as `gen_ai.usage.input_tokens` counts them. */
export function genAiInputTokens(usage: {
  readonly inputTokens: number;
  readonly cacheReadTokens?: number;
  readonly cacheWriteTokens?: number;
}): number {
  return usage.inputTokens + (usage.cacheReadTokens ?? 0) + (usage.cacheWriteTokens ?? 0);
}

/** The `gen_ai.provider.name` for a promin provider label (`llmProvider`). */
export function genAiProviderName(provider: string): string {
  return PROVIDER_NAMES[provider.toLowerCase()] ?? provider;
}
