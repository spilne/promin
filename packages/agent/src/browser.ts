// ---------------------------------------------------------------------------
// `@promin/agent/browser` — the pure helpers and types a browser bundle (the
// zorya dashboard, a custom UI) can use. Nothing reachable from here loads a
// Node or Bun built-in; `src/tests/entry-points.test.ts` enforces that.
// ---------------------------------------------------------------------------

export { inlineRoleDefinition } from "./lib/role/resolve-role.ts";
export { DEFAULT_ROLE_METADATA } from "./lib/role/types.ts";
export type {
  RoleBinding,
  RoleDefinition,
  RoleMetadata,
  RoleRecipe,
  RegisteredRole,
} from "./lib/role/types.ts";
export type { Versioned, VersionInfo, VersionTrust } from "./lib/versioned-registry/types.ts";
export {
  MAX_FACT_CHARS,
  MAX_STATIC_RULES_CHARS,
  MAX_WORKING_MEMORY_CHARS,
} from "./lib/memory/types.ts";
export type { FactSource } from "./lib/memory/types.ts";
export { DEFAULT_RETRIEVER_TOOL_NAME, retrieverToolName } from "./lib/rag/retriever-tool-name.ts";
export type {
  AgentKnowledgeMode,
  AgentKnowledgeRecipe,
  AgentLiveScoringRecipe,
} from "./lib/registry/types.ts";
export { MCP_RECIPE_SERVER_NAME } from "./lib/mcp/types.ts";
export type { McpHttpServerRecipe, McpServerRecipe, McpServerRefRecipe } from "./lib/mcp/types.ts";
export type { BudgetDimension, BudgetUsage, TurnBudget } from "./lib/budget/budget.ts";
export {
  executeGuardrails,
  GuardrailBlockedError,
  GuardrailExecutionError,
  normalizeGuardrailMetadata,
} from "./lib/guardrails/execute-guardrails.ts";
export type { ExecuteGuardrailsParams } from "./lib/guardrails/execute-guardrails.ts";
export type {
  AgentGuardrailsConfig,
  Guardrail,
  GuardrailAction,
  GuardrailContext,
  GuardrailDecision,
  GuardrailErrorMode,
  GuardrailMetadata,
  GuardrailMetadataValue,
  GuardrailObservation,
  GuardrailObservationAction,
  GuardrailObservationRecorder,
  GuardrailStage,
  SafeGuardrailMetadata,
} from "./lib/guardrails/types.ts";
export { piiGuardrail } from "./lib/guardrails/pii-guardrail.ts";
export type {
  PiiCategory,
  PiiGuardrailAction,
  PiiGuardrailOptions,
  PiiInputGuardrailOptions,
  PiiOutputGuardrailOptions,
  PiiStreamGuardrailOptions,
} from "./lib/guardrails/pii-guardrail.ts";
export { promptInjectionGuardrail } from "./lib/guardrails/prompt-injection-guardrail.ts";
export type {
  PromptInjectionGuardrailOptions,
  PromptInjectionInputOptions,
  PromptInjectionOutputOptions,
  PromptInjectionStreamOptions,
} from "./lib/guardrails/prompt-injection-guardrail.ts";
export { moderationGuardrail } from "./lib/guardrails/moderation-guardrail.ts";
export type { ModerationGuardrailOptions } from "./lib/guardrails/moderation-guardrail.ts";
export {
  contentText,
  describeContent,
  filePart,
  hasMediaParts,
  imagePart,
  inlineMediaBytes,
  mediaParts,
  mediaPlaceholder,
  textPart,
} from "./lib/content-text.ts";
export type { BlobPartSource } from "./lib/content-text.ts";
export type {
  BlobMediaSource,
  ContentPart,
  FilePart,
  ImagePart,
  MediaPart,
  MediaSource,
  MessageContent,
  TextPart,
} from "./lib/content-part.ts";
export type {
  AssistantMessage,
  Message,
  SystemMessage,
  ToolCall,
  ToolResultMessage,
  UserMessage,
} from "./lib/message.ts";
