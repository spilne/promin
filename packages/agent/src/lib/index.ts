export {
  agentAction,
  AGENT_TURN_WORKFLOW_TYPE,
  CANCELLED_ANSWER,
  RESPOND_TOOL_NAME,
  BUDGET_EXCEEDED_ANSWER,
  OUTPUT_INVALID_ANSWER,
  STALLED_ANSWER,
  STEP_LIMIT_ANSWER,
  StructuredOutputParseError,
} from "./agent-action.ts";
export {
  AGENT_STREAM_BYTES_METADATA_KEY,
  AGENT_STREAM_PROTOCOL_CAPABILITY,
  AGENT_STREAM_PROTOCOL_METADATA_KEY,
  AGENT_STREAM_PROTOCOL_VERSION,
  AGENT_STREAM_STATE_METADATA_KEY,
  reconstructDurableAgentText,
  WORKER_AGENT_EVENTS_STREAM,
  type DurableAgentEventBatch,
} from "./durable-agent-events.ts";
export type {
  AgentActionConfig,
  AgentGuardrailsConfig,
  AgentEngineConfig,
  AgentFinishReason,
  AgentInput,
  AgentResult,
  AgentTurnHooks,
  AgentTurnLifecycleEvent,
  AgentTurnState,
  StepContext,
  TurnApprovalIndex,
  TurnTranscript,
  TurnUsageRecorder,
} from "./agent-action.ts";

// Guardrails — provider-neutral input, stream, and output policy boundaries.
export {
  executeGuardrails,
  GuardrailBlockedError,
  GuardrailExecutionError,
  normalizeGuardrailMetadata,
} from "./guardrails/execute-guardrails.ts";
export type { ExecuteGuardrailsParams } from "./guardrails/execute-guardrails.ts";
export type {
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
} from "./guardrails/types.ts";
export { piiGuardrail } from "./guardrails/pii-guardrail.ts";
export type {
  PiiCategory,
  PiiGuardrailAction,
  PiiGuardrailOptions,
  PiiInputGuardrailOptions,
  PiiOutputGuardrailOptions,
  PiiStreamGuardrailOptions,
} from "./guardrails/pii-guardrail.ts";
export { promptInjectionGuardrail } from "./guardrails/prompt-injection-guardrail.ts";
export type {
  PromptInjectionGuardrailOptions,
  PromptInjectionInputOptions,
  PromptInjectionOutputOptions,
  PromptInjectionStreamOptions,
} from "./guardrails/prompt-injection-guardrail.ts";
export { moderationGuardrail } from "./guardrails/moderation-guardrail.ts";
export type { ModerationGuardrailOptions } from "./guardrails/moderation-guardrail.ts";

// Budgets — per-turn, call-tree, thread and namespace spend limits.
export {
  addUsage,
  budgetOverrun,
  BudgetExceededError,
  EMPTY_USAGE,
  llmCallUsage,
  parseTurnBudget,
  remainingBudget,
  tightenBudget,
  DEFAULT_MIN_CALL_TOKENS,
  ModelUnpricedError,
  TurnBudgetSchema,
} from "./budget/budget.ts";
export type {
  BudgetDimension,
  BudgetOverrun,
  BudgetScope,
  BudgetUsage,
  TurnBudget,
} from "./budget/budget.ts";
export { admitTurn, budgetStatus } from "./budget/agent-budgets.ts";
export type {
  AgentBudgets,
  BudgetStanding,
  BudgetStatus,
  NamespaceBudget,
} from "./budget/agent-budgets.ts";
export { InMemoryUsageLedger } from "./budget/usage-ledger.ts";
export type {
  InMemoryUsageLedgerConfig,
  UsageEntry,
  UsageLedger,
  UsageTotalQuery,
} from "./budget/usage-ledger.ts";
export { StallDetector } from "./stall-detector.ts";
export type { StallDetectorOptions, StallVerdict } from "./stall-detector.ts";

// Delegation — one sub-agent tool; each call runs as a child workflow.
export { agentTurnWorkflow, subAgentTool } from "./delegation/sub-agent-tool.ts";
export type {
  FixedSubAgentToolConfig,
  RoutedSubAgentToolConfig,
} from "./delegation/sub-agent-tool.ts";
export { delegatedRunId } from "./delegation/run-delegated-call.ts";
export { childToolCallId, delegatedApprovalId } from "./delegation/child-wiring.ts";
export type { ChildTurnWiring } from "./delegation/child-wiring.ts";
export {
  DEFAULT_MAX_DEPTH,
  DelegationCycleError,
  DelegationDepthError,
  ROOT_FRAME,
  isDelegableAgent,
  parseDelegationFrame,
} from "./delegation/types.ts";
export type {
  DelegableAgent,
  DelegationFrame,
  PreparedTurn,
  SubAgentDelegation,
  SubAgentRoute,
  SubAgentRouteResult,
} from "./delegation/types.ts";

export { SessionEventBus } from "./session-logger.ts";
export type { SessionEvent, LogUsage } from "./session-logger.ts";

export type { EmbeddingProvider } from "./embedding-provider.ts";

export type {
  MemoryStore,
  Fact,
  FactImport,
  FactInput,
  FactListParams,
  FactSource,
  EpisodicRecord,
  EpisodeInput,
  EpisodeListParams,
  Relation,
  RelationInput,
  RuleProposal,
  RuleProposalListParams,
  RuleProposalStatus,
  StoredMessage,
  ScopedKey,
  ThreadKey,
  NamespaceRow,
  ResourceRow,
  ThreadRow,
  ThreadSummary,
  ThreadInit,
  NamespacePatch,
  ResourcePatch,
  ListThreadsParams,
  MessageRange,
  TokenBudget,
  ResolvedContext,
  AppendMessagesOptions,
  ThreadWriteOptions,
  ConsolidationReservation,
  ConsolidationReservationRequest,
} from "./memory/types.ts";
export {
  COMPACT_EPISODE_KIND,
  DEFAULT_THREAD_PAGE_SIZE,
  DISTILL_EPISODE_KIND,
  MAX_FACT_CHARS,
  MAX_STATIC_RULES_CHARS,
  MemoryLimitError,
  StaleTurnEpochError,
  MAX_WORKING_MEMORY_CHARS,
} from "./memory/types.ts";
export {
  REFERENCE_DATA_METADATA_KEY,
  REFERENCE_DATA_TAG,
  fenceReferenceData,
  isReferenceDataMessage,
  neutralizeReferenceDelimiters,
  referenceDataMessage,
} from "./reference-data.ts";
export type { ReferenceSection } from "./reference-data.ts";

export { DefaultConsolidator } from "./memory/consolidator.ts";
export type {
  Consolidator,
  CompactThreadOptions,
  DistillThreadOptions,
  DistillResourceOptions,
  ConsolidationLlmCall,
  ConsolidationSignals,
  DefaultConsolidatorConfig,
  DistillReply,
  TriggerTurnHandling,
} from "./memory/consolidator.ts";
export {
  ConsolidationOutputError,
  sweepResourceThreads,
  DEFAULT_COMPACT_PROMPT,
  DEFAULT_CONSOLIDATION_CHUNK_CHARS,
  DEFAULT_DISTILL_PROMPT,
  DEFAULT_RECONCILE_PROMPT,
  DEFAULT_CONSOLIDATION_SUMMARY_TOKENS,
  DEFAULT_MAX_RESOURCE_FACTS,
  NothingToConsolidateError,
} from "./memory/consolidator.ts";
export {
  DEFAULT_DISTILL_RATE_LIMIT,
  RateLimitedConsolidator,
  ConsolidatorRateLimitError,
} from "./memory/rate-limited-consolidator.ts";
export type {
  ConsolidatorRateLimitConfig,
  ConsolidatorRateLimitScope,
} from "./memory/rate-limited-consolidator.ts";

export { InMemoryMemoryStore } from "./memory/in-memory-memory-store.ts";
export {
  isAfterThreadCursor,
  nextThreadCursor,
  parseThreadCursor,
} from "./memory/thread-cursor.ts";
export type { ThreadCursorPosition } from "./memory/thread-cursor.ts";
export type { InMemoryMemoryStoreConfig } from "./memory/in-memory-memory-store.ts";

export {
  DEFAULT_FACT_CONFIDENCE,
  MAX_MODEL_FACT_CONFIDENCE,
  resolveFactConfidence,
} from "./memory/fact-confidence.ts";
export {
  MAX_ENTITY_CHARS,
  MAX_PREDICATE_CHARS,
  MAX_RELATIONS_PER_RESOURCE,
  normalizeEntityName,
  relationKey,
  relationNeighborhood,
} from "./memory/relations.ts";
export {
  composeMemoryStore,
  type RelationStore,
  type RuleProposalStore,
} from "./memory/compose-memory-store.ts";
export {
  memoryProfile,
  MemoryProfileBuilder,
  type ConsolidationOptions,
  type ContextOptions,
  type MemoryPreset,
  type MemoryProfile,
  type RecallOptions,
} from "./memory/memory-profile.ts";
export { importedFacts, newEpisode, newFact } from "./memory/record-factories.ts";
export {
  appendStaticRule,
  approveRuleProposal,
  MAX_PENDING_RULE_PROPOSALS,
  normalizeRuleText,
} from "./memory/rule-proposals.ts";
export { capStaticRules, resolveContext } from "./memory/resolve-context.ts";
export { loadResolvedContext, readMessageTail } from "./memory/load-context.ts";
export {
  bm25Scores,
  cosineSimilarity,
  decayedSalience,
  MAX_DECAY_HALF_LIVES,
  MIN_SALIENCE_RETENTION,
  memoizeEmbedder,
  rankCandidates,
  tokenize,
} from "./memory/scoring.ts";
export type { RankCandidate } from "./memory/scoring.ts";
export type { ResolveContextInput } from "./memory/resolve-context.ts";

// RAG — retrievers, chunking, the retriever tool and registry.
export {
  DEFAULT_RETRIEVER_TOOL_NAME,
  FlatTextChunker,
  chunkId,
  deletesVersion,
  InMemoryKnowledgeBaseStore,
  InMemoryRetriever,
  InMemoryRetrieverRegistry,
  createRetrieverTool,
  formatRetrievedChunks,
  retrieverToolName,
} from "./rag/index.ts";
export type {
  ClaimedKnowledgeSource,
  DeleteSourceRequest,
  FlatTextChunkerConfig,
  InMemoryKnowledgeBaseStoreConfig,
  InMemoryRetrieverConfig,
  IngestibleRetriever,
  KnowledgeBaseKey,
  KnowledgeBaseRecord,
  KnowledgeBaseStore,
  KnowledgeChunk,
  KnowledgeChunker,
  KnowledgeIngestDocument,
  KnowledgeSource,
  KnowledgeSourceKey,
  KnowledgeSourceRecord,
  KnowledgeSourceStatus,
  KnowledgeSourceSummary,
  ListRetrieversParams,
  RegisteredRetriever,
  RegisterRetrieverInput,
  RetrieveRequest,
  RetrieveResult,
  Retriever,
  RetrieverCaller,
  RetrieverFilter,
  RetrieverSubject,
  RetrieverSubjectKind,
  RetrieverKey,
  RetrieverRegistry,
  RetrieverToolConfig,
  RetrieverToolInput,
  RetrieverToolOutput,
  RetrieverToolSource,
  StoredKnowledgeBase,
} from "./rag/index.ts";

// Auto-compaction + auto-distillation config — exposed alongside Consolidator for demos that wire them.
export type {
  AutoCompactConfig,
  AutoCompactSignals,
  AutoDistillConfig,
  AutoDistillSignals,
} from "./agent/auto-consolidation.ts";
export type {
  AgentRetrieverBinding,
  RetrieverAccessResolver,
  RetrieverSearchAccess,
} from "./agent/retriever-bindings.ts";

// Universal Agent interface + LocalAgent backend.
export type {
  Agent,
  AgentInput as AgentInterfaceInput,
  AgentInputSource,
  AgentThread,
  AgentRunOutput,
  AgentEvent,
  AgentInvokeOpts,
  ApprovalResumeOpts,
  ThreadOptions,
  ListThreadsParams as AgentListThreadsParams,
  ThreadSummary as AgentThreadSummary,
  MessageRange as AgentMessageRange,
  Step,
  ToolResult,
  UsageStats,
  FinishReason,
  AgentScope,
} from "./agent/types.ts";

export {
  LocalAgent,
  agentInvokeWorkflowId,
  threadTurnWorkflowId,
  threadTurnOfRun,
  threadTurnRunMetadata,
  THREAD_TURN_RUN_METADATA,
  AGENT_RUN_METADATA,
  type ThreadTurnRef,
} from "./agent/local-agent.ts";
export { THREAD_AGENT_METADATA_KEY } from "./agent/types.ts";
export {
  InvalidForkPointError,
  ThreadExistsError,
  ThreadNotFoundError,
  TurnKeyConflictError,
  ThreadTurnNotFoundError,
} from "./agent/errors.ts";
export { ProminConfigurationError } from "./agent/configuration-error.ts";
export { composeTurnHooks } from "./agent/turn-middleware.ts";
export { promin, ProminBuilder, type ProminApp } from "./agent/application.ts";
export { agent, AgentBuilder } from "./agent/agent-builder.ts";
export type { LocalAgentConfig } from "./agent/local-agent.ts";

export { frameTask } from "./agent/frame-task.ts";

// VersionedRegistry — the one store behind agents, roles, skills, DAGs and
// fragments: immutable versions, an active pointer, compare-and-set writes.
export type {
  VersionedRegistry,
  Versioned,
  VersionInfo,
  VersionTrust,
  RegisterOptions,
  RegisterVersionInput,
  ListVersionedParams,
  VersionedPage,
  RegistryKind,
  FacetQuery,
} from "./versioned-registry/types.ts";
export {
  RegistryConflictError,
  RegistryNotFoundError,
  RegistryInputError,
  isRegistryConflict,
  isRegistryNotFound,
  isRegistryInputError,
  listAllVersioned,
  VERSION_PATTERN,
} from "./versioned-registry/types.ts";
export {
  assertListLimit,
  assertVersionLabel,
  nextActiveVersion,
  pushHistory,
  autoVersionLabel,
  bodyOf,
  sameBody,
  canonicalJson,
  contentHash,
  facetQuery,
  matchesFacets,
  prepareRegister,
} from "./versioned-registry/store-helpers.ts";
export type { PreparedRegister } from "./versioned-registry/store-helpers.ts";
export {
  AGENT_KIND,
  DAG_KIND,
  FRAGMENT_KIND,
  MCP_ENDPOINT_KIND,
  ROLE_KIND,
  SKILL_KIND,
} from "./versioned-registry/kinds.ts";
export {
  InMemoryVersionedRegistry,
  type InMemoryVersionedRegistryConfig,
} from "./versioned-registry/in-memory-versioned-registry.ts";
export {
  InMemoryAgentRegistry,
  InMemoryDagRegistry,
  InMemoryFragmentRegistry,
  InMemoryMcpEndpointRegistry,
  InMemoryRoleRegistry,
  InMemorySkillRegistry,
  type InMemoryRegistryConfig,
} from "./versioned-registry/in-memory-registries.ts";

// AgentRegistry — versioned recipe store.
export type {
  AgentRegistry,
  AgentRecipe,
  AgentRecipeInput,
  AgentFilter,
  RegisteredAgent,
  RegisterAgentInput,
  AgentBackend,
  LocalAgentBackend,
  AgentMetadata,
  AutoCompactRecipe,
  AutoDistillRecipe,
  ContextBudgetRecipe,
  AgentKnowledgeRecipe,
  AgentKnowledgeMode,
  AgentLiveScoringRecipe,
} from "./registry/types.ts";
export { AGENT_DRAFT_ID_PREFIX, DEFAULT_AGENT_METADATA } from "./registry/types.ts";

// RoleRegistry — versioned behavioral-bundle store (persona prompt +
// fragments + tools + skills). An agent binds a role; see ROLE_AGENT_MODEL.
export type {
  RoleRegistry,
  RoleRecipe,
  RoleRecipeInput,
  RoleFilter,
  RegisteredRole,
  RegisterRoleInput,
  RoleDefinition,
  RoleMetadata,
  RoleBinding,
} from "./role/types.ts";
export { DEFAULT_ROLE_METADATA } from "./role/types.ts";
export { resolveRoleBinding, inlineRoleDefinition } from "./role/resolve-role.ts";
export type { ResolveRoleBindingDeps } from "./role/resolve-role.ts";
export { resolveLocalAgent, resolveCredentialRef } from "./registry/resolve-local-agent.ts";
export type { ResolveLocalAgentDeps } from "./registry/resolve-local-agent.ts";
export {
  DEFAULT_REMOTE_REQUEST_TIMEOUT_MS,
  RemoteAgent,
  RemoteThreadSuspendedError,
  RemoteTurnNotRunningError,
} from "./registry/remote-agent.ts";
export type { RemoteAgentConfig, RemotePendingApproval } from "./registry/remote-agent.ts";
export { resolveRemoteAgent } from "./registry/resolve-remote-agent.ts";
export type { RemoteAgentBackend } from "./registry/types.ts";

export { catalogCostRegistry, InMemoryModelCatalog } from "./registry/model-catalog.ts";
export type {
  ModelCatalog,
  ModelCatalogItem,
  SerializedModelCatalogItem,
  ModelCapability,
  ModelCostTier,
} from "./registry/model-catalog.ts";
export { createFileModelCatalog } from "./registry/file-model-catalog.ts";
export type { FileModelCatalogConfig } from "./registry/file-model-catalog.ts";

// SkillRegistry — versioned instruction-block store. Sibling of
// AgentRegistry: an agent recipe references a catalog of skills, the
// resolver injects their description + whenToUse into the system prompt,
// and the model pulls a full body into context on demand via loadSkill.
export type {
  SkillRegistry,
  SkillRecipe,
  SkillRecipeInput,
  SkillFilter,
  RegisteredSkill,
  RegisterSkillInput,
  SkillMetadata,
  SkillRef,
} from "./skills/types.ts";
export { DEFAULT_SKILL_METADATA } from "./skills/types.ts";
export {
  resolveSkillCatalog,
  buildSkillCatalogPrompt,
  skillAllowedByCapabilities,
} from "./skills/resolve-skill-catalog.ts";
export type {
  ResolvedSkillEntry,
  ResolveSkillCatalogParams,
} from "./skills/resolve-skill-catalog.ts";
export { createLoadSkillTool, LOAD_SKILL_TOOL_NAME } from "./skills/load-skill-tool.ts";
export type { LoadSkillToolConfig, LoadSkillOutput } from "./skills/load-skill-tool.ts";

// Prompt fragments — reusable instruction blocks composed into a role
// recipe's system prompt at resolve time. Always-on (vs. skills, which are
// load-on-demand). See packages/zorya/examples/fragments for the curated
// library; resolveLocalAgent reads fragments via the optional `fragments`
// dep (FragmentRegistry).
export type {
  FragmentRegistry,
  FragmentRecipe,
  FragmentFilter,
  RegisteredFragment,
  RegisterFragmentInput,
} from "./fragments/types.ts";
export { FRAGMENT_VERSION_SEPARATOR } from "./fragments/types.ts";
export { parseLayerRef, resolveSystemPrompt } from "./fragments/resolve-prompt.ts";
export type { ResolveSystemPromptParams } from "./fragments/resolve-prompt.ts";
export { parseMarkdownSkill, slugify } from "./skills/parse-markdown-skill.ts";
export type { ParseMarkdownSkillParams } from "./skills/parse-markdown-skill.ts";

// Metrics — pluggable telemetry sink (Counter / Histogram). Default
// no-op so instrumentation has zero cost when unconfigured. Hosts wire
// `createOpenTelemetryAgentMetrics` (any OTel meter, Prometheus through it);
// tests use InMemoryAgentMetrics.
export {
  NoopAgentMetrics,
  InMemoryAgentMetrics,
  staticCostRegistry,
  computeCallCostUsd,
} from "./metrics/types.ts";
export type {
  AgentMetrics,
  Counter,
  Histogram,
  MetricLabels,
  ModelCostRates,
  ModelCostRegistry,
} from "./metrics/types.ts";
export { recordChat, recordTool, recordApproval } from "./metrics/instrument.ts";
export type { RecordApprovalArgs, RecordChatArgs, RecordToolArgs } from "./metrics/instrument.ts";

// Network — peer discovery + delegation (findAgent, callAgent). Opt-in
// per recipe via `backend.network`. See packages/agent/src/lib/network/types.ts.
export {
  DEFAULT_NETWORK,
  NetworkPermissionError,
  matchesNetworkScope,
  networksOverlap,
  peerVisible,
} from "./network/types.ts";
export type { NetworkRecipe, NetworkScope, NetworkScopeObject, PeerView } from "./network/types.ts";
export type {
  NetworkCallAuthorizer,
  NetworkCallerScope,
  NetworkRuntimeDeps,
} from "./network/runtime.ts";
export { createFindAgentTool, createCallAgentTool } from "./network/runtime.ts";

// Instance — long-lived agent instances keyed by (registeredAgentId, namespace, ownerId).
// Class/instance: RegisteredAgent is the recipe, AgentInstance is the live
// thing with its own state. The actual chat state stays in MemoryStore under
// `resourceId = instance.id`. See packages/agent/src/lib/instance/types.ts.
export { composeAgentInstanceId } from "./instance/types.ts";
export type {
  AgentInstance,
  AgentInstanceRegistry,
  CreateAgentInstanceInput,
  ListAgentInstancesParams,
  UpdateAgentInstancePatch,
} from "./instance/types.ts";
export { InMemoryAgentInstanceRegistry } from "./instance/in-memory-agent-instance-registry.ts";
export type { InMemoryAgentInstanceRegistryConfig } from "./instance/in-memory-agent-instance-registry.ts";
export { wipeAgentInstance } from "./instance/wipe.ts";
export type { WipeAgentInstanceResult } from "./instance/wipe.ts";

// Discovery — scan folders for agent recipes, skills and prompt fragments
// and reconcile them into their registries (one shared reconcile + loop).
export {
  applyDiscovered,
  FILE_SOURCE,
  DEFAULT_SYNC_AFTER_MISSES,
  type SyncMissTracking,
} from "./discovery/apply-discovered.ts";
export type { ApplyDiscoveredParams, ApplyDiscoveredResult } from "./discovery/apply-discovered.ts";
export { startScanLoop } from "./discovery/scan-loop.ts";
export type { ScanLoopConfig, ScanLoopHandle, ScanLoopTick } from "./discovery/scan-loop.ts";
export {
  AgentScanner,
  applyDiscoveredAgents,
  startAgentScanLoop,
} from "./discovery/agent-scanner.ts";
export type {
  AgentScannerOptions,
  AgentScanResult,
  ApplyDiscoveredAgentsParams,
  AgentScanLoopOptions,
} from "./discovery/agent-scanner.ts";
export {
  SkillScanner,
  applyDiscoveredSkills,
  startSkillScanLoop,
} from "./discovery/skill-scanner.ts";
export type {
  SkillScannerOptions,
  SkillScanResult,
  ApplyDiscoveredSkillsParams,
  SkillScanLoopOptions,
} from "./discovery/skill-scanner.ts";
export {
  FragmentScanner,
  applyDiscoveredFragments,
  startFragmentScanLoop,
} from "./discovery/fragment-scanner.ts";
export type {
  FragmentSpec,
  FragmentScannerOptions,
  FragmentScanResult,
  ApplyDiscoveredFragmentsParams,
  FragmentScanLoopOptions,
} from "./discovery/fragment-scanner.ts";
export {
  CODE_SOURCE,
  McpEndpointScanner,
  applyDiscoveredMcpEndpoints,
  registerMcpEndpointDefinitions,
  startMcpEndpointScanLoop,
} from "./discovery/mcp-endpoint-scanner.ts";
export type {
  RegisterMcpEndpointDefinitionsParams,
  McpEndpointSpec,
  McpEndpointScannerOptions,
  McpEndpointScanResult,
  ApplyDiscoveredMcpEndpointsParams,
  McpEndpointScanLoopOptions,
} from "./discovery/mcp-endpoint-scanner.ts";

// ThreadLeaseStore — coordination primitive for horizontally-scaled
// agent runtimes. AgentTurnGate exposes strict-mode policy on top.
export type {
  LeaseStore,
  ThreadLeaseKey,
  ThreadLease,
  AcquireResult,
  RenewResult,
} from "./lease/types.ts";
export {
  InMemoryLeaseStore,
  type InMemoryLeaseStoreConfig,
} from "./lease/in-memory-lease-store.ts";
export {
  AgentTurnGate,
  type AgentTurnGateConfig,
  type AgentTurnPolicy,
  type AcquireParams as AgentTurnAcquireParams,
  type RunParams as AgentTurnRunParams,
  type HeldTurnLease,
  type TurnFence,
  TurnInProgressError,
  TurnLeaseLostError,
  DEFAULT_TURN_LEASE_TTL_MS,
} from "./lease/agent-turn-gate.ts";

// RemoteDeploymentRegistry — tracks live remote Zorya deployments that
// have self-registered to expose RemoteAgentBackend recipes here.
// Mirrors the WorkerRegistry pattern (heartbeat + TTL + sweep).
export type {
  RemoteDeploymentRegistry,
  RegisterDeploymentInput,
  RegisteredDeployment,
  RemoteDeploymentAuth,
} from "./remote-deployments/types.ts";
export { DEFAULT_DEPLOYMENT_TTL_MS } from "./remote-deployments/types.ts";
export {
  InMemoryRemoteDeploymentRegistry,
  type InMemoryRemoteDeploymentRegistryConfig,
} from "./remote-deployments/in-memory-remote-deployment-registry.ts";

// SecretsStorage — scoped secret storage (global / namespace / resource)
// for the multi-tenant path (BYOK, MCP credentialRef, etc.).
// `SecretScope` is exported as both a type AND a const (with builders)
// — the single `export {}` carries both.
export type { SecretsStorage, ResolvedSecret } from "./secrets/types.ts";
export { SecretScope } from "./secrets/types.ts";
export { InMemorySecretsStorage } from "./secrets/in-memory-secrets-storage.ts";
export {
  MountedSecretsStorage,
  SecretReadOnlyError,
  type MountedSecretsStorageConfig,
} from "./secrets/mounted-secrets-storage.ts";
export {
  LayeredSecretsStorage,
  type LayeredSecretsStorageConfig,
} from "./secrets/layered-secrets-storage.ts";

// Audit log — durable record of elevated (cross-scope) tool calls.
export type {
  ToolAuditEntry,
  ToolAuditPhase,
  ToolAuditRecord,
  ToolAuditLogger,
} from "./tool-audit/types.ts";
export {
  InMemoryToolAuditLogger,
  type InMemoryToolAuditLoggerConfig,
} from "./tool-audit/in-memory-tool-audit-logger.ts";

// MCP integration — connect agents to Model Context Protocol servers.
export type {
  BaseMcpServerConfig,
  McpCallOptions,
  McpClient,
  McpContentBlock,
  McpHttpServerRecipe,
  McpOAuthProvider,
  McpOAuthProviderFactory,
  McpPromptArgument,
  McpPromptDefinition,
  McpPromptMessage,
  McpPromptResult,
  McpResourceContent,
  McpResourceDefinition,
  McpResourceTemplateDefinition,
  McpServerConfig,
  McpServerRecipe,
  McpServerRefRecipe,
  McpToolDefinition,
  McpToolOrigin,
  McpToolResult,
  StdioMcpServerConfig,
  HttpMcpServerConfig,
} from "./mcp/types.ts";
export {
  DEFAULT_MCP_MAX_CONCURRENT_CALLS,
  DEFAULT_MCP_MAX_TOOLS,
  DEFAULT_MCP_TIMEOUT_MS,
  MCP_RECIPE_SERVER_NAME,
  RECIPE_MCP_MAX_TOOLS,
} from "./mcp/types.ts";
export {
  createMcpTools,
  displayToolName,
  MAX_MCP_DESCRIPTION_CHARS,
  MAX_MCP_RESULT_CHARS,
  MAX_MCP_SCHEMA_CHARS,
  MAX_MCP_SERVER_SCHEMA_CHARS,
  MAX_MCP_TOOL_NAME_CHARS,
  type McpSkipCode,
  type McpToolSet,
  type SkippedMcpTool,
} from "./mcp/mcp-tools.ts";
export { mcpToolName, PROVIDER_TOOL_NAME } from "./mcp/mcp-tool-name.ts";
export {
  completeMcpOAuth,
  connectMcpClient,
  createMcpTransport,
  DEFAULT_MCP_MAX_RESPONSE_BYTES,
  MAX_LISTED_MCP_ITEMS,
  MAX_LISTED_TOOLS,
  MAX_MCP_LIST_PAGES,
  MAX_TOOL_LIST_PAGES,
  McpResponseTooLargeError,
} from "./mcp/mcp-client.ts";
export {
  MAX_STDIO_MESSAGE_BYTES,
  ProcessGroupStdioTransport,
  type ProcessGroupStdioTransportConfig,
} from "./mcp/mcp-stdio-transport.ts";
export { McpInputValidators, sanitizeValidationSchema } from "./mcp/mcp-schema-validator.ts";
export {
  McpCapabilityUnsupportedError,
  McpClientPool,
  McpCredentialRotatedError,
  McpPoolClosedError,
  mcpPoolKey,
  type McpClientPoolConfig,
  type McpConnect,
  type McpServerHandle,
} from "./mcp/mcp-client-pool.ts";
export {
  loadMcpToolsFromRecipe,
  mcpRecipeProblems,
  McpRecipeError,
  resolveMcpCredential,
  resolveMcpServerRecipes,
  type LoadMcpToolsFromRecipeParams,
  type McpCallerScope,
  type McpRecipePolicy,
  type ResolvedMcpCredential,
} from "./mcp/load-mcp-tools-from-recipe.ts";

// MCP endpoints — host tools, agents and workflows served over MCP (the
// server side of ./mcp).
export {
  MCP_ENDPOINT_ID_PATTERN,
  MCP_ENDPOINT_TOOL_NAME,
  MCP_ENDPOINT_WORKFLOW_STATUS_SUFFIX,
  mcpEndpointBindingRef,
  type McpEndpointAgentBinding,
  type McpEndpointAgentHost,
  type McpEndpointAgentInfo,
  type McpEndpointAgentRunParams,
  type McpEndpointAgentRunResult,
  type McpEndpointBinding,
  type McpEndpointBindingKind,
  type McpEndpointFilter,
  type McpEndpointMetadata,
  type McpEndpointPendingApproval,
  type McpEndpointRecipe,
  type McpEndpointRecipeInput,
  type McpEndpointRegistry,
  type McpEndpointResolvedTool,
  type McpEndpointSkipCode,
  type McpEndpointSkippedTool,
  type McpEndpointToolBinding,
  type McpEndpointToolSource,
  type McpEndpointWorkflowBinding,
  type McpEndpointWorkflowCallParams,
  type McpEndpointWorkflowHost,
  type McpEndpointWorkflowInfo,
  type McpEndpointWorkflowRun,
  type RegisteredMcpEndpoint,
  type RegisterMcpEndpointInput,
  type ResolvedMcpEndpointTools,
} from "./mcp-endpoint/types.ts";
export {
  compileMcpEndpoint,
  isMcpEndpointDefinition,
  mcpEndpoint,
  splitMcpEndpointTools,
  type CompiledMcpEndpoint,
  type McpEndpointAgentEntry,
  type McpEndpointDefinition,
  type McpEndpointDefinitionInput,
  type McpEndpointToolEntry,
  type McpEndpointWorkflowEntry,
} from "./mcp-endpoint/define-mcp-endpoint.ts";
export { McpEndpointPrivateTools } from "./mcp-endpoint/mcp-endpoint-private-tools.ts";
export { McpEndpoint, McpEndpointBuilder } from "./mcp-endpoint/mcp-endpoint-builder.ts";
export {
  mergeToolSources,
  readToolSource,
  resolveMcpEndpointTools,
  type ResolveMcpEndpointToolsParams,
} from "./mcp-endpoint/resolve-mcp-endpoint-tools.ts";
export { connectMcpEndpointInProcess } from "./mcp-endpoint/connect-mcp-endpoint.ts";
export {
  createMcpAgentTool,
  createMcpWorkflowTools,
  DEFAULT_MCP_ENDPOINT_AGENT_WAIT_MS,
  DEFAULT_MCP_ENDPOINT_MAX_WAIT_MS,
  DEFAULT_MCP_ENDPOINT_WAIT_POLL_MS,
  MAX_MCP_ENDPOINT_AGENT_MESSAGE_CHARS,
  waitForMcpWorkflowRun,
  type McpEndpointAgentRunning,
} from "./mcp-endpoint/mcp-endpoint-target-tools.ts";
export {
  DEFAULT_MCP_ENDPOINT_TOOL_TIMEOUT_MS,
  handleMcpEndpointRequest,
  type HandleMcpEndpointRequestParams,
} from "./mcp-endpoint/mcp-endpoint-handler.ts";

export {
  tool,
  createScopedTool,
  createElevatedTool,
  filterToolsByCapability,
  ToolConflictError,
} from "./tool.ts";
export { agentToolJsonSchema, normalizeToolJsonSchema } from "./tool-json-schema.ts";
export type { AgentAbility } from "./ability/ability.ts";
export { mayNeedApproval } from "./tool.ts";
export type {
  AgentTool,
  ApprovalRequirement,
  ToolPolicy,
  ToolVerdict,
  NamedToolBuilder,
  DescribedToolBuilder,
  ToolDefinitionBuilder,
  ApprovalDecision,
  AutoApprove,
  ClientEffect,
  ScopedToolContext,
  ElevatedToolContext,
  ScopedToolConfig,
  ElevatedToolConfig,
  ScopedToolSecretsConfig,
  ScopedToolMemoryConfig,
  ScopedMemory,
  ToolScope,
  ToolExecuteContext,
  ToolRevalidation,
  ToolWriter,
} from "./tool.ts";

export { DEFAULT_CLIENT_CONTEXT_MAX_CHARS } from "./agent/client-context.ts";
export type { ClientContextConfig } from "./agent/client-context.ts";
export { SEARCH_TOOL_NAME, searchTools } from "./tool-search.ts";
export type { ToolSearchConfig } from "./tool-search.ts";
export { buildToolDefs, createFileToolRegistry } from "./tool-registry.ts";
export type { ToolRegistry, FileToolRegistryConfig } from "./tool-registry.ts";

export {
  DefaultAgentToolCatalog,
  listMcpToolCatalog,
  type AgentToolCatalog,
  type McpCatalogSource,
  type ToolCatalogEntry,
  type ToolCatalogError,
  type ToolCatalogErrorCode,
  type ToolCatalogListing,
  type ToolCatalogSource,
  type DefaultAgentToolCatalogConfig,
} from "./tool-catalog.ts";

// Tool catalog history — durable audit trail of catalogued tools over time.
export type {
  ToolHistorySourceKind,
  ToolObservation,
  ToolHistoryRecord,
  ToolHistoryQuery,
  ToolHistoryStore,
} from "./tool-history/types.ts";
export {
  InMemoryToolHistoryStore,
  type InMemoryToolHistoryStoreConfig,
} from "./tool-history/in-memory-tool-history-store.ts";
export {
  AgentToolCatalogHistory,
  type AgentToolCatalogHistoryConfig,
  toObservation,
} from "./tool-history/agent-tool-catalog-history.ts";

export {
  reconcileToolReferences,
  type RecipeToolRefHealth,
  type OrphanToolEntry,
  type ToolRefReport,
  type ReconcileToolReferencesDeps,
} from "./reconcile-tool-refs.ts";

export { combineProcessors } from "./processors.ts";
export type { ProcessorsConfig, ProcessorContext } from "./processors.ts";

export { createWriteToolTool } from "./tools/write-tool.ts";
export type { WriteToolConfig } from "./tools/write-tool.ts";

export { createLayeredMemoryTool } from "./tools/layered-memory-tools.ts";
export type { LayeredMemoryToolConfig } from "./tools/layered-memory-tools.ts";

// Durable scheduler tool — agents create cron / interval schedules that
// re-fire the agent (or a peer) when they trigger. Pairs with the
// dispatchAgentSchedule helper for the host's scheduler-loop fireOverride.
export { findAgentApprovalThread, listPendingSignals } from "./approvals/list-pending-signals.ts";
export type {
  AgentApprovalThread,
  PendingSignal,
  ListPendingSignalsParams,
} from "./approvals/list-pending-signals.ts";
export {
  APPROVE_SIGNAL_PREFIX,
  isApprovalSignal,
  composeApprovalSignal,
  parseApprovalSignal,
} from "./approvals/approve-signal.ts";
// Pending-approval index — thread turns suspended on a tool approval,
// keyed by (namespace, thread, tool call).
export type {
  PendingApprovalStore,
  PendingApproval,
  PendingApprovalBoundary,
  PendingApprovalKey,
  PendingApprovalStatus,
  RecordPendingApprovalParams,
  DecidePendingApprovalParams,
  DecidePendingApprovalResult,
  ListPendingApprovalsParams,
} from "./approvals/pending-approval-store.ts";
export {
  snapshotPendingApprovalBoundary,
  ApprovalBoundaryConflictError,
  ApprovalNotFoundError,
  ApprovalNotReadyError,
  ApprovalAlreadyDecidedError,
  ApprovalExpiredError,
  ThreadAwaitingApprovalError,
} from "./approvals/pending-approval-store.ts";
export {
  InMemoryPendingApprovalStore,
  type InMemoryPendingApprovalStoreConfig,
} from "./approvals/in-memory-pending-approval-store.ts";

export { createDurableSchedulerTools } from "./tools/durable-scheduler-tool.ts";
export type {
  DurableSchedulerToolDeps,
  DurableSchedulerTools,
} from "./tools/durable-scheduler-tool.ts";
export { inProcessSchedulerClient, httpSchedulerClient } from "./tools/scheduler-client.ts";
export type {
  SchedulerClient,
  SchedulerClientScope,
  SchedulerCreateInput,
  SchedulerCreateResult,
  SchedulerSummary,
  InProcessSchedulerClientConfig,
  HttpSchedulerClientConfig,
} from "./tools/scheduler-client.ts";
export {
  agentScheduleRecoveryTarget,
  dispatchAgentSchedule,
  isAgentSchedule,
  startAgentSchedule,
} from "./tools/dispatch-agent-schedule.ts";
export type {
  AgentScheduleMetadata,
  DispatchAgentScheduleDeps,
  DispatchAgentScheduleResult,
  StartedAgentSchedule,
  ScheduleFireContext,
} from "./tools/dispatch-agent-schedule.ts";

export { createLlmTool } from "./tools/llm-tool.ts";
export type { LlmToolConfig } from "./tools/llm-tool.ts";

export {
  createFilesystemTools,
  createReadFileTool,
  createWriteFileTool,
  createListDirTool,
  createStatTool,
  safePath,
  writeFileAtomic,
} from "./tools/filesystem-tools.ts";
export type {
  FilesystemToolsConfig,
  FilesystemTools,
  WriteFileAtomicResult,
} from "./tools/filesystem-tools.ts";

export { createShellTool, DEFAULT_INHERITED_ENV } from "./tools/shell-tool.ts";
export type { ShellToolConfig } from "./tools/shell-tool.ts";

export { createFetchUrlTool, createWebSearchTool, fetchUrl, webSearch } from "./tools/web-tools.ts";
export type { FetchUrlToolConfig, WebToolsConfig } from "./tools/web-tools.ts";

export { isPublicAddress } from "./outbound/address-ranges.ts";
export { checkOutboundUrl } from "./outbound/outbound-policy.ts";
export type {
  OutboundPolicy,
  OutboundRejection,
  OutboundUrlCheck,
} from "./outbound/outbound-policy.ts";
export {
  OutboundRequestError,
  createOutboundFetch,
  outboundFetch,
} from "./outbound/outbound-fetch.ts";
export type {
  OutboundErrorCode,
  OutboundFetchOptions,
  OutboundFetchTransport,
  OutboundResponse,
} from "./outbound/outbound-fetch.ts";

export type {
  LLMProvider,
  LLMChatParams,
  LLMToolChoice,
  LLMResponse,
  LLMStreamChunk,
  LLMToolDefinition,
  LLMUsage,
  LLMFinishReason,
  RateLimitHint,
} from "./llm-provider.ts";

// Message content — text, image and file parts.
export {
  Base64MediaSourceSchema,
  BlobMediaSourceSchema,
  ContentPartSchema,
  FilePartSchema,
  ImagePartSchema,
  MediaSourceSchema,
  MessageContentSchema,
  TextPartSchema,
  UrlMediaSourceSchema,
} from "./content-part.ts";
export {
  contentEquals,
  contentKey,
  contentText,
  describeContent,
  estimateContentTokens,
  FILE_TOKEN_ESTIMATE,
  filePart,
  hasMediaParts,
  IMAGE_TOKEN_ESTIMATE,
  imagePart,
  inlineMediaBytes,
  mediaParts,
  mediaPlaceholder,
  prependText,
  textPart,
} from "./content-text.ts";
export type { BlobPartSource } from "./content-text.ts";
export {
  BlobBytesCache,
  blobResolvingLLM,
  DEFAULT_BLOB_CACHE_BYTES,
  DEFAULT_OFFLOAD_MIN_BYTES,
  offloadInlineMedia,
  offloadMessagesMedia,
  resolveBlobMedia,
} from "./blob-media.ts";
export type {
  Base64MediaSource,
  BlobMediaSource,
  ContentPart,
  FilePart,
  ImagePart,
  MediaPart,
  MediaSource,
  MessageContent,
  TextPart,
  UrlMediaSource,
} from "./content-part.ts";

export type {
  Message,
  SystemMessage,
  UserMessage,
  AssistantMessage,
  ToolResultMessage,
  ToolCall,
  ThinkingBlock,
} from "./message.ts";

export { anthropic } from "./adapters/anthropic.ts";
export type { AnthropicOptions } from "./adapters/anthropic.ts";

export { openai, OPENAI_CONTENT_SUPPORT } from "./adapters/openai.ts";
export type { OpenAIOptions } from "./adapters/openai.ts";

export { gemini, GEMINI_CONTENT_SUPPORT } from "./adapters/gemini.ts";
export type { GeminiOptions } from "./adapters/gemini.ts";

export { openaiEmbedding } from "./adapters/openai-embedding.ts";
export type { OpenAIEmbeddingOptions } from "./adapters/openai-embedding.ts";

export { voyageEmbedding } from "./adapters/voyage-embedding.ts";
export type { VoyageEmbeddingOptions } from "./adapters/voyage-embedding.ts";

export { routerLLM, twoSpeedLLM, isToolResultStep } from "./adapters/router-llm.ts";
export type { LLMRoute, TwoSpeedLLMConfig } from "./adapters/router-llm.ts";

export { resilientLLM, ALL_LLM_ERROR_CLASSES } from "./adapters/resilient-llm.ts";
export type { ResilientLLMPolicy } from "./adapters/resilient-llm.ts";
export { classifyLLMError } from "./adapters/llm-error-classification.ts";
export type { LLMErrorClass } from "./adapters/llm-error-classification.ts";
export {
  LLMHttpError,
  LLMTimeoutError,
  LLMStreamInterruptedError,
  LLMConnectionError,
  DEFAULT_LLM_REQUEST_TIMEOUT_MS,
  parseToolArguments,
  parseRetryAfterMs,
} from "./adapters/llm-http.ts";
export type { LLMHttpOptions, LLMFetch } from "./adapters/llm-http.ts";
export { rateLimitHintFromHeaders } from "./adapters/rate-limit-headers.ts";
export {
  assertMediaSupported,
  COMMON_IMAGE_MEDIA_TYPES,
  sendableSource,
  UnsupportedContentError,
} from "./adapters/content-support.ts";
export type { ContentSupport, MediaSupport } from "./adapters/content-support.ts";
export { mediaAfterToolResults, withSendableMedia } from "./adapters/tool-media.ts";

export { rotatingLLM } from "./adapters/rotating-llm.ts";
export type { RotatingLLMOptions, RotatingLLMStrategy } from "./adapters/rotating-llm.ts";

export { InMemoryCapacityStore } from "./adapters/capacity-store.ts";
export type { CapacityStore, InMemoryCapacityStoreConfig } from "./adapters/capacity-store.ts";

export { openaiResponses, OPENAI_RESPONSES_CONTENT_SUPPORT } from "./adapters/openai-responses.ts";
export type { OpenAIResponsesOptions } from "./adapters/openai-responses.ts";

export { ollama, OLLAMA_CONTENT_SUPPORT } from "./adapters/ollama.ts";
export type { OllamaOptions } from "./adapters/ollama.ts";

export { llamacpp, LLAMACPP_CONTENT_SUPPORT } from "./adapters/llamacpp.ts";
export type { LlamaCppOptions } from "./adapters/llamacpp.ts";

export { SystemWallClock, FakeWallClock } from "@promin/workflow";
export type { WallClock, TimerHandle } from "@promin/workflow";
export { executeToolCall, redactPriorThinkingBlocks } from "./agent-shared.ts";
export type {
  ExecuteToolCallOptions,
  LlmRetryInfo,
  LlmRetryOptions,
  RateLimiter,
} from "./agent-shared.ts";

export {
  estimateMessageTokens,
  TURN_SUMMARY_PROMPT,
  TURN_SUMMARY_SOURCE,
} from "./turn-compaction.ts";
export type { TurnCompactionConfig } from "./turn-compaction.ts";

// Agent run trace — turn-structured tree from stored messages.
export { buildAgentTrace, TURN_TRACE_META_KEY, turnTraceOf } from "./trace.ts";
export {
  createOpenTelemetryAgentTraceExporter,
  DEFAULT_TRACE_EXPORT_TIMEOUT_MS,
} from "./trace-export.ts";
export type {
  AgentTraceContext,
  AgentTraceExport,
  AgentTraceExporter,
  OpenTelemetryAgentTraceOptions,
  OpenTelemetrySpanLike,
  OpenTelemetrySpanOptionsLike,
  OpenTelemetryTracerLike,
} from "./trace-export.ts";
// Observability: GenAI semantic conventions, opt-in content capture, OTel metrics.
export {
  GEN_AI_ATTRIBUTES,
  GEN_AI_DURATION_BUCKETS_S,
  GEN_AI_METRICS,
  GEN_AI_OPERATIONS,
  GEN_AI_SEMCONV_VERSION,
  GEN_AI_SPAN_NAMES,
  GEN_AI_TOKEN_TYPES,
  GEN_AI_TOKEN_USAGE_BUCKETS,
  GEN_AI_TOOL_TYPE_FUNCTION,
  PROMIN_AGENT_ATTRIBUTES,
  PROMIN_AGENT_METRICS,
  PROMIN_AGENT_SPAN_NAMES,
  genAiInputTokens,
  genAiProviderName,
  type MetricSpec,
} from "./observability/gen-ai-conventions.ts";
export {
  ContentRecorder,
  DEFAULT_CONTENT_MAX_LENGTH,
  DEFAULT_CONTENT_MAX_MESSAGES_LENGTH,
  SECRET_TOOL_RESULT_PLACEHOLDER,
  type AgentContentCaptureOptions,
  type CapturedContentKind,
  type TurnContent,
  type TurnLlmCallContent,
  type TurnToolCallContent,
} from "./observability/content-capture.ts";
export {
  createOpenTelemetryAgentMetrics,
  type OpenTelemetryAgentMetricsOptions,
} from "./observability/otel-agent-metrics.ts";
export type {
  TurnSpan,
  TurnTrace,
  TurnTraceUsage,
  AgentTrace,
  TraceNode,
  TraceTurnNode,
  TraceUserNode,
  TraceAssistantNode,
  TraceToolCallNode,
  TraceSystemNode,
  TraceSummary,
} from "./trace.ts";

// Agentic DAG — operator-authored multi-agent execution graph.
export { pickPath } from "./dag/dag-helpers.ts";
export { evaluateCondition, conditionDepth, MAX_CONDITION_DEPTH } from "./dag/conditions.ts";
export {
  DagRecipeSchema,
  readStoredRecipe,
  recipeIssues,
  NODE_ID_PATTERN,
} from "./dag/recipe-schema.ts";
export { validateDag, topologicalOrder } from "./dag/validate.ts";
export { AgentRefusedError, DagValidationError, isAgentRefusal } from "./dag/types.ts";
export { applyTransform, TransformError } from "./dag/transform.ts";
export {
  compileOutputSchema,
  extractJson,
  MAX_OUTPUT_SCHEMA_BYTES,
  OutputSchemaError,
  schemaInstruction,
} from "./dag/output-schema.ts";
export { createRegistryAgentResolver } from "./dag/registry-agent-resolver.ts";
export type {
  AgentResolver,
  AgenticDagRecipe,
  DagGraph,
  DagRecipe,
  DagFilter,
  DagRegistry,
  RegisteredDag,
  RegisterDagInput,
  DagRunScope,
  DagNode,
  DagNodeStats,
  DagParentFrame,
  ApprovalNode,
  DecideNode,
  DecisionModelRef,
  SubDagNode,
  AgentNode,
  ForEach,
  Repeat,
  TransformNode,
  TransformOp,
  NodeBase,
  DagEdge,
  NodeInputSource,
  Condition,
  ConditionScalar,
} from "./dag/types.ts";
export { childRunId, nodeKey } from "./dag/runners/env.ts";
export type { AttemptOutcome, AttemptParams, NodeRunEnv, RunAttempt } from "./dag/runners/env.ts";
export { runAgentAttempt } from "./dag/runners/agent-attempt.ts";
export { runSubDagAttempt } from "./dag/runners/sub-dag-attempt.ts";
export { runDecide } from "./dag/runners/decide.ts";
export { DAG_APPROVAL_TOOL_NAME, runApproval } from "./dag/runners/approval.ts";
export {
  createDagWorkflow,
  DAG_WORKFLOW_NAME,
  dagNodeRunId,
  MAX_CHILD_RUNS,
  MAX_DAG_DEPTH,
} from "./dag/durable-executor.ts";
export type {
  DurableDagInput,
  DurableDagOutput,
  CreateDagWorkflowConfig,
  DagUsageRecorder,
} from "./dag/durable-executor.ts";

// Typed decision providers.
export { checkAnswers, DecisionAnswerError } from "./decision/types.ts";
export type {
  DecisionAnswer,
  DecisionProvider,
  DecisionQuestion,
  DecisionRequest,
  DecisionResult,
  ProbabilitySource,
} from "./decision/types.ts";
export {
  createSystemOneDecisionProvider,
  DEFAULT_DECISION_TIMEOUT_MS,
} from "./decision/system-one-provider.ts";
export type { SystemOneOptions } from "./decision/system-one-provider.ts";
export { decideWithRetry } from "./decision/decide-with-retry.ts";
export { createLlmDecisionProvider, DECIDE_TOOL_NAME } from "./decision/llm-decision-provider.ts";
export {
  createCatalogDecisionResolver,
  DecisionModelRefusedError,
  InMemoryDecisionModelCatalog,
} from "./decision/decision-model-catalog.ts";
export type {
  DecisionModelCatalogItem,
  DecisionResolver,
  ResolvedDecisionModel,
} from "./decision/decision-model-catalog.ts";

// Coding workspaces — a repository in a sandbox that survives its loss
export { Workspace, type WorkspaceConfig, type WorkspaceEvent } from "./workspace/workspace.ts";
export {
  createWorkspaceTools,
  type WorkspaceSet,
  type WorkspaceToolsConfig,
} from "./workspace/workspace-tools.ts";
export { sharedRepositorySetup } from "./workspace/shared-repository.ts";
export { SCRATCH_COMMIT, scratchWorkspaceSetup } from "./workspace/scratch.ts";
export { InMemoryWorkspaceStore } from "./workspace/in-memory-workspace-store.ts";
export {
  SandboxLostError,
  StaleWorkspaceError,
  type SandboxCommand,
  type KeptFile,
  type WorkspaceRecord,
  type WorkspaceSandboxHost,
  type WorkspaceStore,
} from "./workspace/types.ts";

// Files of a conversation: what people attach and what the agent makes.
export {
  AgentFiles,
  DEFAULT_FILE_CHUNK_BYTES,
  FileTooLargeError,
  formatBytes,
  mediaTypeOf,
  safeFileName,
  type AgentFilesConfig,
  type FileContent,
} from "./files/agent-files.ts";
export { InMemoryAgentFileStore } from "./files/in-memory-agent-file-store.ts";
export type { AgentFile, AgentFileStore, FileThread } from "./files/types.ts";

// Background jobs: work that outlives the turn and reports back to its thread.
export { AgentJobWorker, type AgentJobWorkerConfig } from "./jobs/agent-job-worker.ts";
export { InMemoryAgentJobStore } from "./jobs/in-memory-agent-job-store.ts";
export {
  JobFailedError,
  JobLostError,
  type AgentJob,
  type AgentJobContext,
  type AgentJobHandler,
  type AgentJobOutcome,
  type AgentJobStatus,
  type AgentJobStore,
  type NewAgentJob,
} from "./jobs/types.ts";
export { AgentJobs, describeJob, type AgentJobsConfig } from "./jobs/jobs-ability.ts";
export { createCommandJobs, type CommandJobsConfig } from "./jobs/command-jobs.ts";

// Abilities to build a general agent from.
export {
  Sandboxes,
  type SandboxesConfig,
  type SandboxSnapshot,
  type SandboxSpec,
} from "./workspace/sandboxes.ts";
export { createFilesAbility } from "./files/files-ability.ts";
export {
  catalogModel,
  createModelCatalog,
  type CatalogModel,
  type ModelCatalogConfig,
  type ModelOutput,
  type ModelRunContext,
} from "./models/model-catalog.ts";
export {
  createLessonsAbility,
  InMemoryLessonStore,
  type Lesson,
  type LessonStore,
} from "./lessons/lessons.ts";
export { createSkillsAbility } from "./skills/skills-ability.ts";
export { createMcpAbility, type McpAbilityConfig } from "./mcp/mcp-ability.ts";
export { createAccessPolicy, type AccessRule } from "./policy/access-policy.ts";

// Hosts: an agent that answers in the threads of a channel.
export {
  AgentHost,
  reportJobsTo,
  type AgentHostConfig,
  type AgentHostEvent,
} from "./host/agent-host.ts";
export { InMemoryAgentInbox } from "./host/in-memory-agent-inbox.ts";
export type {
  AgentChannel,
  AgentInbox,
  ApprovalRequest,
  ChannelInput,
  ChannelOutcome,
  ChannelTurn,
  HostNotice,
  InboxItem,
} from "./host/types.ts";
export { createHttpModel, HttpModelSchema, type HttpModelConfig } from "./models/http-model.ts";
