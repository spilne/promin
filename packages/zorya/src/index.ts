// Public API exports

export { ZoryaServer } from "./server/server.ts";
export { ZoryaServerBuilder, zorya } from "./server/server-builder.ts";
export { createZoryaFetchHandler, createZoryaNodeHandler } from "./server/http-adapters.ts";
export { createZoryaOpenApiDocument, type ZoryaOpenApiOptions } from "./server/openapi.ts";
export {
  PROMETHEUS_METRICS_PATH,
  REQUEST_ID_CONTEXT_KEY,
  TRACE_AWARE_LOGGER,
  ZORYA_INSTRUMENTATION_SCOPE,
  activeRequestId,
  activeTraceIds,
  createJsonLogger,
  createZoryaObservability,
  isZoryaObservability,
  type ZoryaMetricsOptions,
  type ZoryaObservability,
  type ZoryaObservabilityOptions,
} from "./server/observability/zorya-observability.ts";
export {
  PROMETHEUS_CONTENT_TYPE,
  PrometheusRegistry,
  prometheusMetricName,
  type PrometheusRegistryOptions,
} from "./server/observability/prometheus-registry.ts";
export { REQUEST_ID_HEADER } from "./server/observability/request-context.ts";
export {
  CoreChannelRuntime,
  InMemoryChannelStateStore,
  channelCorrelationId,
  channelThreadId,
  type ChannelConversationKind,
  type ChannelEventClaimResult,
  type ChannelEventCompletionStatus,
  type ChannelEventRetryableStatus,
  type ChannelEventTerminalStatus,
  type ChannelIdentityKey,
  type ChannelInboundEvent,
  type ChannelKnowledgeAudience,
  type ChannelRuntimeResult,
  type ChannelSenderKind,
  type ChannelStateStore,
  type ChannelTurnInvocation,
  type ChannelTurnInvoker,
  type CoreChannelRuntimeConfig,
  type InMemoryChannelEventRecord,
  type ZoryaChannelRuntime,
} from "./server/channel-runtime.ts";
export type {
  ExtensionRouteDefinition,
  LlmPolicyDecision,
  LlmPolicyRequest,
  ZoryaChannel,
  ZoryaExtensionRouter,
  ZoryaLlmPolicy,
  ZoryaRetrieverExtension,
  ZoryaRoutesExtension,
  ZoryaServerExtension,
} from "./server/extensions.ts";
export {
  type ZoryaServerConfig,
  type ListenOptions,
  type Logger,
  type ZoryaFetchOptions,
  type RemoteWorkersConfig,
  ZoryaInsecureConfigError,
  DEFAULT_READINESS_TIMEOUT_MS,
  DEFAULT_SHUTDOWN_TIMEOUT_MS,
} from "./server/server-config.ts";
export type { ServiceState, ServiceStatus } from "./server/service-lifecycle.ts";
export {
  provisionZoryaBootstrap,
  type ZoryaBootstrapConfig,
  type ZoryaBootstrapTenant,
} from "./server/bootstrap.ts";
export {
  ZoryaWorkflows,
  LocalWorkflows,
  QueuedWorkflows,
  UnknownWorkflowError,
  UnknownWorkflowVersionError,
  RunCancelledError,
  WorkflowIdConflictError,
  ZoryaClusterConfigError,
  type ZoryaCluster,
  type LocalWorkflowsConfig,
  type RoutedWorkflowsConfig,
  type LocalWorkflowsErrorEvent,
  type LocalWorkflowsErrorSource,
  type QueuedWorkflowsConfig,
  type QueuedWorkflowsErrorEvent,
  type QueuedWorkflowsErrorSource,
  type QueuedMaintenanceReport,
  RunRetention,
  DEFAULT_RETENTION_BATCH_SIZE,
  DEFAULT_RETENTION_INTERVAL_MS,
  type RunRetentionConfig,
  type RunRetentionReport,
  type TriggerOptions,
  type TriggerResult,
} from "./server/services/workflows/index.ts";
export {
  WorkerWakeups,
  DEFAULT_WAKEUP_COALESCE_MS,
  DEFAULT_WAKEUP_FOLLOW_UP_MS,
  DEFAULT_WAKEUP_IDLE_POLL_MS,
  type WakeupSockets,
  type QueuedStartNotice,
  type WorkerWakeupsConfig,
  type RemoteStartGroup,
  type RemoteStartWakeups,
} from "./server/services/worker-wakeups.ts";
export {
  ClusterStartWakeups,
  type ClusterStartWakeupsConfig,
} from "./server/services/cluster-start-wakeups.ts";
export {
  ZoryaScheduler,
  type ZoryaSchedulerConfig,
  type AgentScheduleDispatcher,
  type AgentScheduleStart,
} from "./server/services/scheduler/index.ts";
export {
  ScheduleDispatchError,
  ScheduleDispatchTimeoutError,
  type SchedulerLoopErrorEvent,
  type SchedulerLoopErrorPhase,
} from "./server/services/scheduler-loop.ts";
export {
  ZoryaAgents,
  RetainedSubagents,
  RetainedSubagentError,
  RETAINED_AGENT_WORKFLOW,
  retainedSubagentTools,
  RETAINED_SUBAGENT_TOOL_NAMES,
  type ZoryaAgentsConfig,
  type ZoryaAgentsScanConfig,
  type RetainedSubagentsConfig,
  type RetainedExecutionSecurityConfig,
  type RetainedParent,
  type RetainedChildHandle,
  AgentTurnRecovery,
  DEFAULT_TURN_RECOVERY_CONCURRENCY,
  DEFAULT_TURN_RECOVERY_GRACE_MS,
  DEFAULT_TURN_RECOVERY_INTERVAL_MS,
  AGENT_RUN_INTERRUPTED_ERROR_TAG,
  type AgentTurnRecoveryConfig,
  type AgentTurnRecoveryOptions,
  type TurnRecoveryEvent,
  type TurnRecoveryOutcome,
} from "./server/services/agents/index.ts";
export {
  ZoryaSkills,
  type ZoryaSkillsConfig,
  type ZoryaSkillsScanConfig,
} from "./server/services/skills/index.ts";
export {
  ZoryaMcpEndpoints,
  type ZoryaMcpEndpointsConfig,
  type ZoryaMcpEndpointsScanConfig,
} from "./server/services/mcp-endpoints/index.ts";
export { MCP_RESOURCE_HEADER } from "./server/routes/mcp-endpoints.ts";
export type {
  McpBenchmarkRunsResponse,
  McpBenchmarkStartedResponse,
} from "./server/routes/mcp-benchmarks.ts";
export type {
  McpEndpointCatalogResponse,
  McpEndpointCatalogTool,
  McpEndpointsListResponse,
  McpEndpointToolsResponse,
  McpEndpointToolView,
  McpEndpointVersionsResponse,
} from "./server/routes/mcp-endpoints.ts";
export {
  ZoryaFragments,
  type ZoryaFragmentsConfig,
  type ZoryaFragmentsScanConfig,
} from "./server/services/fragments/index.ts";
export { ZoryaDags, type ZoryaDagsConfig } from "./server/services/dags/index.ts";
export {
  ZoryaEvals,
  DEFAULT_EVAL_MAX_CONCURRENCY,
  EVAL_RUN_WORKFLOW_NAME,
  createEvalRunWorkflow,
  type EvalGateCheck,
  type EvalRunPlan,
  type EvalRunSteps,
  type EvalRunWorkflowInput,
  type EvalRunWorkflowOutput,
  type EvalSuiteSeed,
  type StartEvalRunRefusal,
  type ZoryaEvalsConfig,
  MAX_BENCHMARK_MODELS,
  mcpBenchmarkTargetId,
  type AgentEvalRunInput,
  type BenchmarkModel,
  type McpBenchmarkStarted,
  type McpEndpointEvalRunInput,
  type StartMcpBenchmarkRefusal,
} from "./server/services/evals/index.ts";
export {
  McpServerConfigSchema,
  McpServersConfigSchema,
  parseMcpServersConfig,
  DEFAULT_MCP_LOAD_TIMEOUT_MS,
  ZoryaMcpServers,
  type McpServerSummary,
  type McpServersCatalogResponse,
  type ZoryaMcpServersConfig,
} from "./server/services/mcp/index.ts";
export {
  DEFAULT_MAX_SOURCE_BYTES,
  DEFAULT_MAX_SOURCE_CHARACTERS,
  KNOWLEDGE_BASE_ID_PATTERN,
  KNOWLEDGE_INGESTION_DEFAULTS,
  KnowledgeBaseExistsError,
  KnowledgeBaseNotFoundError,
  KnowledgeInputError,
  KnowledgeSourceImportError,
  KnowledgeSourceNotFoundError,
  ZoryaKnowledgeBases,
  createFileKnowledgeSourceAdapter,
  createUrlKnowledgeSourceAdapter,
  type FileKnowledgeSourceAdapterConfig,
  type KnowledgeBase,
  type KnowledgeBaseCreateInput,
  type KnowledgeBaseSeed,
  type KnowledgeBaseUpdateInput,
  type KnowledgeIngestionConfig,
  type KnowledgeRetrieverFactory,
  type KnowledgeSourceAdapter,
  type KnowledgeSourceInput,
  type KnowledgeSourceSummary,
  type UrlKnowledgeSourceAdapterConfig,
  type ZoryaKnowledgeBasesConfig,
} from "./server/services/knowledge/index.ts";
export {
  BUILDER_WORKFLOW_NAME_PATTERN,
  BUILDER_WORKFLOW_TYPE,
  BuilderWorkflowConflictError,
  BuilderWorkflowInUseError,
  BuilderWorkflowNameTakenError,
  BuilderWorkflowNotFoundError,
  DEFAULT_MAX_BUILDER_STEPS,
  InvalidBuilderWorkflowError,
  ZoryaWorkflowBuilder,
  hashWorkflowContent,
  type BuilderWorkflow,
  type BuilderWorkflowSummary,
  type BuilderWorkflowVersion,
  type PublishResult,
  type WorkflowIssue,
  type ZoryaWorkflowBuilderConfig,
} from "./server/services/workflow-builder/index.ts";
export { Auth, bearerToken, type AuthConfig } from "./server/auth.ts";
export {
  AUTHORIZATION_REASONS,
  OPERATOR_PRINCIPAL,
  ORG_WIDE_NAMESPACE,
  SECURITY_ACTIONS,
  WORKER_PRINCIPAL,
  createApiKeySecurity,
  createSecurityRouteAccessGuard,
  principalRef,
  requestPrincipal,
  requestSecurityContext,
  requestRunSecurityContext,
  selfSecurityContext,
  setRequestPrincipal,
  setRequestSecurityContext,
  RUN_SECURITY_BLOCKED_ERROR_TAG,
  RunExecutionSecurity,
  RunSecurityBlockedError,
  type ApiKeySecurityConfig,
  type AuthenticationRequest,
  type AuthorizationDecision,
  type EffectiveAuthorizationResult,
  type AuthorizationReason,
  type AuthorizationRequest,
  type AuthorizationRequestFor,
  type Authorizer,
  type DashboardLoginIdentity,
  type DashboardLoginProvider,
  type IdentityFilter,
  type IdentityFilterRequest,
  type IdentityResolver,
  type Principal,
  type PrincipalKind,
  type PrincipalRef,
  type RequestAuthenticator,
  type ResolveIdentityRequest,
  type SecurityAction,
  type SecurityAuditEvent,
  type SecurityAuditSink,
  type SecurityContext,
  type SecurityPermission,
  type SecurityPermissionFor,
  type SecurityPlane,
  type SecurityResourceKind,
  type SecurityResourceRef,
  type SecurityRouteAccessGuardConfig,
  type RunExecutionSecurityConfig,
  type RunExecutionSource,
  type ZoryaSecurity,
} from "./server/security/index.ts";
export { RunEventBus } from "./server/run-event-bus.ts";
export { RunPollWatcher, RunWatcherPool } from "./server/run-poll-watcher.ts";
export {
  HttpError,
  Router,
  badRequest,
  conflict,
  created,
  internal,
  json,
  jsonError,
  noContent,
  notFound,
  ok,
  readJson,
  type DeclaredRouteHandler,
  type Handler,
  type ProtectedRouteAccess,
  type ResolvedProtectedRouteAccess,
  type ResolvedRouteAccess,
  type RouteAccess,
  type RouteAccessGuard,
  type RouteAccessGuardRequest,
  type RouteDefinition,
  type RouteTarget,
  type RouteTargetRequest,
  type RouteTargetResolver,
} from "./server/router.ts";
export { runToDto, runToSummaryDto, stepToDto } from "./server/serialize.ts";
export {
  REDACTED_SECRET,
  type OperatorScope,
  type RequestedScope,
  type ScopeAuthorizer,
  type TenantScope,
} from "./server/routes/agent-gateway-kit.ts";
export {
  InMemoryWebhookDeliveryStore,
  WebhookDeliveryRecovery,
  WorkflowStorageWebhookDeliveryStore,
  signWebhookDelivery,
  webhookRunId,
  webhookSigningPayload,
  type WebhookClaim,
  type WebhookDelivery,
  type WebhookDeliveryScope,
  type WebhookDeliveryStore,
  type WebhookSourceConfig,
} from "./server/routes/webhooks.ts";
export { RemoteDeploymentSweeper } from "./server/routes/remote-deployments.ts";
export { StorageMetricsProvider, type MetricsProvider } from "./server/routes/metrics.ts";
export {
  emptyWorkersProvider,
  RegistryBackedWorkersProvider,
  type RegistryBackedWorkersProviderOptions,
  type WorkersProvider,
} from "./server/routes/workers.ts";
export type { RunTrigger } from "./server/routes/runs.ts";
export type { ScheduleDto, SchedulesResponse } from "./server/routes/schedules.ts";
export type { NamespaceDto, NamespacesResponse } from "./server/routes/namespaces.ts";
export { RunsService, mergePlannedSteps, type RunsServiceDeps } from "./server/services/index.ts";
export type {
  SignalDto,
  SignalHistoryResponse,
  AttemptDto,
  AttemptsResponse,
  RunHistoryEntryDto,
  RunHistoryResponse,
  ChildrenResponse,
} from "./server/routes/run-extras.ts";
export type { GridRunDto, GridResponse, SparklinesResponse } from "./server/routes/grid.ts";
export type {
  WorkflowStepDefDto,
  WorkflowDefDto,
  WorkflowDefsResponse,
} from "./server/routes/workflow-defs.ts";

// Wire format
export type {
  RunDto,
  RunSummaryDto,
  StepDto,
  RunListResponse,
  RunListQuery,
  RunEvent,
  TriggerRunRequest,
  TriggerRunResponse,
  SignalRequest,
  MetricsDto,
  WorkerDto,
  WorkersResponse,
  ApiError,
} from "./server/api-types.ts";
