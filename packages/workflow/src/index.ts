// ---------------------------------------------------------------------------
// @promin/workflow — build and run durable workflows.
//
// The root entry covers authoring (workflow, flow, steps, signals, streams,
// state machines), running (createWorkflowRunner, recovery, triggers), the
// storage contract, errors and the in-memory implementations. It loads in
// any JavaScript runtime: nothing reachable from here imports a Node
// built-in or `bun:test`.
//
// Everything else lives behind a subpath:
//   @promin/workflow/distributed  workers, step queue, distributed runner
//   @promin/workflow/scheduler    cron / rrule / interval schedulers
//   @promin/workflow/discovery    filesystem scanners (Node-compatible runtime)
//   @promin/workflow/sql-models   dbt-style SQL model DAGs
//   @promin/workflow/storage-kit  helpers for storage backend authors
//   @promin/workflow/testing      conformance suites (bun:test)
//   @promin/workflow/dev          non-determinism instrumentation
// ---------------------------------------------------------------------------

// Authoring
export {
  workflow,
  flow,
  type NamedWorkflowBuilder,
  type WorkflowBuilder,
} from "./lib/durable/workflow-builder.ts";
export { step, WorkflowFragment, type FragmentFits } from "./lib/durable/workflow-fragment.ts";
export type {
  Workflow,
  WorkflowErrorOf,
  IdempotencyConfig,
  WorkflowHandle,
  WorkflowStatusInfo,
  WorkflowHooks,
  CompensateConfig,
} from "./lib/durable/workflow-types.ts";
export {
  runUsage,
  stepUsage,
  STEP_USAGE_METADATA_KEY,
  type StepBudget,
  type UsageReport,
  type UsageTotals,
  type WorkflowBudget,
} from "./lib/durable/budget.ts";
export {
  deriveWaitingOn,
  summarizeWaits,
  type WorkflowWait,
} from "./lib/durable/workflow-waits.ts";
export {
  deliverEvent,
  type DeliverEventParams,
  type DeliverEventResult,
} from "./lib/durable/wait-for-event.ts";
export { workflowClosure } from "./lib/durable/workflow-closure.ts";
export {
  compareWorkflowVersions,
  latestWorkflowVersion,
} from "./lib/durable/workflow-version-order.ts";
export { type WorkflowDAG, dagToMermaid, dagToDot } from "./lib/durable/workflow-dag-viz.ts";
export type {
  StepContext,
  DagStepContext,
  MapStepContext,
  StepOptions,
  StepFailureStrategy,
  MapOverOptions,
  MapElementOptions,
  ParallelOptions,
  StepBody,
  StepBodyResult,
  StepBodyOutput,
  StepBodyError,
  JournaledStepOptions,
  SubworkflowOptions,
  TripwireOptions,
  StepQueueOption,
  StepGroupOption,
  StepQueueContext,
  StepRuntime,
  WorkflowMetadataRef,
  RunChildWorkflow,
} from "./lib/durable/step-definition.ts";
export type { LoopOptions } from "./lib/durable/steps/loop-step.ts";
export { MatchError, type MatchParams } from "./lib/durable/steps/match-step.ts";

// Storage contract
export {
  type WorkflowStorage,
  type WorkflowRunStore,
  type WorkflowLockStore,
  type WorkflowQueryStore,
  type WorkflowScannerStore,
  type SignalStore,
  type SignalTokenStore,
  type StreamStore,
  type RunEventStore,
  type StepAttemptStore,
  type StepCheckpointStore,
  type StepProgressStore,
  type CompensationLedgerStore,
  type JournalStore,
  type FenceGuard,
  type FenceToken,
  type FencedWrite,
  type CreateWorkflowParams,
  type CreateWorkflowResult,
  type FindWorkflowByIdempotencyKeyParams,
  type StepResultRecord,
  type SaveStepResultParams,
  type BatchSaveStepResultsParams,
  type SaveStepFailureParams,
  type SaveStepProgressParams,
  type SaveTaskResultParams,
  type SaveTaskFailureParams,
  type CompleteWorkflowParams,
  type FailWorkflowParams,
  type TripwireWorkflowParams,
  type CancelWorkflowParams,
  type SuspendWorkflowParams,
  type SetWorkflowMetadataParams,
  type StartFreshRunParams,
  type ResetStepsParams,
  type TryLockParams,
  type TryLockResult,
  type TryLockAndLoadResult,
  type ReleaseLockParams,
  type HeartbeatParams,
  type WorkflowOrderBy,
  type WorkflowListFilter,
  type ListWorkflowsParams,
  type LoadRunHistoryParams,
  type PurgeCompletedParams,
  type RetentionStore,
  type RetentionStatus,
  type RetentionCursor,
  type RetentionCandidate,
  type ListRetentionCandidatesParams,
  type PurgeRunRef,
  type CancelStaleWorkflowsParams,
  type WorkflowWakeup,
  type OrphanedRun,
  type ListDueTimersParams,
  type ListSignalWakeupsParams,
  type ListOrphanedRunsParams,
  type ChildEndedWaits,
  type ListChildEndedWaitsParams,
  type ListUpdateWakeupsParams,
  type DeliverSignalParams,
  type SignalTokenRecord,
  type CreateSignalTokenParams,
  type CompleteSignalTokenParams,
  type CompleteSignalTokenResult,
  type StreamChunk,
  type AppendStreamChunkParams,
  type ReadStreamChunksParams,
  type NotifyStepStartedParams,
  type SubscribeToWorkflowParams,
  type SaveStepAttemptParams,
  type LoadStepAttemptsParams,
  type StepCheckpoint,
  type CheckpointStepParams,
  type StepCompensationOutcome,
  type BeginCompensationParams,
  type SaveStepCompensationParams,
  type LoadJournalParams,
  type AppendEntryParams,
  type AppendPendingEntryParams,
  type CompletePendingEntryParams,
  type DiscardJournalEntriesParams,
  type FindDueSleepsParams,
  type FindPendingSignalParams,
  type DueSleep,
  type StorageCapability,
  type StorageCapabilityMap,
  type WorkflowStorageCapabilities,
  hasCapability,
  storageCapabilities,
  STORAGE_CAPABILITIES,
} from "./lib/durable/workflow-storage.ts";
export {
  type WorkflowState,
  type WorkflowSummary,
  type WorkflowRunSummary,
  type StepState,
  type StepProgress,
  type StoredStepProgress,
  type StepTaskState,
  type SignalState,
  type WorkflowStatus,
  type WorkflowStatusSnapshot,
  type RunSource,
  type StepStatus,
  type StepType,
  type CompensationStatus,
  type CompensationOrigin,
  type StepAttemptRecord,
  type StepAttemptType,
  type FailedWorkflowRecord,
  type WorkflowFailure,
  type WorkflowRunEvent,
  WORKFLOW_STATUSES,
  TERMINAL_WORKFLOW_STATUSES,
  isTerminalWorkflowStatus,
  isCancelledRun,
  owesCancelRollback,
  isFinalFailedRun,
  isMarkedFailedRun,
  MARKED_FAILED_ERROR_TAG,
} from "./lib/durable/workflow-state.ts";
export {
  decodeRunSecurityContext,
  type RunPrincipalKind,
  type RunPrincipalRef,
  type RunSecurityContext,
} from "./lib/durable/run-security-context.ts";
export { InMemoryWorkflowStorage } from "./lib/durable/in-memory-storage.ts";

// Streams
export {
  type StreamDescriptor,
  type StreamKind,
  type DefineStreamOptions,
  defineStream,
  defineInputStream,
  appendStreamChunk,
  appendExternalStreamChunk,
  peekStreamChunk,
} from "./lib/durable/streams.ts";

// Versioning
export {
  type WorkflowVersionRegistry,
  InMemoryWorkflowVersionRegistry,
  ScopedWorkflowVersionRegistry,
  type WorkflowVersionRegistryConfig,
  type VersionRecord,
  type VersionRunCounts,
  type VersionStatus,
} from "./lib/durable/workflow-version-registry.ts";

// Namespace registry
export {
  type NamespaceRegistry,
  type NamespaceRecord,
  type NamespaceStatus,
  type NamespaceCapabilities,
  type NamespacePatch,
  type NamespaceField,
  type CreateNamespaceInput,
  type InMemoryNamespaceRegistryConfig,
  InMemoryNamespaceRegistry,
  NamespaceNotFoundError,
  NamespaceExistsError,
  InvalidNamespaceError,
  NAMESPACE_STATUSES,
  NAMESPACE_ID_PATTERN,
  MAX_NAMESPACE_DISPLAY_NAME_LENGTH,
  MAX_NAMESPACE_DESCRIPTION_LENGTH,
  isValidNamespaceId,
} from "./lib/namespaces/namespace-registry.ts";

// Failure shape
export {
  workflowFailure,
  failureOf,
  failureFromError,
  rehydrateFailure,
  UNTAGGED_FAILURE_TAG,
  type FailureRehydrator,
} from "./lib/durable/workflow-failure.ts";

// Tracing
export {
  type WorkflowTracer,
  type WorkflowTracerCallbacks,
  type WorkflowTracerErrorEvent,
  type WorkflowTraceRef,
  type WorkflowTraceError,
  type WorkflowTraceRunOutcome,
  type WorkflowTraceRunStart,
  type WorkflowTraceRunEnd,
  type WorkflowTraceStepAttemptStart,
  type WorkflowTraceStepAttemptEnd,
  type WorkflowTraceStepOutcome,
  type WorkflowTraceWaitStart,
  type WorkflowTraceWaitEnd,
  type WorkflowTraceUpdate,
  type WorkflowTraceStepThrottled,
  type WorkflowTraceStepThrottleEnd,
  type WorkflowTraceLockAcquired,
  type WorkflowTraceLockLost,
  type WorkflowTraceCompensationStart,
  type WorkflowTraceCompensationStep,
  type WorkflowTraceCompensationEnd,
  type WorkflowTraceRecoveryReclaim,
  type WorkflowTraceRetentionSweep,
  type WorkflowTraceWorkerTask,
  type WorkflowTraceWorkerTaskEnd,
} from "./lib/durable/workflow-tracer.ts";
export { composeWorkflowTracers } from "./lib/durable/compose-workflow-tracers.ts";

// Retention
export {
  RetentionSweeper,
  DEFAULT_RETENTION_BATCH_SIZE,
  DEFAULT_RETENTION_BUDGET_MS,
  DEFAULT_RETENTION_INTERVAL_MS,
  type RetentionSweeperConfig,
  type RetentionSweepReport,
  type RetentionKept,
} from "./lib/durable/retention-sweeper.ts";
export {
  validateRetentionPolicy,
  retentionAgeMs,
  type RetentionPolicy,
  type RetentionAge,
  type RetentionRunClass,
} from "./lib/durable/retention-policy.ts";

// Errors
export {
  ChildWorkflowGoneError,
  WorkflowError,
  StepError,
  WorkflowFailedError,
  WorkflowCancelledError,
  CheckpointError,
  WorkflowLockLostError,
  StorageError,
  WorkflowLockError,
  WorkflowSuspendedError,
  WorkflowContinueAsNewError,
  WorkflowTimeoutError,
  StepTimeoutError,
  WorkflowDeadlineError,
  WorkflowBudgetExceededError,
  WorkflowVersionMismatchError,
  RunSecurityContextConflictError,
  WorkflowRunNotFoundError,
  FenceTokenMismatchError,
  GuardError,
  WorkflowTripwireError,
  TripwireStorageMissingError,
  LoopLimitExceededError,
} from "./lib/durable/durable-pipeline-error.ts";

// Running
export {
  InProcessStepExecutor,
  RoutingStepExecutor,
  createWorkflowRunner,
  RecoveryStrategy,
  RecoveryStrategyBuilder,
  recoverWorkflows,
  type WorkflowRunner,
  type WorkflowRunnerConfig,
  type WorkflowRunAdmissionGuard,
  type WorkflowRunAdmissionRequest,
  type RunLockOptions,
  type WorkflowRunnerRunParams,
  type WorkflowRunnerStartParams,
  type WorkflowRunSafeError,
  type WorkflowRunError,
  type WorkflowRunSafeResult,
  type WorkflowRunParamsFor,
  type WorkflowSubscribeParams,
  type WorkflowGetStatusParams,
  type StepExecutor,
  type StepExecutionRequest,
  type StepExecutionResult,
  type StepAttemptFailure,
  type RecoveryResult,
  type StaleTerminationAction,
} from "./lib/durable/workflow-runner.ts";
export {
  bindWorkflow,
  createWorkflowApp,
  type BoundWorkflow,
  type BoundWorkflowRunParams,
  type WorkflowApp,
} from "./lib/durable/workflow-app.ts";
export {
  trigger,
  WorkflowResult,
  type TriggerParams,
  type TriggerDuplicatePolicy,
} from "./lib/durable/workflow-trigger.ts";
export {
  webhookTrigger,
  type WebhookTriggerConfig,
  type WebhookRequest,
  type WebhookHandler,
  type WebhookHmacConfig,
} from "./lib/durable/webhook-trigger.ts";

// Journaled steps
export {
  type JournalEntry,
  type JournalExit,
  type JournalFailureExit,
  type JournalSlot,
  type CompletePendingResult,
  type JournalStepType,
  type JournalPhase,
} from "./lib/durable/activity-journal.ts";
export {
  runJournaledStep,
  completeSignal,
  completeDueSleeps,
  currentJournaledContext,
  JournalNonDeterminismError,
  JournalStorageMissingError,
  type JournaledContext,
  type JournaledStepBody,
  type ActivityYield,
  type ActivityOptions,
  type LazyChildWorkflow,
} from "./lib/durable/journaled-step.ts";
export { childOfEndedSignal, wakeParentOfEndedRun } from "./lib/durable/child-wake.ts";
export {
  invokeQueryHandler,
  hasQueryHandlers,
  listQueryHandlers,
  describeQueryHost,
  type QueryHost,
  configureQueryRegistry,
  DEFAULT_SUSPENDED_QUERY_TTL_MS,
} from "./lib/durable/query-registry.ts";

// Serializable workflow schema (visual editors) and its compiler
export {
  type WorkflowSchema,
  type StepSchema,
  type SingleStepSchema,
  type MapStepSchema,
  type SleepStepSchema,
  type SignalStepSchema,
  type ApprovalStepSchema,
  type BranchStepSchema,
  type ParallelStepSchema,
  type ActivityRefSchema,
  type StepSchemaOptions,
  type MapStepSchemaOptions,
  type NodeUiMeta,
  type JsonSchema,
} from "./lib/durable/workflow-schema.ts";
export {
  WorkflowSchemaZ,
  validateWorkflowSchema,
  validateWorkflowSchemaSafe,
} from "./lib/durable/workflow-schema-validator.ts";
export {
  type ActivityRegistry,
  type ActivityFactory,
  type ActivityContext,
  MapActivityRegistry,
} from "./lib/durable/activity-registry.ts";
export { compileWorkflow, WorkflowCompilationError } from "./lib/durable/workflow-compiler.ts";
export {
  MapActivityCatalog,
  type ActivityCatalog,
  type ActivityDefinition,
  type ActivityDescriptor,
} from "./lib/durable/activity-catalog.ts";
export {
  InMemoryWorkflowSchemaStore,
  type StoredWorkflowSchema,
  type WorkflowSchemaDraft,
  type WorkflowSchemaStore,
  type WorkflowSchemaVersion,
} from "./lib/durable/workflow-schema-store.ts";

// State machines
export {
  stateMachine,
  machine,
  pureStateMachine,
  type StateMachineBuilder,
  type StateMachineInstance,
  type QuickMachineBuilder,
  type MachineHandle,
  type PureStateMachineBuilder,
  EventDataValidationError,
  StateMachineVersionMismatchError,
  TIMEOUT_EVENT,
  type MachineLimits,
  type MachineMiddleware,
  type TransitionContext,
  composeMachineMiddleware,
  retryMiddleware as machineRetryMiddleware,
} from "./lib/durable/state-machine.ts";
export {
  type StateMachineStorage,
  type StateMachineLockToken,
  InMemoryStateMachineStorage,
} from "./lib/durable/state-machine-storage.ts";
export {
  type MachineSnapshot,
  type MachineState,
  type TransitionEvent,
  type ContextOf,
  type TransitionsOf,
  type EventsOf,
  type TerminalStates,
  type TransitionTo,
  type EventsMap,
  type EventData,
  type EventName,
  type SendParams,
  type StrictSchemas,
  transitionTo,
} from "./lib/durable/state-machine-types.ts";

// Zero-dep JSON-Schema-native schema builder + validator. Used by
// `defineSignal` to type signal payloads and snapshot validation rules
// onto suspended steps. The builder's `JsonSchema` is exported as
// `SignalPayloadSchema` so it doesn't collide with the workflow-schema
// `JsonSchema` above.
export {
  s,
  type Schema,
  type OptionalSchema,
  type JsonSchema as SignalPayloadSchema,
  type Infer,
} from "./lib/schema/builder.ts";
export { validate, type ValidationError, type ValidationResult } from "./lib/schema/validator.ts";

// First-class signal types
export {
  defineSignal,
  approvalSignal,
  ApprovalSchema,
  APPROVAL_NAME_PREFIX,
  type SignalType,
  type SignalPayload,
  type ApprovalDecision,
} from "./lib/signals/define-signal.ts";

// Workflow updates: named, typed requests to a running run, answered by a
// handler its journaled body registers with `ctx.setUpdateHandler`.
export {
  defineUpdate,
  UpdateRejectedError,
  UpdateFailedError,
  UpdateTimeoutError,
  UPDATE_REQUEST_SIGNAL_PREFIX,
  UPDATE_RESULT_SIGNAL_PREFIX,
  UPDATE_HANDLERS_SIGNAL,
  updateRequestSignalName,
  updateResultSignalName,
  updateIdOfRequestSignal,
  type UpdateType,
  type UpdateLike,
  type UpdateArgs,
  type UpdateResult,
  type UpdateArgsOf,
  type UpdateResultOf,
  type UpdateRequest,
  type UpdateOutcome,
  type UpdateRejectionReason,
  type PublishedUpdateHandler,
  type PublishedUpdateHandlers,
} from "./lib/updates/update-protocol.ts";
export {
  submitUpdate,
  awaitUpdate,
  executeUpdate,
  getUpdateOutcome,
  type SubmitUpdateParams,
  type SubmittedUpdate,
  type AwaitUpdateOptions,
} from "./lib/updates/update-client.ts";
export {
  MAX_UPDATES_PER_POINT,
  type UpdateHandlerOptions,
  type UpdateEvent,
} from "./lib/durable/journaled-updates.ts";

// Injectable wall-clock time source + timer scheduler. `FakeWallClock`
// drives it in tests.
export {
  type WallClock,
  type TimerHandle,
  SystemWallClock,
  FakeWallClock,
} from "./lib/shared/wall-clock.ts";
// The storage's clock (`serverTime`), for comparing against times it stamps.
export { storageNow } from "./lib/durable/storage-clock.ts";

// Plain-data contracts shared by the engine and its storage/transport
// packages: persisted retry shape, typed-error constraint, step cache and
// stream source/sink contracts.
export {
  type RetryPolicy,
  type WorkflowRetryPolicy,
  RETRY_POLICY_DEFAULTS,
} from "./lib/shared/retry-policy.ts";
export { type TaggedError } from "./lib/shared/tagged-error.ts";
export { type CacheStore, MemoryCache, type MemoryCacheConfig } from "./lib/shared/cache-store.ts";
export { type Streamable, type Sinkable } from "./lib/shared/streamable.ts";

// Content-addressed blob storage for attachments and other large bytes.
export {
  assertBlobRef,
  computeBlobRef,
  DEFAULT_BLOB_LIST_LIMIT,
  InvalidBlobInputError,
  isBlobRef,
  MAX_BLOB_LIST_LIMIT,
  type BlobInfo,
  type BlobPage,
  type BlobStore,
  type StoredBlob,
} from "./lib/blob/blob-store.ts";
export {
  InMemoryBlobStore,
  type InMemoryBlobStoreConfig,
} from "./lib/blob/in-memory-blob-store.ts";
export {
  FileSystemBlobStore,
  type FileSystemBlobStoreConfig,
} from "./lib/blob/file-system-blob-store.ts";
export {
  S3BlobStore,
  type S3BlobClient,
  type S3BlobObject,
  type S3BlobStoreConfig,
} from "./lib/blob/s3-blob-store.ts";
