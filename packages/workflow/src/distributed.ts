// ---------------------------------------------------------------------------
// @promin/workflow/distributed — run workflow steps on remote workers.
//
// The distributed runner drives a workflow and hands its steps to a
// `StepQueue`; workers claim them, run the handlers they registered and
// commit the outcome. Also here: the worker registry, leader election,
// sleep / signal scanners, worker middleware, the step-queue executor for
// mixed local + remote runs, workflow advertisements and the start queue.
// ---------------------------------------------------------------------------

export {
  type StepRegistry,
  type StepHandler,
  type WorkerStepContext,
  type StepRegistration,
  type RegisterStepParams,
  MapStepRegistry,
} from "./lib/distributed/step-registry.ts";
export {
  type StepQueue,
  type StepTask,
  type StepTaskStatus,
  type StepTaskRecord,
  type StepQueueEnqueueParams,
  type StepQueueCompleteParams,
  type StepQueueFailParams,
  type StepQueueHeartbeatParams,
  type StepQueueClaimParams,
  type StepQueueRequeueParams,
  type StepQueueRequeueResult,
  DEFAULT_MAX_DELIVERIES,
} from "./lib/distributed/step-queue.ts";
export {
  assertValidGroupLimits,
  type StepGroupFields,
  type StepThrottleReason,
  type ThrottledTask,
} from "./lib/distributed/step-group-limits.ts";
export {
  InMemoryStepQueue,
  type InMemoryStepQueueConfig,
} from "./lib/distributed/in-memory-step-queue.ts";
export {
  type DistributedWorkflowRunner,
  createDistributedWorkflowRunner,
  type DistributedRunnerConfig,
  type DistributedRetentionConfig,
  type DistributedRunnerErrorEvent,
  buildStubWorkflow,
} from "./lib/distributed/coordinator.ts";
export {
  type WorkflowWorker,
  type WorkerConfig,
  type WorkerHooks,
  type WorkerErrorEvent,
  type WorkerErrorPhase,
  createWorker,
  TaskLeaseLostError,
  WorkerStoppingError,
} from "./lib/distributed/worker.ts";
export {
  type WorkerInfo,
  type WorkerStatus,
  type WorkerRegistry,
  type WorkerRegisterParams,
  type WorkerListParams,
  isRetiredIncarnation,
  InMemoryWorkerRegistry,
  type InMemoryWorkerRegistryConfig,
} from "./lib/distributed/worker-registry.ts";
export {
  type LeaderElection,
  SingleLeader,
  coordinatorLeaderKey,
  scannerLeaderKey,
} from "./lib/distributed/leader-election.ts";
export {
  type SleepScanner,
  type SleepScannerConfig,
  type SleepScannerOptions,
  createSleepScanner,
} from "./lib/distributed/sleep-scanner.ts";
export {
  type SignalScanner,
  type SignalScannerConfig,
  type SignalScannerOptions,
  createSignalScanner,
} from "./lib/distributed/signal-scanner.ts";
export {
  type ScannerTarget,
  type RunnerScannerTarget,
  type WakeScannerTarget,
  type ScannedRunRef,
} from "./lib/distributed/resume-scanner.ts";
export {
  type WorkerMiddleware,
  type NextFn,
  timeoutMiddleware,
  retryMiddleware,
  loggingMiddleware,
  metricsMiddleware,
} from "./lib/distributed/middleware.ts";
export {
  StepQueueExecutor,
  type StepQueueExecutorConfig,
  StepWaitTimeoutError,
  QueuedStepError,
  StepWaitAbandonedError,
  DEFAULT_STEP_WAIT_TIMEOUT_MS,
} from "./lib/distributed/step-queue-executor.ts";
export {
  type WorkflowAdvertisementRegistry,
  type AdvertisedWorkflow,
  type AdvertisedWorkflowName,
  type AdvertisementEntry,
  InMemoryWorkflowAdvertisementRegistry,
  DEFAULT_ADVERTISEMENT_TTL_MS,
  DEFAULT_KNOWN_WORKFLOW_RETENTION_MS,
  type InMemoryWorkflowAdvertisementRegistryConfig,
} from "./lib/distributed/workflow-advertisements.ts";
export {
  type WorkflowStartQueue,
  type WorkflowStartRecord,
  type WorkflowStartQueueMetrics,
  compareStartMetrics,
  type WorkerWorkflowSpec,
  type WorkflowStartClaimRef,
  type WorkflowStartClaimParams,
  type WorkflowStartEnqueueParams,
  type WorkflowStartEnqueueResult,
  type WorkflowStartReleaseParams,
  type WorkflowStartListParams,
  DEFAULT_START_RECLAIM_AFTER_MS,
  DEFAULT_START_LIST_LIMIT,
  DEFAULT_START_MAX_CLAIMS,
  DEAD_WORKER_START_ERROR,
  STALE_START_ERROR,
  START_BACKOFF_BASE_MS,
  START_BACKOFF_MAX_MS,
  MAX_START_ERROR_CHARS,
  boundedStartError,
  startBackoffMs,
  startListLimit,
  CLAIM_ID_PATTERN,
  claimTokenFor,
  isTokenOfClaim,
  startMatchesSpec,
  fairStartOrder,
  type FairStartKey,
  InMemoryWorkflowStartQueue,
  type InMemoryWorkflowStartQueueConfig,
} from "./lib/distributed/workflow-start-queue.ts";
export {
  InMemoryWakeups,
  NoWakeups,
  notifyQuietly,
  type WakeHandler,
  type WakeTopic,
  type Wakeups,
} from "./lib/shared/wakeups.ts";
export {
  PollLoop,
  type PollLoopConfig,
  type PollLoopErrorInfo,
  type PollTickResult,
  isNetworkError,
  describeError,
} from "./lib/shared/poll-loop.ts";
