// ---------------------------------------------------------------------------
// ZoryaServer — HTTP server that wraps a ZoryaWorkflows service (plus
// optional scheduler / agents / registries).
//
// Usage:
// ```ts
// const workflows = new LocalWorkflows({ storage, runner, definitions });
// const server = new ZoryaServer({
//   workflows,
//   apiKeys: [process.env.ZORYA_API_KEY!],
//   remoteWorkers: { apiKeys: [process.env.ZORYA_WORKER_API_KEY!] },
// });
// server.listen({ port: 4000 });
// await server.ready();
// process.on("SIGTERM", () => void server.stop().then(() => process.exit(0)));
// ```
//
// The constructor resolves the stores the workflows chain carries, then
// mounts each surface from `./mount/`: probes, runs and workflows, agents,
// registries, ingress, schedules, the worker RPC plane and the static UI.
// Which credentials each path needs is decided in `mount/mount-auth.ts`.
// ---------------------------------------------------------------------------

import type { SecretsStorage } from "@promin/agent";
import type {
  BlobStore,
  NamespaceRegistry,
  WallClock,
  WorkflowVersionRegistry,
} from "@promin/workflow";
import { SystemWallClock } from "@promin/workflow";
import { InMemoryWorkerRegistry, type WorkerRegistry } from "@promin/workflow/distributed";
import { Router, errorResponse, jsonError } from "./router.ts";
import { RunEventBus } from "./run-event-bus.ts";
import { RunWatcherPool } from "./run-poll-watcher.ts";
import {
  DEFAULT_READINESS_TIMEOUT_MS,
  DEFAULT_SHUTDOWN_TIMEOUT_MS,
  ZoryaInsecureConfigError,
  type ListenOptions,
  type Logger,
  type ZoryaFetchOptions,
  type ZoryaServerConfig,
} from "./server-config.ts";
import {
  DEFAULT_MAX_AGENT_TASK_BODY_BYTES,
  DEFAULT_MAX_BLOB_UPLOAD_BYTES,
  DEFAULT_MAX_REQUEST_BODY_BYTES,
  DEFAULT_MAX_WEBHOOK_BODY_BYTES,
  bodyLimitFor,
  limitRequestBody,
} from "./request-limits.ts";
import { createZoryaOpenApiDocument, type ZoryaOpenApiOptions } from "./openapi.ts";
import { ServiceLifecycle, type ServiceStatus } from "./service-lifecycle.ts";
import { StorageMetricsProvider } from "./routes/metrics.ts";
import type { RemoteDeploymentSweeper } from "./routes/remote-deployments.ts";
import type { WebhookDeliveryRecovery } from "./routes/webhooks.ts";
import { RegistryBackedWorkersProvider } from "./routes/workers.ts";
import { AgentStreamHub } from "./services/agent-stream-hub.ts";
import { TurnStreamHub } from "./routes/agents/agent-sse.ts";
import {
  AgentTurnRecovery,
  type RetainedSubagents,
  type ZoryaAgents,
} from "./services/agents/index.ts";
import type { ZoryaDags } from "./services/dags/index.ts";
import type { ZoryaEvals } from "./services/evals/index.ts";
import type { ZoryaFragments } from "./services/fragments/index.ts";
import type { ZoryaKnowledgeBases } from "./services/knowledge/index.ts";
import type { ZoryaMcpEndpoints } from "./services/mcp-endpoints/index.ts";
import type { ZoryaMcpServers } from "./services/mcp/index.ts";
import type { ZoryaScheduler } from "./services/scheduler/index.ts";
import type { ZoryaSkills } from "./services/skills/index.ts";
import type { ZoryaWorkflowBuilder } from "./services/workflow-builder/index.ts";
import type { AgentGatewayDeps } from "./routes/agents/index.ts";
import { DEFAULT_WAKEUP_IDLE_POLL_MS, WorkerWakeups } from "./services/worker-wakeups.ts";
import { ClusterStartWakeups } from "./services/cluster-start-wakeups.ts";
import { WorkerWebSocketServer } from "./services/worker-ws-server.ts";
import { RunRetention } from "./services/workflows/run-retention.ts";
import {
  QueuedWorkflows,
  ZoryaWorkflows,
  assertSharedStores,
  ZoryaClusterConfigError,
  type ZoryaCluster,
} from "./services/workflows/index.ts";
import { mountAgents } from "./mount/mount-agents.ts";
import { mountBlobs } from "./mount/mount-blobs.ts";
import {
  AuthPlanes,
  isMcpEndpointPath,
  isOperatorApiPath,
  isProbePath,
} from "./mount/mount-auth.ts";
import { mountRemoteDeployments, mountWebhooks } from "./mount/mount-ingress.ts";
import {
  InFlightRequests,
  LiveStreams,
  managedServices,
  mountProbes,
} from "./mount/mount-lifecycle.ts";
import { serveListener, type ListeningServer } from "./mount/mount-listener.ts";
import {
  mountDags,
  mountFragments,
  mountKnowledgeBases,
  mountSecrets,
  mountSkills,
} from "./mount/mount-registries.ts";
import { adoptStoredNamespaces, mountNamespaces } from "./mount/mount-namespaces.ts";
import { bootstrapRecords, provisionBootstrapRecords } from "./bootstrap.ts";
import { mountEvals } from "./mount/mount-evals.ts";
import { mountMcpEndpoints } from "./mount/mount-mcp-endpoints.ts";
import { mountRpc } from "./mount/mount-rpc.ts";
import { mountRuns } from "./mount/mount-runs.ts";
import { mountSchedules } from "./mount/mount-schedules.ts";
import { mountStatic } from "./mount/mount-static.ts";
import { mountWorkflowBuilder } from "./mount/mount-workflow-builder.ts";
import { mountObservability } from "./mount/mount-observability.ts";
import {
  createZoryaObservability,
  isZoryaObservability,
  type ZoryaObservability,
} from "./observability/zorya-observability.ts";
import { ZoryaServerBuilder } from "./server-builder.ts";
import {
  mountExtensionRoutes,
  registerExtensionRetrievers,
  validateChannel,
  type ZoryaChannel,
  type ZoryaLlmPolicy,
} from "./extensions.ts";
import { CoreChannelRuntime } from "./channel-runtime.ts";
import {
  OPERATOR_PRINCIPAL,
  createApiKeySecurity,
  createSecurityRouteAccessGuard,
  principalRef,
  setRequestPrincipal,
  type ZoryaSecurity,
} from "./security/index.ts";

export class ZoryaServer {
  readonly workflows: ZoryaWorkflows;
  private readonly requestAdmission?: ZoryaServerConfig["requestAdmission"];
  readonly scheduler?: ZoryaScheduler;
  readonly agents?: ZoryaAgents;
  readonly retainedSubagents?: RetainedSubagents;
  readonly skills?: ZoryaSkills;
  readonly fragments?: ZoryaFragments;
  readonly dags?: ZoryaDags;
  /** Eval suites, runs and promotion gates (`ZoryaServerConfig.evals`). */
  readonly evals?: ZoryaEvals;
  readonly knowledgeBases?: ZoryaKnowledgeBases;
  /** The operator's MCP allowlist and client pool (`ZoryaServerConfig.mcp`). */
  readonly mcp?: ZoryaMcpServers;
  /** MCP endpoints this server publishes (`ZoryaServerConfig.mcpEndpoints`). */
  readonly mcpEndpoints?: ZoryaMcpEndpoints;
  /** The visual workflow builder, when configured (`/api/workflow-builder/*`). */
  readonly workflowBuilder?: ZoryaWorkflowBuilder;
  /**
   * The workflows layer's version registry (`LocalWorkflowsConfig.versionRegistry`),
   * which `/api/workflows/:name/versions/*` manage. One registry: a promote
   * here changes the version new runs dispatch to. Absent when the layer
   * has none; the version routes then list nothing and refuse changes.
   */
  readonly versionRegistry?: WorkflowVersionRegistry;
  /**
   * The one worker registry: remote workers register and heartbeat into it
   * over `/rpc/worker`, and the Workers page lists it.
   */
  readonly workerRegistry: WorkerRegistry;
  /** Set when the workflows chain runs clustered: several instances share the stores. */
  readonly cluster?: ZoryaCluster;
  /**
   * Worker → server WebSocket multiplexer. Always present — workers in
   * step / agent mode connect on `/ws/worker` to receive server-pushed
   * commands and push frames back.
   */
  readonly workerWs: WorkerWebSocketServer;
  /**
   * Bridges WS frames from workers to SSE clients on
   * `/api/runs/:id/agent-stream`. Always present.
   */
  readonly agentStreamHub: AgentStreamHub;
  /**
   * "Work available" messages to connected workers when the chain's
   * `QueuedWorkflows` queues a start they can run. Present with
   * `remoteWorkers` and a queued layer, unless `remoteWorkers.wakeups` is
   * false.
   */
  readonly workerWakeups?: WorkerWakeups;
  /** Optional secrets vault — populated when ZoryaServerConfig provides one. */
  readonly secrets?: SecretsStorage;
  /**
   * The namespace registry (`ZoryaServerConfig.namespaces`). When set, new
   * runs, schedules and agent state can only land in namespaces registered
   * here and active.
   */
  readonly namespaces?: NamespaceRegistry;
  /** Chat attachment bytes behind `/api/blobs` (`ZoryaServerConfig.blobs`). */
  readonly blobs?: BlobStore;
  /** Deletes ended runs past their retention age. Present with `config.retention`. */
  readonly retention?: RunRetention;
  /** Settles interrupted agent runs; unset without agents or with `turnRecovery: false`. */
  readonly agentTurnRecovery?: AgentTurnRecovery;
  /** Authentication and access policy for the operator API. */
  readonly security: ZoryaSecurity;
  /** Trusted channel packages attached to this server. */
  readonly channels: ReadonlyArray<ZoryaChannel>;
  /** Host-wide provider/model admission policy, when configured. */
  readonly llmPolicy?: ZoryaLlmPolicy;

  private readonly planes: AuthPlanes;
  private readonly lifecycle: ServiceLifecycle;
  private bootstrapPending: boolean;
  private readonly shutdownTimeoutMs: number;
  private readonly liveStreams = new LiveStreams();
  private readonly inFlight: InFlightRequests;
  private stopping = false;
  private stopPromise?: Promise<void>;
  private readonly runWatchers: RunWatcherPool;
  private readonly router: Router;
  private readonly logger: Logger;
  /** Tracing, metrics and `/metrics` (`ZoryaServerConfig.observability`), when configured. */
  readonly observability?: ZoryaObservability;
  private ownsObservability = false;
  private remoteDeploymentSweeper?: RemoteDeploymentSweeper;
  private webhookRecovery?: WebhookDeliveryRecovery;
  private bunServer?: ListeningServer;
  private unsubscribeWakeups?: () => void;
  private clusterStartWakeups?: ClusterStartWakeups;

  /** Start a fluent `ZoryaServer` configuration (see `ZoryaServerBuilder`). */
  static builder(): ZoryaServerBuilder {
    return new ZoryaServerBuilder();
  }

  constructor(config: ZoryaServerConfig) {
    this.requestAdmission = config.requestAdmission;
    const bootstrap = config.bootstrap && bootstrapRecords(config.bootstrap);
    if (bootstrap && !config.namespaces) {
      throw new TypeError("ZoryaServer: bootstrap requires a namespace registry");
    }
    this.bootstrapPending = bootstrap !== undefined;
    if (
      config.agents &&
      config.insecure !== true &&
      (config.agents as { readonly approvals?: unknown }).approvals === undefined
    ) {
      throw new TypeError(
        "ZoryaServer requires ZoryaAgents to expose the PendingApprovalStore used by resolved agents",
      );
    }
    this.workflows = config.workflows;
    if (config.scheduler) this.scheduler = config.scheduler;
    if (config.agents) this.agents = config.agents;
    if (config.retainedSubagents) this.retainedSubagents = config.retainedSubagents;
    if (config.skills) this.skills = config.skills;
    if (config.fragments) this.fragments = config.fragments;
    if (config.dags) this.dags = config.dags;
    if (config.evals) this.evals = config.evals;
    if (config.knowledgeBases) this.knowledgeBases = config.knowledgeBases;
    if (config.mcp) this.mcp = config.mcp;
    if (config.mcpEndpoints) this.mcpEndpoints = config.mcpEndpoints;
    if (config.workflowBuilder) this.workflowBuilder = config.workflowBuilder;
    if (config.secrets) this.secrets = config.secrets;
    if (config.namespaces) this.namespaces = config.namespaces;
    if (config.blobs) this.blobs = config.blobs;
    this.channels = Object.freeze([...(config.channels ?? [])]);
    const channelIds = new Set<string>();
    for (const channel of this.channels) {
      const id = validateChannel(channel);
      if (channelIds.has(id)) throw new Error(`ZoryaServer: duplicate channel '${id}'`);
      channelIds.add(id);
    }
    if (this.channels.some((channel) => channel.mapsExternalUsers) && !config.security) {
      throw new Error("ZoryaServer: a channel that maps external users requires security");
    }
    if (this.channels.some((channel) => channel.mapsExternalUsers && !channel.runtime)) {
      throw new Error("ZoryaServer: a channel that maps external users requires a channel runtime");
    }
    if (config.llmPolicy) this.llmPolicy = config.llmPolicy;
    const namespaces = this.namespaces;
    const clock: WallClock = config.clock ?? SystemWallClock;
    this.inFlight = new InFlightRequests(clock);

    // The workflows chain (top → fallback) carries the stores: the outer
    // layer may not own advertisements or definitions while a fallback does.
    const layers = this.workflows.layers();
    const firstInChain = <T>(pick: (layer: ZoryaWorkflows) => T | undefined): T | undefined =>
      layers.map(pick).find((v) => v !== undefined);
    const versionRegistry = firstInChain((l) => l.versionRegistry);
    if (versionRegistry) this.versionRegistry = versionRegistry;
    const advertisements = firstInChain((l) => l.advertisements);
    const definitions = firstInChain((l) => l.definitions);
    const queued = layers.find((l): l is QueuedWorkflows => l instanceof QueuedWorkflows);
    if (this.workflowBuilder && !layers.includes(this.workflowBuilder.workflows)) {
      throw new Error(
        "ZoryaServer: the workflowBuilder's LocalWorkflows layer is not part of `workflows` — builder workflows would never run",
      );
    }

    if (config.observability) {
      if (isZoryaObservability(config.observability)) {
        this.observability = config.observability;
      } else {
        this.observability = createZoryaObservability({
          clock,
          // Worker-driven runs: queue-depth gauges for autoscaling.
          ...(queued && { startQueue: queued.workflowStarts }),
          ...config.observability,
        });
        this.ownsObservability = true;
      }
    }
    const baseLogger = config.logger ?? console;
    this.logger = this.observability?.correlateLogger(baseLogger) ?? baseLogger;
    if (this.agents && this.observability) {
      this.agents.configureObservability({
        ...(this.observability.agentTraceExporter && {
          traceExporter: this.observability.agentTraceExporter,
        }),
        ...(this.observability.agentMetrics && {
          metrics: this.observability.agentMetrics,
        }),
      });
    }
    if (config.security && config.apiKeys !== undefined) {
      throw new ZoryaInsecureConfigError(
        "ZoryaServer: the security module replaces apiKeys; configure only one operator authentication path.",
      );
    }
    this.planes = new AuthPlanes({
      apiKeys: config.apiKeys,
      workerApiKeys: config.remoteWorkers?.apiKeys,
      ...(config.remoteWorkers?.credentials !== undefined && {
        workerCredentials: config.remoteWorkers.credentials,
      }),
      operatorSecurity: config.security !== undefined,
    });
    this.security =
      config.security ??
      createApiKeySecurity({
        operatorAuth: this.planes.operator,
        workerAuth: this.planes.worker,
        logger: this.logger,
      });
    this.planes.assertConfigured({
      remoteWorkers: config.remoteWorkers !== undefined,
      insecure: config.insecure === true,
      operatorSecurity: config.security !== undefined,
      logger: this.logger,
    });
    this.workflows.configureExecutionSecurity({
      security: this.security,
      clock,
      logger: this.logger,
      ...(config.security === undefined && {
        legacyPrincipal: principalRef(OPERATOR_PRINCIPAL),
      }),
    });
    this.scheduler?.configureExecutionSecurity({
      security: this.security,
      clock,
      logger: this.logger,
      ...(config.security === undefined && {
        legacyPrincipal: principalRef(OPERATOR_PRINCIPAL),
      }),
    });
    this.retainedSubagents?.configureExecutionSecurity({
      security: this.security,
      clock,
      logger: this.logger,
      ...(config.security === undefined && {
        legacySecurityContext: { actor: principalRef(OPERATOR_PRINCIPAL) },
      }),
    });
    this.agents?.configureKnowledgeSecurity({
      security: this.security,
      clock,
      logger: this.logger,
      ...(config.security === undefined && {
        legacyPrincipal: principalRef(OPERATOR_PRINCIPAL),
      }),
    });
    const readinessTimeoutMs = config.readinessTimeoutMs ?? DEFAULT_READINESS_TIMEOUT_MS;
    this.shutdownTimeoutMs = config.shutdownTimeoutMs ?? DEFAULT_SHUTDOWN_TIMEOUT_MS;
    this.workerWs = new WorkerWebSocketServer({
      authorize: (req) => this.planes.worker.check(req),
      identity: (req) => this.planes.workerScope(req)?.workerId,
      namespaces: (req) => this.planes.workerScope(req)?.namespaces,
      clock,
      onError: (message, err) => this.logger.error(message, err),
    });
    this.agentStreamHub = new AgentStreamHub(this.workerWs);
    const wakeups = config.remoteWorkers?.wakeups;
    if (queued && config.remoteWorkers && wakeups !== false) {
      // Starts this instance's workers can't take go to the other instances.
      const channel = firstInChain((l) => l.cluster);
      let clusterStarts: ClusterStartWakeups | undefined;
      const workerWakeups = new WorkerWakeups({
        sockets: this.workerWs,
        advertisements: queued.advertisements,
        clock,
        ...(channel?.wakeups && {
          remote: { publish: (groups) => clusterStarts?.publish(groups) },
        }),
        ...(wakeups?.coalesceMs !== undefined && {
          coalesceMs: wakeups.coalesceMs,
        }),
        ...(wakeups?.followUpMs !== undefined && {
          followUpMs: wakeups.followUpMs,
        }),
        // Wake-ups reach every worker on a single instance, and across a
        // cluster that shares a wake channel: workers' polls then only cover
        // a lost message. A cluster without one keeps the workers' cadence.
        ...((!channel || channel.wakeups) && {
          idlePollMs: wakeups?.idlePollMs ?? DEFAULT_WAKEUP_IDLE_POLL_MS,
        }),
        onError: (err) => this.logger.error("[zorya] worker wake-up failed", err),
      });
      this.workerWakeups = workerWakeups;
      this.unsubscribeWakeups = queued.onStartQueued((notice) => workerWakeups.notify(notice));
      if (channel?.wakeups) {
        clusterStarts = new ClusterStartWakeups({
          wakeups: channel.wakeups,
          instanceId: channel.instanceId,
          onStarts: (groups) => workerWakeups.notifyRemote(groups),
          onError: (err) => this.logger.error("[zorya] cluster start wake-up failed", err),
        });
        this.clusterStartWakeups = clusterStarts;
      }
    }
    const storage = this.workflows.storage;
    const cluster = firstInChain((l) => l.cluster);
    if (cluster) {
      // Services need their cluster-derived defaults before dependent
      // helpers (notably the durable agent turn-stream hub) are built.
      this.agents?.configureCluster(cluster);
      this.skills?.configureCluster(cluster);
      this.fragments?.configureCluster(cluster);
    }
    const agentTurnStreams = this.agents
      ? new TurnStreamHub({
          clock,
          cancelWatch: storage,
          streamStore: storage,
          ...(this.agents.streaming !== undefined && {
            limits: this.agents.streaming,
          }),
        })
      : undefined;
    if (config.retention) {
      this.retention = new RunRetention({
        storage,
        ...(config.evals?.live !== undefined && {
          liveScores: config.evals.live.store,
        }),
        config: config.retention,
        cluster,
        clock,
        onSwept: ({ deleted, liveScoresDeleted }) => {
          if (deleted > 0) this.logger.log(`[zorya] retention: deleted ${deleted} ended runs`);
          if (liveScoresDeleted !== undefined && liveScoresDeleted > 0) {
            this.logger.log(`[zorya] retention: deleted ${liveScoresDeleted} live scores`);
          }
        },
        onError: (err) => this.logger.warn("[zorya] retention sweep failed", err),
      });
    }
    if (this.agents && this.agents.turnRecovery !== false) {
      this.agentTurnRecovery = new AgentTurnRecovery({
        ...this.agents.turnRecovery,
        agents: this.agents,
        storage,
        ...(this.scheduler !== undefined && { scheduler: this.scheduler }),
        clock,
        ...(agentTurnStreams !== undefined && {
          turnStreams: agentTurnStreams,
        }),
        ...(cluster !== undefined && { cluster }),
        ...(config.security !== undefined && { security: this.security }),
        onError: (message, err) => this.logger.error(`[zorya] ${message}`, err),
      });
    }
    this.lifecycle = new ServiceLifecycle({
      ...(bootstrap &&
        namespaces && {
          beforeStart: {
            name: "bootstrap",
            start: async () => {
              await provisionBootstrapRecords(namespaces, bootstrap);
              this.bootstrapPending = false;
            },
            stop: async () => {},
          },
        }),
      services: managedServices({
        workflows: this.workflows,
        security: config.security && {
          start: async () => this.security.start?.(),
          stop: async () => this.security.stop?.(),
        },
        channels: this.channels.map((channel) => ({
          id: channel.id,
          start: async () => channel.start?.({ runtime: channel.runtime }),
          stop: async () => channel.stop?.(),
        })),
        scheduler: this.scheduler,
        agents: this.agents && {
          start: async () => {
            await this.agents!.start();
            this.agentTurnRecovery?.start();
          },
          stop: async () => {
            await this.agentTurnRecovery?.stop();
            await this.agents!.stop();
          },
        },
        retainedSubagents: this.retainedSubagents,
        skills: this.skills,
        fragments: this.fragments,
        knowledgeBases: this.knowledgeBases,
        evals: this.evals,
        mcp: this.mcp,
        mcpEndpoints: this.mcpEndpoints,
        workflowBuilder: this.workflowBuilder,
        retention: this.retention,
        namespaces: namespaces && {
          start: async () => {
            const adopted = await adoptStoredNamespaces({
              registry: namespaces,
              storage,
            });
            if (adopted.length > 0) {
              this.logger.log(
                `[zorya] namespaces: registered ${adopted.join(", ")} from stored runs`,
              );
            }
          },
          stop: async () => {},
        },
      }),
      clock,
      onError: (message, err) => this.logger.error(message, err),
      ...(config.startRetry?.initialDelayMs !== undefined && {
        initialRetryDelayMs: config.startRetry.initialDelayMs,
      }),
      ...(config.startRetry?.maxDelayMs !== undefined && {
        maxRetryDelayMs: config.startRetry.maxDelayMs,
      }),
    });

    this.workerRegistry =
      config.remoteWorkers?.workerRegistry ??
      queued?.workerRegistry ??
      new InMemoryWorkerRegistry({ clock });
    if (cluster) {
      this.cluster = cluster;
      // A clustered deployment needs every store this server holds shared
      // too: the version registry (a promote on one instance routes starts
      // on all), the worker registry (every instance shows and routes to
      // the same workers) and the scheduler's storage.
      const agents = config.agents;
      const evals = config.evals;
      assertSharedStores({
        owner: "ZoryaServer",
        stores: {
          versionRegistry: this.versionRegistry,
          workerRegistry: this.workerRegistry,
          stepQueue: config.remoteWorkers?.stepQueue,
          schedulerStorage: config.scheduler?.storage,
          namespaceRegistry: namespaces,
          // Everything agents read or write may be reached through any
          // instance: recipes, a thread's history, the approval a turn waits
          // on, spend, and the lease that keeps turns on a thread apart.
          agentMemory: agents?.memory,
          agentRegistry: agents?.registry,
          agentApprovals: agents?.approvals,
          agentInstances: agents?.instances,
          agentRoles: agents?.roles,
          agentFragments: agents?.fragments,
          agentBudgetLedger: agents?.budgets?.ledger,
          agentTurnGateLeaseStore: agents?.turnGate?.leaseStore,
          retainedSubagentMemory: config.retainedSubagents?.memory,
          skillRegistry: config.skills?.registry,
          fragmentRegistry: config.fragments?.registry,
          dagRegistry: config.dags?.registry,
          secrets: config.secrets,
          remoteDeploymentRegistry: config.remoteDeployments?.registry,
          knowledgeBaseStore: config.knowledgeBases?.store,
          evalSuites: evals?.suites,
          evalRuns: evals?.runs,
          evalGates: evals?.gates,
          evalDatasets: evals?.datasets,
          evalLiveScores: evals?.live?.store,
          workflowBuilderStore: config.workflowBuilder?.store,
          ...Object.fromEntries(
            this.channels.map((channel) => [
              `channel "${channel.id}" state store`,
              channel.runtime instanceof CoreChannelRuntime
                ? channel.runtime.stateStore
                : undefined,
            ]),
          ),
        },
      });
      // Turns on one thread can reach any instance: they need a shared gate.
      if (agents?.turnGateInProcess) {
        throw new ZoryaClusterConfigError(
          "ZoryaServer: `cluster` is set, but ZoryaAgents uses its default in-process turn " +
            "gate. Pass `turnGate` over a shared lease store (PostgresLeaseStore).",
        );
      }
      // Without an approvals store each instance's agents keep their own
      // in-process index: an approval requested on one could never be
      // decided through another.
      if (agents && !agents.approvals) {
        throw new ZoryaClusterConfigError(
          "ZoryaServer: `cluster` is set, but ZoryaAgents has no `approvals` store. Pass a " +
            "shared one (PostgresPendingApprovalStore) to ZoryaAgents and to the agents it resolves.",
        );
      }
    }

    this.runWatchers = new RunWatcherPool({
      storage,
      bus: new RunEventBus(),
      clock,
      onError: ({ workflowId, error }) =>
        this.logger.error(`[zorya] run watch ${workflowId}: storage poll failed`, error),
      ...(config.sseIntervalMs !== undefined && {
        intervalMs: config.sseIntervalMs,
      }),
    });

    const router = (this.router = new Router({
      logger: this.logger,
      accessGuard: createSecurityRouteAccessGuard({
        security: this.security,
        clock,
        logger: this.logger,
      }),
    }));
    this.security.mount?.(router);
    mountProbes({
      router,
      storage,
      lifecycle: this.lifecycle,
      clock,
      readinessTimeoutMs,
      isStopping: () => this.stopping,
    });
    mountRuns({
      router,
      workflows: this.workflows,
      storage,
      clock,
      definitions,
      advertisements,
      versionRegistry: this.versionRegistry,
      ...(queued && { startQueue: queued.workflowStarts }),
      runWatchers: this.runWatchers,
      agentStreamHub: this.agentStreamHub,
      workerWs: this.workerWs,
      // One registry behind /rpc/worker and the Workers page, in every mode.
      workers: config.workers ?? new RegistryBackedWorkersProvider(this.workerRegistry, { clock }),
      metrics: config.metrics ?? new StorageMetricsProvider(storage),
      sampleInput: sampleInputWithBuilder({
        sampleInput: config.sampleInput,
        builder: this.workflowBuilder,
      }),
      sseIntervalMs: config.sseIntervalMs,
      signalTokenMaxTtlMs: config.signalTokenMaxTtlMs,
      publicBaseUrl: config.publicBaseUrl,
      namespaces,
    });
    mountNamespaces({
      router,
      registry: namespaces,
      storage,
      schedulerStorage: this.scheduler?.storage,
    });
    let agentGateway: AgentGatewayDeps | undefined;
    if (this.agents) {
      agentGateway = mountAgents({
        router,
        agents: this.agents,
        retainedSubagents: this.retainedSubagents,
        skills: this.skills,
        fragments: this.fragments,
        secrets: this.secrets,
        mcp: this.mcp,
        namespaces,
        evals: this.evals,
        security: this.security,
        storage,
        clock,
        ...(agentTurnStreams !== undefined && {
          turnStreams: agentTurnStreams,
        }),
        runWatchers: this.runWatchers,
        ...(config.sseIntervalMs !== undefined && {
          sseIntervalMs: config.sseIntervalMs,
        }),
      });
    }
    if (this.blobs) {
      mountBlobs({
        router,
        blobs: this.blobs,
        namespaces,
        authorizeScope: this.agents?.authorizeScope,
      });
    }
    if (this.skills) mountSkills({ router, skills: this.skills, agents: this.agents });
    if (this.fragments)
      mountFragments({
        router,
        fragments: this.fragments,
        agents: this.agents,
      });
    if (this.secrets) {
      mountSecrets({
        router,
        secrets: this.secrets,
        namespaces,
        authorizeScope: this.agents?.authorizeScope,
      });
    }
    if (config.webhooks && this.agents) {
      this.webhookRecovery = mountWebhooks({
        router,
        webhooks: config.webhooks,
        agents: this.agents,
        storage,
        clock,
        namespaces,
        logger: this.logger,
        security: this.security,
        ...(config.security === undefined && {
          legacySecurityContext: { actor: principalRef(OPERATOR_PRINCIPAL) },
        }),
      });
    }
    if (config.remoteDeployments && this.agents) {
      this.remoteDeploymentSweeper = mountRemoteDeployments({
        router,
        remoteDeployments: config.remoteDeployments,
        agents: this.agents,
        clock,
        logger: this.logger,
        security: this.security,
      });
    }
    if (this.dags) mountDags({ router, dags: this.dags, namespaces });
    if (this.evals) {
      mountEvals({
        router,
        evals: this.evals,
        namespaces,
        authorizeScope: this.agents?.authorizeScope,
      });
    }
    if (this.knowledgeBases) {
      mountKnowledgeBases({
        router,
        knowledgeBases: this.knowledgeBases,
        agents: this.agents,
        namespaces,
      });
    }
    if (this.mcpEndpoints) {
      if (this.evals) this.evals.attachMcpEndpoints(this.mcpEndpoints);
      mountMcpEndpoints({
        router,
        endpoints: this.mcpEndpoints,
        evals: this.evals,
        security: this.security,
        namespaces,
        authorizeScope: this.agents?.authorizeScope,
        hosts: {
          ...(agentGateway !== undefined && { agents: agentGateway }),
          workflows: this.workflows,
          storage,
          security: this.security,
          clock: this.mcpEndpoints.clock ?? clock,
          logger: this.logger,
          workflowInputSchema: workflowInputSchemas({
            endpoints: this.mcpEndpoints,
            builder: this.workflowBuilder,
          }),
        },
      });
    }
    mountSchedules({
      router,
      scheduler: this.scheduler,
      storage,
      clock,
      namespaces,
    });
    if (config.remoteWorkers) {
      mountRpc({
        router,
        storage,
        workerRegistry: this.workerRegistry,
        stepQueue: config.remoteWorkers.stepQueue,
        advertisements,
        workflowStarts: queued?.workflowStarts,
        ...(queued && {
          authorizeWorkerStart: (workflowId: string) => queued.authorizeWorkerStart(workflowId),
          canWorkerClaim: (claim: Parameters<QueuedWorkflows["canWorkerClaim"]>[0]) =>
            queued.canWorkerClaim(claim),
          startWorkerRun: (start: Parameters<QueuedWorkflows["startForWorker"]>[0]) =>
            queued.startForWorker(start),
          startLocalRun: (start: Parameters<QueuedWorkflows["startForRunner"]>[0]) =>
            queued.startForRunner(start),
          authorizeWorkerLock: (workflowId: string) => queued.authorizeWorkerLock(workflowId),
          authorizeWorkerChild: (child: Parameters<QueuedWorkflows["authorizeWorkerChild"]>[0]) =>
            queued.authorizeWorkerChild(child),
        }),
        storageCaller: (req) => this.planes.storageCaller(req),
        workerScope: (req) => this.planes.workerScope(req),
        auditWorkerCall: async ({ workerId, namespace, surface, method, allowed }) => {
          const principal = {
            kind: "worker" as const,
            id: workerId,
            accessRoles: {},
            canActFor: false,
          };
          await this.security.recordAudit({
            event: "worker.rpc",
            occurredAt: clock.now().toISOString(),
            context: {
              actor: principal,
              effective: { kind: "worker", id: workerId },
            },
            namespaceId: namespace ?? "org",
            resource: {
              kind: "worker",
              namespaceId: namespace ?? "org",
              id: workerId,
            },
            permission: { resource: "worker", action: "read" },
            decision: allowed
              ? { allowed: true, reason: "worker_run_allow" }
              : { allowed: false, reason: "namespace_denied" },
            metadata: { surface, method },
          });
        },
        ...(this.workerWakeups && {
          onStartsClaimed: (starts: ReadonlyArray<{ readonly workflowId: string }>) =>
            this.workerWakeups?.claimed(starts),
        }),
      });
    }
    if (this.workflowBuilder) mountWorkflowBuilder({ router, builder: this.workflowBuilder });
    if (this.observability) mountObservability({ router, observability: this.observability });
    mountExtensionRoutes(router, config.extensionRoutes ?? []);
    if (config.uiDir) mountStatic({ router, uiDir: config.uiDir });
    router.assertSecurityCoverage();
    registerExtensionRetrievers({
      registry: this.agents?.retrievers,
      entries: config.retrievers ?? [],
    });
  }

  /**
   * Answer one request: authenticate it for its plane, route it, and track
   * event-stream responses so `stop()` can close them. `listen()` serves
   * through this; embedders and tests call it directly.
   */
  async handle(req: Request): Promise<Response> {
    const observability = this.observability;
    const handle = async () => (await this.requestAdmission?.(req)) ?? this.handleRequest(req);
    if (!observability) return handle();
    return observability.traceRequest({ request: req, handle });
  }

  /** Transport-safe Fetch handler with body limits and shutdown accounting. */
  async fetch(req: Request, options: ZoryaFetchOptions = {}): Promise<Response> {
    this.inFlight.enter();
    try {
      const path = new URL(req.url).pathname;
      const limited = await limitRequestBody({
        req,
        maxBytes: bodyLimitFor({
          method: req.method,
          path,
          maxRequestBodySize: options.maxRequestBodySize ?? DEFAULT_MAX_REQUEST_BODY_BYTES,
          maxWebhookBodySize: options.maxWebhookBodySize ?? DEFAULT_MAX_WEBHOOK_BODY_BYTES,
          maxAgentTaskBodySize: options.maxAgentTaskBodySize ?? DEFAULT_MAX_AGENT_TASK_BODY_BYTES,
          maxBlobUploadBytes: options.maxBlobUploadBytes ?? DEFAULT_MAX_BLOB_UPLOAD_BYTES,
        }),
      });
      if (limited instanceof Response) return limited;
      return await this.handle(limited);
    } catch (err) {
      return errorResponse({ err, req, logger: this.logger });
    } finally {
      this.inFlight.leave();
    }
  }

  /** OpenAPI 3.1 for exactly the routes mounted by this configured instance. */
  openApiDocument(options: ZoryaOpenApiOptions = {}): Record<string, unknown> {
    return createZoryaOpenApiDocument(this.router.manifest(), options);
  }

  private async handleRequest(req: Request): Promise<Response> {
    const path = new URL(req.url).pathname;
    if (this.stopping && !isProbePath(path)) return jsonError(503, "shutting_down");
    if (this.bootstrapPending && !isProbePath(path)) return jsonError(503, "bootstrap_pending");

    if (isOperatorApiPath({ method: req.method, path }) || isMcpEndpointPath(path)) {
      const principal = await this.security.authenticate({
        request: req,
        plane: "operator",
      });
      if (!principal) return jsonError(401, "unauthorized");
      setRequestPrincipal({ req, principal });
    } else {
      const denied = this.planes.authenticate({ req, path });
      if (denied) return denied;
    }

    const routed = await this.router.handle(req);
    const secured = this.security.secureResponse?.({ request: req, response: routed }) ?? routed;
    return this.liveStreams.track(secured);
  }

  /**
   * Start the background services (workflows, scheduler, agents, skills,
   * fragments, knowledge bases, workflow builder) and the worker socket. A service whose start fails is retried
   * with backoff; `/api/ready` and `ready()` reflect progress. `listen()`
   * calls this. Idempotent.
   */
  start(): void {
    if (this.stopping) return;
    this.workerWs.start();
    this.clusterStartWakeups?.start();
    this.agentStreamHub.start();
    this.remoteDeploymentSweeper?.start();
    this.webhookRecovery?.start();
    this.lifecycle.start();
  }

  /** Resolves once every background service has started; rejects if the server stops first. */
  ready(): Promise<void> {
    return this.lifecycle.ready();
  }

  /** Start state of each background service. */
  serviceStatuses(): ServiceStatus[] {
    return this.lifecycle.statuses();
  }

  listen(opts: ListenOptions = {}): {
    port: number;
    hostname: string;
    stop: () => Promise<void>;
  } {
    if (!(globalThis as { Bun?: unknown }).Bun) {
      throw new Error("ZoryaServer.listen requires Bun runtime");
    }
    if (this.stopping) throw new Error("ZoryaServer.listen: the server was stopped");
    const srv = serveListener({
      options: opts,
      workerWs: this.workerWs,
      fetch: (req) => this.fetch(req, opts),
      logger: this.logger,
    });
    this.bunServer = srv;
    this.start();
    return { port: srv.port, hostname: srv.hostname, stop: () => this.stop() };
  }

  /**
   * Graceful shutdown: refuse new requests (503, probes excepted), stop
   * accepting connections, close worker sockets and open event streams,
   * wait up to `shutdownTimeoutMs` for in-flight requests, stop the
   * background services (which release their locks and leases), then close
   * whatever connections remain. Idempotent; concurrent calls share one
   * shutdown.
   */
  stop(): Promise<void> {
    this.stopPromise ??= this.shutdown();
    return this.stopPromise;
  }

  private async shutdown(): Promise<void> {
    this.stopping = true;
    const srv = this.bunServer;
    this.bunServer = undefined;
    // Stop accepting; Bun lets open connections finish.
    void Promise.resolve(srv?.stop(false)).catch(() => {});

    this.liveStreams.closeAll();
    this.agentStreamHub.stop();
    this.unsubscribeWakeups?.();
    this.clusterStartWakeups?.stop();
    this.workerWakeups?.stop();
    this.workerWs.stop();
    this.remoteDeploymentSweeper?.stop();
    this.webhookRecovery?.stop();

    await this.inFlight.waitForIdle(this.shutdownTimeoutMs);
    await this.lifecycle.stop();
    if (this.ownsObservability) this.observability?.shutdown();

    try {
      await srv?.stop(true);
    } catch (err) {
      this.logger.error("[zorya] closing connections failed", err);
    }
  }
}

/** The host's sample inputs, falling back to the builder's inferred ones. */
/**
 * Input schemas MCP endpoints advertise for exposed workflows: the host's
 * (`ZoryaMcpEndpointsConfig.workflowInputSchema`) first, else a builder
 * workflow's own `inputSchema`.
 */
function workflowInputSchemas(params: {
  readonly endpoints: ZoryaMcpEndpoints;
  readonly builder: ZoryaWorkflowBuilder | undefined;
}): (p: {
  readonly workflow: string;
  readonly version?: string;
}) => Promise<Readonly<Record<string, unknown>> | null> {
  const { endpoints, builder } = params;
  return async (p) => {
    const own = await endpoints.workflowInputSchema?.(p);
    if (own) return own;
    const built = await builder?.get(p.workflow);
    return built?.schema.inputSchema ?? null;
  };
}

function sampleInputWithBuilder(params: {
  readonly sampleInput: ((workflowName: string) => unknown) | undefined;
  readonly builder: ZoryaWorkflowBuilder | undefined;
}): ((workflowName: string) => unknown) | undefined {
  const { sampleInput, builder } = params;
  if (!builder) return sampleInput;
  return (name) => sampleInput?.(name) ?? builder.sampleInput(name);
}
