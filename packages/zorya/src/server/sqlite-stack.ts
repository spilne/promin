// ---------------------------------------------------------------------------
// createSqliteZoryaStack — every store a single-process Zorya needs, on one
// Bun SQLite database, chat attachments (`blobStore`) included: one file to
// back up, and `":memory:"` stays fully ephemeral.
// ---------------------------------------------------------------------------

import { mkdirSync } from "node:fs";
import path from "node:path";
import { Database } from "bun:sqlite";
import {
  SystemWallClock,
  createWorkflowRunner,
  type WallClock,
  type WorkflowRunner,
  type WorkflowTracer,
} from "@promin/workflow";
import {
  type SqliteDatabase,
  SqliteBlobStore,
  SqliteNamespaceRegistry,
  SqliteSchedulerStorage,
  SqliteWorkerRegistry,
  SqliteWorkflowAdvertisementRegistry,
  SqliteWorkflowSchemaStore,
  SqliteWorkflowStartQueue,
  SqliteWorkflowStorage,
} from "@promin/sqlite";
import {
  SqliteAgentInstanceRegistry,
  SqliteAgentRegistry,
  SqliteDagRegistry,
  SqliteFragmentRegistry,
  SqliteKnowledgeBaseStore,
  SqliteMcpEndpointRegistry,
  SqliteMemoryStore,
  SqlitePendingApprovalStore,
  SqliteRemoteDeploymentRegistry,
  SqliteRoleRegistry,
  SqliteSecretsStorage,
  SqliteSkillRegistry,
  SqliteLeaseStore,
  SqliteUsageLedger,
} from "@promin/sqlite/agent";
import {
  SqliteEvalDatasetStore,
  SqliteEvalGateRegistry,
  SqliteEvalRunStore,
  SqliteEvalSuiteRegistry,
  SqliteLiveScoreStore,
} from "@promin/sqlite/evals";

export interface SqliteZoryaStackConfig {
  /**
   * SQLite database file. Its parent directory is created when missing.
   * `":memory:"` gives an ephemeral stack.
   */
  readonly path: string;
  /**
   * Passphrase the secrets vault derives its encryption key from. Without
   * one the stack has no `secretsStorage`. Use a stable secret: secrets
   * written under one passphrase cannot be read under another.
   */
  readonly secretsPassphrase?: string;
  /** Time source for every store and the runner. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
  /** The runner's tracer, typically `createZoryaObservability(...).workflowTracer`. */
  readonly tracer?: WorkflowTracer;
}

/** What `createSqliteZoryaStack` returns. Every store shares `db`. */
export interface SqliteZoryaStack {
  readonly db: Database;
  /** Workflow runs, steps, signals and locks. */
  readonly storage: SqliteWorkflowStorage;
  /** A runner over `storage`. */
  readonly runner: WorkflowRunner;
  /** Schedules and the scheduler's leader lock (`ZoryaScheduler`). */
  readonly schedulerStorage: SqliteSchedulerStorage;
  /** The start queue remote workers claim from (`QueuedWorkflows`). */
  readonly workflowStarts: SqliteWorkflowStartQueue;
  /** What remote workers advertise (`QueuedWorkflows`). */
  readonly advertisements: SqliteWorkflowAdvertisementRegistry;
  /** Remote workers' registrations and heartbeats (`QueuedWorkflows`). */
  readonly workerRegistry: SqliteWorkerRegistry;
  /** The namespace registry (`ZoryaServerConfig.namespaces`). */
  readonly namespaceRegistry: SqliteNamespaceRegistry;
  readonly agentRegistry: SqliteAgentRegistry;
  readonly instanceRegistry: SqliteAgentInstanceRegistry;
  readonly roleRegistry: SqliteRoleRegistry;
  readonly skillRegistry: SqliteSkillRegistry;
  readonly fragmentRegistry: SqliteFragmentRegistry;
  /** MCP endpoints this server publishes (`ZoryaMcpEndpoints`). */
  readonly mcpEndpointRegistry: SqliteMcpEndpointRegistry;
  readonly knowledgeBaseStore: SqliteKnowledgeBaseStore;
  readonly memoryStore: SqliteMemoryStore;
  /**
   * The pending-approval index thread turns record into and resume from
   * (`resolveLocalAgent({ approvals })`).
   */
  readonly pendingApprovalStore: SqlitePendingApprovalStore;
  /**
   * Thread turn leases shared by the processes on this database file
   * (`ZoryaAgents.turnGate: new AgentTurnGate({ leaseStore })`).
   */
  readonly leaseStore: SqliteLeaseStore;
  /** What committed agent turns spent (`ZoryaAgents.budgets.ledger`). */
  readonly usageLedger: SqliteUsageLedger;
  readonly dagRegistry: SqliteDagRegistry;
  /** Eval suites, promotion gates, run history and stored datasets (`ZoryaEvals`). */
  readonly evalSuiteRegistry: SqliteEvalSuiteRegistry;
  readonly evalGateRegistry: SqliteEvalGateRegistry;
  readonly evalRunStore: SqliteEvalRunStore;
  readonly evalDatasetStore: SqliteEvalDatasetStore;
  /** Live scores of production turns (`ZoryaEvals.live`). */
  readonly liveScoreStore: SqliteLiveScoreStore;
  /** Remote deployments that self-registered (`ZoryaServerConfig.remoteDeployments`). */
  readonly remoteDeploymentRegistry: SqliteRemoteDeploymentRegistry;
  /** Drafts and published versions of builder workflows (`ZoryaWorkflowBuilder`). */
  readonly workflowSchemaStore: SqliteWorkflowSchemaStore;
  /**
   * Chat attachments and other blobs, in the same database file
   * (`ZoryaServerConfig.blobs` and `resolveLocalAgent({ blobs })`).
   */
  readonly blobStore: SqliteBlobStore;
  /** Present when `secretsPassphrase` was given. */
  readonly secretsStorage?: SqliteSecretsStorage;
}

/**
 * Open (or create) one SQLite database with WAL and foreign keys on, and
 * build the workflow, scheduler, worker-protocol, namespace, agent, blob and secrets
 * stores on it, plus a runner over the workflow storage. For local apps, demos,
 * tests and small single-process deployments; larger ones build each store
 * themselves (or replace some of these, e.g. agent state on Postgres).
 *
 * ```ts
 * import { createSqliteZoryaStack } from "@promin/zorya/sqlite";
 *
 * const stack = createSqliteZoryaStack({
 *   path: "./data/zorya.db",
 *   secretsPassphrase: process.env.ZORYA_SECRETS_PASSPHRASE,
 * });
 * const workflows = new LocalWorkflows({
 *   storage: stack.storage,
 *   runner: stack.runner,
 *   definitions,
 * });
 * ```
 */
export function createSqliteZoryaStack(
  config: SqliteZoryaStackConfig & { readonly secretsPassphrase: string },
): SqliteZoryaStack & { readonly secretsStorage: SqliteSecretsStorage };
export function createSqliteZoryaStack(config: SqliteZoryaStackConfig): SqliteZoryaStack;
export function createSqliteZoryaStack(config: SqliteZoryaStackConfig): SqliteZoryaStack {
  if (config.path !== ":memory:") mkdirSync(path.dirname(config.path), { recursive: true });
  const clock = config.clock ?? SystemWallClock;
  const now = () => clock.currentTimeMs();

  const db = new Database(config.path);
  db.exec("PRAGMA journal_mode = WAL");
  db.exec("PRAGMA foreign_keys = ON");
  const sqlite: SqliteDatabase = db;

  const storage = SqliteWorkflowStorage.make({ db: sqlite, clock });
  return {
    db,
    storage,
    runner: createWorkflowRunner({
      storage,
      clock,
      ...(config.tracer !== undefined && { tracer: config.tracer }),
    }),
    schedulerStorage: SqliteSchedulerStorage.make({ db: sqlite, clock }),
    workflowStarts: SqliteWorkflowStartQueue.make({ db: sqlite, clock }),
    advertisements: SqliteWorkflowAdvertisementRegistry.make({ db: sqlite, clock }),
    workerRegistry: SqliteWorkerRegistry.make({ db: sqlite, clock }),
    namespaceRegistry: SqliteNamespaceRegistry.make({ db: sqlite, clock }),
    agentRegistry: new SqliteAgentRegistry({ db: sqlite, clock }),
    instanceRegistry: SqliteAgentInstanceRegistry.make({ db: sqlite, now }),
    roleRegistry: new SqliteRoleRegistry({ db: sqlite, clock }),
    skillRegistry: new SqliteSkillRegistry({ db: sqlite, clock }),
    fragmentRegistry: new SqliteFragmentRegistry({ db: sqlite, clock }),
    mcpEndpointRegistry: new SqliteMcpEndpointRegistry({ db: sqlite, clock }),
    knowledgeBaseStore: SqliteKnowledgeBaseStore.make({ db: sqlite }),
    memoryStore: SqliteMemoryStore.make({ db: sqlite, now }),
    pendingApprovalStore: SqlitePendingApprovalStore.make({ db: sqlite, clock }),
    leaseStore: SqliteLeaseStore.make({ db: sqlite, clock }),
    usageLedger: new SqliteUsageLedger({ db: sqlite, clock }),
    dagRegistry: new SqliteDagRegistry({ db: sqlite, clock }),
    evalSuiteRegistry: new SqliteEvalSuiteRegistry({ db: sqlite, clock }),
    evalGateRegistry: new SqliteEvalGateRegistry({ db: sqlite, clock }),
    evalRunStore: SqliteEvalRunStore.make({ db: sqlite }),
    evalDatasetStore: SqliteEvalDatasetStore.make({ db: sqlite }),
    liveScoreStore: SqliteLiveScoreStore.make({ db: sqlite }),
    remoteDeploymentRegistry: new SqliteRemoteDeploymentRegistry({ db: sqlite, clock }),
    workflowSchemaStore: SqliteWorkflowSchemaStore.make({ db: sqlite }),
    blobStore: SqliteBlobStore.make({ db: sqlite, clock }),
    ...(config.secretsPassphrase !== undefined && {
      secretsStorage: SqliteSecretsStorage.make({
        db: sqlite,
        passphrase: config.secretsPassphrase,
        now,
      }),
    }),
  };
}
