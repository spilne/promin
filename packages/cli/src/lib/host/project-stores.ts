// ---------------------------------------------------------------------------
// The stores a project host runs on: one SQLite file (development and
// small single-process deployments) or one Postgres database.
// ---------------------------------------------------------------------------

import path from "node:path";
import type {
  AgentInstanceRegistry,
  AgentRegistry,
  LeaseStore,
  MemoryStore,
  PendingApprovalStore,
  RoleRegistry,
  SecretsStorage,
  SkillRegistry,
  UsageLedger,
} from "@promin/agent";
import type {
  EvalDatasetStore,
  EvalGateRegistry,
  EvalRunStore,
  EvalSuiteRegistry,
} from "@promin/evals";
import {
  PgSchedulerStorage,
  PostgresBlobStore,
  PostgresNamespaceRegistry,
  PostgresWorkflowStorage,
  migrate,
} from "@promin/postgres";
import {
  PostgresAgentInstanceRegistry,
  PostgresAgentRegistry,
  PostgresLeaseStore,
  PostgresMemoryStore,
  PostgresPendingApprovalStore,
  PostgresRoleRegistry,
  PostgresSecretsStorage,
  PostgresSkillRegistry,
  PostgresUsageLedger,
} from "@promin/postgres/agent";
import {
  PostgresEvalDatasetStore,
  PostgresEvalGateRegistry,
  PostgresEvalRunStore,
  PostgresEvalSuiteRegistry,
} from "@promin/postgres/evals";
import {
  SystemWallClock,
  createWorkflowRunner,
  type BlobStore,
  type NamespaceRegistry,
  type WallClock,
  type WorkflowRunner,
  type WorkflowStorage,
} from "@promin/workflow";
import type { SchedulerStorage } from "@promin/workflow/scheduler";
import { createSqliteZoryaStack } from "@promin/zorya/sqlite";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";

/** Every store a project host needs, on one backend. */
export interface ProjectStores {
  readonly kind: "sqlite" | "postgres";
  /** Where the data lives: the SQLite file, or the Postgres host and database (no credentials). */
  readonly location: string;
  readonly storage: WorkflowStorage;
  readonly runner: WorkflowRunner;
  readonly schedulerStorage: SchedulerStorage;
  readonly namespaceRegistry: NamespaceRegistry;
  readonly agentRegistry: AgentRegistry;
  readonly instanceRegistry: AgentInstanceRegistry;
  readonly roleRegistry: RoleRegistry;
  readonly skillRegistry: SkillRegistry;
  readonly memoryStore: MemoryStore;
  readonly pendingApprovalStore: PendingApprovalStore;
  readonly leaseStore: LeaseStore;
  readonly usageLedger: UsageLedger;
  readonly evalSuiteRegistry: EvalSuiteRegistry;
  readonly evalGateRegistry: EvalGateRegistry;
  readonly evalRunStore: EvalRunStore;
  readonly evalDatasetStore: EvalDatasetStore;
  /** Chat attachments, in the same database (a table in the SQLite file, or in Postgres). */
  readonly blobStore: BlobStore;
  /** Present when a secrets passphrase was given. */
  readonly secretsStorage?: SecretsStorage;
  /** Close the database connection. Call after the server stopped. */
  close(): Promise<void>;
}

/** Open (or create) the SQLite file at `file`; its directory is created when missing. */
export function openSqliteStores(params: {
  readonly file: string;
  readonly secretsPassphrase?: string;
  readonly clock?: WallClock;
}): ProjectStores {
  const stack = createSqliteZoryaStack({
    path: params.file,
    ...(params.secretsPassphrase !== undefined && { secretsPassphrase: params.secretsPassphrase }),
    ...(params.clock !== undefined && { clock: params.clock }),
  });
  return {
    kind: "sqlite",
    location: path.resolve(params.file),
    storage: stack.storage,
    runner: stack.runner,
    schedulerStorage: stack.schedulerStorage,
    namespaceRegistry: stack.namespaceRegistry,
    agentRegistry: stack.agentRegistry,
    instanceRegistry: stack.instanceRegistry,
    roleRegistry: stack.roleRegistry,
    skillRegistry: stack.skillRegistry,
    memoryStore: stack.memoryStore,
    pendingApprovalStore: stack.pendingApprovalStore,
    leaseStore: stack.leaseStore,
    usageLedger: stack.usageLedger,
    evalSuiteRegistry: stack.evalSuiteRegistry,
    evalGateRegistry: stack.evalGateRegistry,
    evalRunStore: stack.evalRunStore,
    evalDatasetStore: stack.evalDatasetStore,
    blobStore: stack.blobStore,
    ...(stack.secretsStorage !== undefined && { secretsStorage: stack.secretsStorage }),
    close: async () => {
      stack.db.close();
    },
  };
}

/** `host:port/database` of a connection string, without credentials. */
export function describePostgresUrl(url: string): string {
  try {
    const parsed = new URL(url);
    return `${parsed.host}${parsed.pathname}`;
  } catch {
    return "postgres";
  }
}

/**
 * Connect to Postgres at `url`, bring the schema up to date (`migrate`) and
 * build every store on that database.
 */
export async function openPostgresStores(params: {
  readonly url: string;
  readonly instanceId: string;
  readonly secretsPassphrase?: string;
  readonly clock?: WallClock;
}): Promise<ProjectStores> {
  const clock = params.clock ?? SystemWallClock;
  const now = () => clock.currentTimeMs();
  const sql = postgres(params.url, { max: 10, onnotice: () => {} });
  try {
    const db = drizzle(sql);
    await migrate(db);
    const storage = await PostgresWorkflowStorage.create({ db, instanceId: params.instanceId });
    return {
      kind: "postgres",
      location: describePostgresUrl(params.url),
      storage,
      runner: createWorkflowRunner({ storage, clock }),
      schedulerStorage: new PgSchedulerStorage({ db, clock }),
      namespaceRegistry: new PostgresNamespaceRegistry({ db }),
      agentRegistry: new PostgresAgentRegistry({ db, clock }),
      instanceRegistry: new PostgresAgentInstanceRegistry({ db, now }),
      roleRegistry: new PostgresRoleRegistry({ db, clock }),
      skillRegistry: new PostgresSkillRegistry({ db, clock }),
      memoryStore: new PostgresMemoryStore({ db, now }),
      pendingApprovalStore: new PostgresPendingApprovalStore({ db }),
      leaseStore: new PostgresLeaseStore({ db }),
      usageLedger: new PostgresUsageLedger({ db }),
      evalSuiteRegistry: new PostgresEvalSuiteRegistry({ db, clock }),
      evalGateRegistry: new PostgresEvalGateRegistry({ db, clock }),
      evalRunStore: new PostgresEvalRunStore({ db }),
      evalDatasetStore: new PostgresEvalDatasetStore({ db }),
      blobStore: new PostgresBlobStore({ db, clock }),
      ...(params.secretsPassphrase !== undefined && {
        secretsStorage: new PostgresSecretsStorage({
          db,
          passphrase: params.secretsPassphrase,
          now,
        }),
      }),
      close: async () => {
        await sql.end({ timeout: 5 });
      },
    };
  } catch (err) {
    await sql.end({ timeout: 1 });
    throw err;
  }
}
