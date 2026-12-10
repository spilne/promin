import { drizzle } from "drizzle-orm/postgres-js";
import { sql } from "drizzle-orm";
import postgres from "postgres";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import {
  PgLeaderLeaseStore,
  PgSchedulerStorage,
  PgWorkflowAdvertisementRegistry,
  PgWorkflowStartQueue,
  PostgresBlobStore,
  PostgresNamespaceRegistry,
  PostgresWorkerRegistry,
  PostgresWorkflowStorage,
  PostgresWorkflowVersionRegistry,
  migrate,
} from "@promin/postgres";
import {
  QueuedWorkflows,
  ZoryaScheduler,
  ZoryaServer,
  createJsonLogger,
  createZoryaObservability,
} from "@promin/zorya";
import {
  DurableSecurityAudit,
  createZoryaSecurity,
  googleLoginProvider,
  oidcLoginProvider,
} from "@promin/zorya/security";
import { PostgresSecurityStore, migrateSecurityStore } from "@promin/zorya/security/postgres";
import { PostgresRequestQuota, type RequestQuotaConfig } from "./quota.ts";
import type { ReferenceHostSettings } from "./settings.ts";

export interface ReferenceDatabase {
  readonly db: DrizzleDb;
  close(): Promise<void>;
}

export interface ReferenceHost {
  readonly server: ZoryaServer;
  close(): Promise<void>;
}

export function referenceRequestQuotaConfig(
  settings: ReferenceHostSettings,
  db: DrizzleDb,
): RequestQuotaConfig {
  return {
    db,
    perMinute: settings.rateLimitPerMinute,
    perSourceDay: settings.sourceQuotaPerDay,
    trustProxyHeaders: settings.trustProxyHeaders,
  };
}

export function createReferenceDatabase(settings: ReferenceHostSettings): ReferenceDatabase {
  const client = postgres(settings.databaseUrl, {
    max: settings.poolMax,
    connection: { statement_timeout: settings.statementTimeoutMs },
  });
  return {
    db: drizzle(client) as unknown as DrizzleDb,
    close: () => client.end({ timeout: 5 }),
  };
}

export async function runReferenceMigrations(
  settings: ReferenceHostSettings,
  database: ReferenceDatabase,
): Promise<void> {
  const logger = createJsonLogger();
  await migrate(database.db, {
    migrationsFolder: settings.workflowMigrations,
    logger: { info: logger.log, error: logger.error },
  });
  await migrateSecurityStore(database.db, {
    migrationsFolder: settings.securityMigrations,
    logger: { info: logger.log, error: logger.error },
  });
  if (settings.enablePgvector)
    await database.db.execute(sql`CREATE EXTENSION IF NOT EXISTS vector`);
  await new PostgresRequestQuota(referenceRequestQuotaConfig(settings, database.db)).ensureSchema();
}

export async function createReferenceHost(
  settings: ReferenceHostSettings,
  database = createReferenceDatabase(settings),
): Promise<ReferenceHost> {
  const db = database.db;
  const storage = await PostgresWorkflowStorage.create({
    db,
    instanceId: settings.instanceId,
  });
  const workerRegistry = await PostgresWorkerRegistry.create({
    db,
    instanceId: settings.instanceId,
  });
  const versionRegistry = new PostgresWorkflowVersionRegistry(db);
  const cluster = {
    instanceId: settings.instanceId,
    leases: new PgLeaderLeaseStore({ db }),
  };
  const workflows = new QueuedWorkflows({
    storage,
    workflowStarts: new PgWorkflowStartQueue({ db }),
    advertisements: new PgWorkflowAdvertisementRegistry({ db }),
    workerRegistry,
    versionRegistry,
    cluster,
  });
  const scheduler = new ZoryaScheduler({
    storage: new PgSchedulerStorage({ db }),
    workflows,
    instanceId: settings.instanceId,
  });
  const securityStore = new PostgresSecurityStore({ db });
  const audit = new DurableSecurityAudit({
    store: securityStore,
    activeKeyId: settings.auditKeyId,
    keys: { [settings.auditKeyId]: settings.auditHmacKey },
  });
  const providerConfig = {
    clientId: settings.oidc.clientId,
    clientSecret: settings.oidc.clientSecret,
  };
  const loginProvider =
    settings.oidc.provider === "google"
      ? googleLoginProvider(providerConfig)
      : oidcLoginProvider({
          ...providerConfig,
          issuer: settings.oidc.issuer!,
          ...(settings.oidc.groupsClaim && {
            groupsClaim: settings.oidc.groupsClaim,
          }),
        });
  const security = createZoryaSecurity({
    store: securityStore,
    loginProviders: [loginProvider],
    publicBaseUrl: settings.publicBaseUrl,
    allowedDomains: settings.allowedDomains,
    adminEmails: settings.adminEmails,
    auditSink: audit,
    secret: settings.sessionSecret,
  });
  const quota = new PostgresRequestQuota(referenceRequestQuotaConfig(settings, db));
  const observability = createZoryaObservability({
    tracing: true,
    metrics: { prometheus: true },
  });
  const server = ZoryaServer.builder()
    .workflows(workflows)
    .scheduler(scheduler)
    .security(security)
    .remoteWorkers({ credentials: settings.workerCredentials, workerRegistry })
    .namespaces(new PostgresNamespaceRegistry({ db }))
    .blobs(new PostgresBlobStore({ db }))
    .requestAdmission((request) => quota.admit(request))
    .observability(observability)
    .logger(createJsonLogger())
    .publicBaseUrl(settings.publicBaseUrl)
    .uiDir(settings.uiDir)
    .build();
  return {
    server,
    close: async () => {
      await server.stop();
      await database.close();
    },
  };
}
