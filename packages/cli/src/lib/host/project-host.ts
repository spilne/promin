// ---------------------------------------------------------------------------
// startProjectHost — one Zorya server for a user's project: the project's
// agents, tools, skills, workflows and eval suites, discovered from its
// folders, served with the dashboard on SQLite or Postgres.
//
//   dev    SQLite under `<dataDir>/dev.db`, no auth, localhost. `promin dev`
//          restarts this host when a file changes (see dev-supervisor.ts),
//          so every boot imports the project fresh.
//   start  Postgres when the configured URL variable is set, SQLite
//          otherwise; operator keys required unless `auth.insecure`.
//
// Chat attachments (blobs) share the database, or an S3 bucket when
// `start` finds the configured bucket variable; one store serves both
// `/api/blobs` and the agents, which move a turn's inline media into it.
// ---------------------------------------------------------------------------

import { existsSync } from "node:fs";
import { hostname as osHostname } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";
import { S3Client } from "bun";
import {
  AgentTurnGate,
  DefaultAgentToolCatalog,
  InMemoryModelCatalog,
  catalogCostRegistry,
  createFileToolRegistry,
  listAllVersioned,
  resolveCredentialRef,
  resolveLocalAgent,
  resolveRemoteAgent,
  resolveRoleBinding,
  resolveSkillCatalog,
  type Agent,
  type RegisteredAgent,
  type ScanLoopTick,
  type ToolRegistry,
} from "@promin/agent";
import {
  S3BlobStore,
  SystemWallClock,
  type BlobStore,
  type WallClock,
  type Workflow,
} from "@promin/workflow";
import { WorkflowScanner } from "@promin/workflow/discovery";
import {
  LocalWorkflows,
  ZoryaAgents,
  ZoryaEvals,
  ZoryaScheduler,
  ZoryaServer,
  ZoryaSkills,
} from "@promin/zorya";
import type { ProminConfig } from "../config/config-schema.ts";
import type { ResolvedProminConfig } from "../config/load-config.ts";
import { scanEvalSuites } from "./eval-suite-scanner.ts";
import { buildModelCatalogItems, unconfiguredModelLlm, type Env } from "./model-catalog.ts";
import { openPostgresStores, openSqliteStores, type ProjectStores } from "./project-stores.ts";

export type HostMode = "dev" | "start";

/** Where the host reports what it does. */
export interface HostLogger {
  info(message: string): void;
  warn(message: string): void;
  error(message: string): void;
}

/** What the host discovered and serves. */
export interface ProjectSummary {
  readonly agents: ReadonlyArray<string>;
  readonly tools: ReadonlyArray<string>;
  readonly skills: ReadonlyArray<string>;
  readonly workflows: ReadonlyArray<string>;
  readonly evalSuites: ReadonlyArray<string>;
  /** `provider/id` of every model the host can serve. */
  readonly models: ReadonlyArray<string>;
}

export interface ProjectHost {
  /** Base URL, e.g. `http://127.0.0.1:4100`. */
  readonly url: string;
  readonly port: number;
  readonly hostname: string;
  readonly storage: { readonly kind: "sqlite" | "postgres"; readonly location: string };
  /** Where chat attachments live: the database, or `s3://<bucket>/<prefix>`. */
  readonly blobs: { readonly kind: HostBlobs["kind"]; readonly location: string };
  /** Whether the dashboard is served (the built UI was found). */
  readonly dashboard: boolean;
  /** Read what is registered now. */
  summary(): Promise<ProjectSummary>;
  /** Stop serving, stop background services and close the database. Idempotent. */
  stop(): Promise<void>;
}

/** A setting `startProjectHost` cannot run with. */
export class HostConfigError extends Error {
  readonly _tag = "HostConfigError";
  constructor(message: string) {
    super(message);
    this.name = "HostConfigError";
  }
}

/** The secrets vault passphrase `promin dev` uses when none is configured. Development data only. */
export const DEV_SECRETS_PASSPHRASE = "promin-dev-only-passphrase";

/** The namespace agent chats and runs use when none is selected. */
const DEFAULT_NAMESPACE = "default";

const consoleLogger: HostLogger = {
  info: (m) => console.log(`[promin] ${m}`),
  warn: (m) => console.warn(`[promin] ${m}`),
  error: (m) => console.error(`[promin] ${m}`),
};

function envValue(params: { readonly env: Env; readonly name: string }): string | undefined {
  const value = params.env[params.name];
  return value === undefined || value.trim() === "" ? undefined : value.trim();
}

/** Comma-separated keys, trimmed, empties dropped. */
export function splitKeys(value: string | undefined): string[] {
  return (value ?? "")
    .split(",")
    .map((k) => k.trim())
    .filter((k) => k.length > 0);
}

/** The built dashboard shipped in `@promin/zorya` (`dist/public`), or `null` when it is not built. */
export function resolveDashboardDir(): string | null {
  try {
    const manifest = fileURLToPath(import.meta.resolve("@promin/zorya/package.json"));
    const dir = path.join(path.dirname(manifest), "dist", "public");
    return existsSync(path.join(dir, "index.html")) ? dir : null;
  } catch {
    return null;
  }
}

function errorMessage(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

async function openStores(params: {
  readonly project: ResolvedProminConfig;
  readonly mode: HostMode;
  readonly env: Env;
  readonly clock: WallClock;
}): Promise<ProjectStores> {
  const { project, mode, env, clock } = params;
  const { config } = project;
  const secretsPassphrase =
    envValue({ env, name: config.secrets.passphraseEnv }) ??
    (mode === "dev" ? DEV_SECRETS_PASSPHRASE : undefined);
  const passphrase = secretsPassphrase !== undefined ? { secretsPassphrase } : {};
  if (mode === "start") {
    const url = envValue({ env, name: config.storage.postgresUrlEnv });
    if (url !== undefined) {
      return openPostgresStores({
        url,
        instanceId: `promin-${osHostname()}-${process.pid}`,
        clock,
        ...passphrase,
      });
    }
  }
  const file =
    mode === "dev"
      ? path.join(project.dataDir, "dev.db")
      : config.storage.sqlitePath !== undefined
        ? path.resolve(project.root, config.storage.sqlitePath)
        : path.join(project.dataDir, "promin.db");
  return openSqliteStores({ file, clock, ...passphrase });
}

/** The blob store a host serves, and where it keeps the bytes. */
export interface HostBlobs {
  readonly kind: "sqlite" | "postgres" | "s3";
  /** The database location, or `s3://<bucket>/<prefix>`. */
  readonly location: string;
  readonly store: BlobStore;
}

/**
 * The host's blob store: an S3 bucket when `start` finds the bucket
 * variable (`storage.blobs.s3BucketEnv`), else the stores' own database.
 * The S3 client's endpoint, region and credentials come from the `S3_*`
 * variables, else their `AWS_*` forms.
 */
export function selectBlobStore(params: {
  readonly stores: Pick<ProjectStores, "kind" | "location" | "blobStore">;
  readonly mode: HostMode;
  readonly config: ProminConfig;
  readonly env: Env;
}): HostBlobs {
  const { stores, mode, config, env } = params;
  const { s3BucketEnv, s3Prefix } = config.storage.blobs;
  const bucket = mode === "start" ? envValue({ env, name: s3BucketEnv }) : undefined;
  if (bucket === undefined) {
    return { kind: stores.kind, location: stores.location, store: stores.blobStore };
  }
  const variable = (name: string) =>
    envValue({ env, name: `S3_${name}` }) ?? envValue({ env, name: `AWS_${name}` });
  const endpoint = variable("ENDPOINT");
  const region = variable("REGION");
  const accessKeyId = variable("ACCESS_KEY_ID");
  const secretAccessKey = variable("SECRET_ACCESS_KEY");
  const sessionToken = variable("SESSION_TOKEN");
  const client = new S3Client({
    bucket,
    ...(endpoint !== undefined && { endpoint }),
    ...(region !== undefined && { region }),
    ...(accessKeyId !== undefined && { accessKeyId }),
    ...(secretAccessKey !== undefined && { secretAccessKey }),
    ...(sessionToken !== undefined && { sessionToken }),
  });
  return {
    kind: "s3",
    location: `s3://${bucket}/${s3Prefix ?? ""}`,
    store: new S3BlobStore({ client, ...(s3Prefix !== undefined && { prefix: s3Prefix }) }),
  };
}

function reportScan(params: {
  readonly logger: HostLogger;
  readonly kind: string;
  readonly tick: ScanLoopTick;
}): void {
  const { logger, kind, tick } = params;
  for (const w of tick.warnings) logger.warn(`${kind}: ${w}`);
  for (const e of tick.errors) logger.warn(`${kind}: ${e}`);
}

/**
 * Discover the project's definitions, build the services on the configured
 * stores and start serving. Resolves once every background service started.
 */
export async function startProjectHost(params: {
  readonly project: ResolvedProminConfig;
  readonly mode: HostMode;
  /** Environment variables. Default: `process.env`. */
  readonly env?: Env;
  readonly logger?: HostLogger;
  /** Time source for every store and service. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
  /** Dashboard files. Default: the build shipped in `@promin/zorya`; `null` serves no dashboard. */
  readonly uiDir?: string | null;
}): Promise<ProjectHost> {
  const { project, mode } = params;
  const { config, dirs } = project;
  const env = params.env ?? process.env;
  const logger = params.logger ?? consoleLogger;
  const clock = params.clock ?? SystemWallClock;

  // Auth is decided before anything is opened, so a refusal leaves nothing behind.
  const apiKeys = mode === "start" ? splitKeys(env[config.auth.apiKeyEnv]) : [];
  const workerApiKeys = mode === "start" ? splitKeys(env[config.auth.workerApiKeyEnv]) : [];
  const insecure = mode === "dev" || config.auth.insecure;
  if (!insecure && apiKeys.length === 0) {
    throw new HostConfigError(
      `refusing to start without operator keys: set ${config.auth.apiKeyEnv} ` +
        `(comma-separated for several), or set auth.insecure in promin.config.ts ` +
        `when another proxy authenticates requests.`,
    );
  }

  const stores = await openStores({ project, mode, env, clock });
  let toolRegistry: ToolRegistry | undefined;
  try {
    const blobs = selectBlobStore({ stores, mode, config, env });
    if (!(await stores.namespaceRegistry.get(DEFAULT_NAMESPACE))) {
      await stores.namespaceRegistry.create({ id: DEFAULT_NAMESPACE });
    }

    // Workflows: every `Workflow` exported under the workflows folder.
    let definitions: Record<string, Workflow<unknown, unknown>> = {};
    if (existsSync(dirs.workflows)) {
      const scan = await WorkflowScanner.scanFolder({ root: dirs.workflows });
      for (const w of scan.warnings) logger.warn(`workflows: ${w}`);
      definitions = scan.workflows;
    }
    const userWorkflows = Object.keys(definitions).sort();
    const workflows = new LocalWorkflows({
      storage: stores.storage,
      runner: stores.runner,
      definitions,
      clock,
    });

    // Tools: one per file under the tools folder. Loaded once: `promin dev`
    // restarts the host on changes, and production files do not change.
    let tools: ReturnType<ToolRegistry["getTools"]> = {};
    if (existsSync(dirs.tools)) {
      const registry = await createFileToolRegistry({
        dir: dirs.tools,
        watch: false,
        pollIntervalMs: false,
        clock,
        onError: (file, err) => logger.warn(`tools: ${file}: ${errorMessage(err)}`),
      });
      toolRegistry = registry;
      tools = registry.getTools();
    }

    const catalogItems = buildModelCatalogItems({ config, env });
    const models = new InMemoryModelCatalog(catalogItems);
    const costs = catalogCostRegistry(models);

    const scanSync = { sync: true, syncAfterMisses: mode === "dev" ? 1 : 3 };
    const skills = new ZoryaSkills({
      registry: stores.skillRegistry,
      ...(existsSync(dirs.skills) && {
        scan: {
          root: dirs.skills,
          ...scanSync,
          // The project's own skills: its author vouches for them.
          trusted: true,
          onTick: (tick) => reportScan({ logger, kind: "skills", tick }),
          onError: (err) => logger.warn(`skills: ${errorMessage(err)}`),
        },
      }),
    });

    const resolveAgent = async (
      recipe: RegisteredAgent,
      scope?: { readonly namespaceId?: string; readonly resourceId?: string },
    ): Promise<Agent> => {
      if (recipe.backend.type === "remote") return resolveRemoteAgent({ agent: recipe });
      const apiKey = await resolveCredentialRef({
        recipe,
        ...(stores.secretsStorage !== undefined && { secrets: stores.secretsStorage }),
        ...(scope !== undefined && { scope }),
      });
      const role = await resolveRoleBinding(recipe.backend.role, { roles: stores.roleRegistry });
      const skillCatalog = await resolveSkillCatalog({
        recipe,
        registry: stores.skillRegistry,
        skills: role.skills ?? [],
        ...(role.capabilities !== undefined && { capabilities: role.capabilities }),
        onMissing: "skip",
      });
      const namespaceId = scope?.namespaceId;
      return resolveLocalAgent(recipe, {
        runner: stores.runner,
        memory: stores.memoryStore,
        approvals: stores.pendingApprovalStore,
        blobs: blobs.store,
        ...(namespaceId !== undefined && { namespaceId }),
        skills: stores.skillRegistry,
        skillCatalog,
        role,
        costs,
        ...(apiKey !== undefined && { apiKey }),
        llm: (provider, id) =>
          models.get(provider, id)?.llm ?? unconfiguredModelLlm({ provider, id }),
        tools,
      });
    };

    const agents = new ZoryaAgents({
      registry: stores.agentRegistry,
      resolve: resolveAgent,
      memory: stores.memoryStore,
      approvals: stores.pendingApprovalStore,
      instances: stores.instanceRegistry,
      roles: stores.roleRegistry,
      models,
      toolCatalog: new DefaultAgentToolCatalog({ file: tools }),
      turnGate: new AgentTurnGate({ leaseStore: stores.leaseStore }),
      ...(existsSync(dirs.agents) && {
        scan: {
          root: dirs.agents,
          ...scanSync,
          onTick: (tick) => reportScan({ logger, kind: "agents", tick }),
          onError: (err) => logger.warn(`agents: ${errorMessage(err)}`),
        },
      }),
    });

    // Eval suites: registered at start; the Evals page runs them.
    let evalSuites: string[] = [];
    let seed: Awaited<ReturnType<typeof scanEvalSuites>>["suites"] = [];
    if (existsSync(dirs.evals)) {
      const scan = await scanEvalSuites({ root: dirs.evals });
      for (const w of scan.warnings) logger.warn(`evals: ${w}`);
      for (const e of scan.errors) logger.warn(`evals: ${e}`);
      seed = scan.suites;
      evalSuites = seed.map((s) => s.id).sort();
    }
    const evals = new ZoryaEvals({
      suites: stores.evalSuiteRegistry,
      gates: stores.evalGateRegistry,
      runs: stores.evalRunStore,
      datasets: stores.evalDatasetStore,
      workflows,
      agents,
      seed,
      clock,
    });

    const scheduler = new ZoryaScheduler({
      storage: stores.schedulerStorage,
      workflows,
      agents,
      namespaces: "all",
    });

    const uiDir = params.uiDir === undefined ? resolveDashboardDir() : params.uiDir;
    const server = new ZoryaServer({
      workflows,
      scheduler,
      agents,
      skills,
      evals,
      namespaces: stores.namespaceRegistry,
      blobs: blobs.store,
      ...(stores.secretsStorage !== undefined && { secrets: stores.secretsStorage }),
      insecure,
      apiKeys,
      // Workers may join when they have keys (or in dev, where nothing has keys).
      ...((insecure || workerApiKeys.length > 0) && {
        remoteWorkers: workerApiKeys.length > 0 ? { apiKeys: workerApiKeys } : {},
      }),
      ...(uiDir !== null && { uiDir }),
      clock,
      logger: {
        log: (m: string) => logger.info(m),
        warn: (m: string) => logger.warn(m),
        error: (m: string, ...args: unknown[]) =>
          logger.error(args.length > 0 ? `${m} ${args.map(errorMessage).join(" ")}` : m),
      },
    });

    const hostname = config.hostname ?? (mode === "dev" ? "127.0.0.1" : "0.0.0.0");
    const listening = server.listen({ port: config.port, hostname });
    try {
      await server.ready();
    } catch (err) {
      await server.stop();
      throw err;
    }
    const displayHost = listening.hostname === "0.0.0.0" ? "localhost" : listening.hostname;

    let stopped: Promise<void> | undefined;
    return {
      url: `http://${displayHost}:${listening.port}`,
      port: listening.port,
      hostname: listening.hostname,
      storage: { kind: stores.kind, location: stores.location },
      blobs: { kind: blobs.kind, location: blobs.location },
      dashboard: uiDir !== null,
      summary: async () => ({
        agents: (await listAllVersioned({ registry: stores.agentRegistry }))
          .map((a) => a.id)
          .sort(),
        tools: Object.keys(tools).sort(),
        skills: (await listAllVersioned({ registry: stores.skillRegistry }))
          .map((s) => s.id)
          .sort(),
        workflows: userWorkflows,
        evalSuites,
        models: catalogItems.map((m) => `${m.provider}/${m.id}`),
      }),
      stop: () => {
        stopped ??= (async () => {
          try {
            await server.stop();
          } finally {
            toolRegistry?.close();
            await stores.close();
          }
        })();
        return stopped;
      },
    };
  } catch (err) {
    toolRegistry?.close();
    await stores.close();
    throw err;
  }
}
