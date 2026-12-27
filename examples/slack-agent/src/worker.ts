import { hostname } from "node:os";
import { AgentHost, AgentJobWorker, AgentTurnGate, reportJobsTo } from "@promin/agent";
import { SlackClient } from "@promin/agent-slack";
import { KubernetesSandboxHost } from "@promin/container/workspace";
import { PostgresWorkflowStorage } from "@promin/postgres";
import { PostgresAgentInbox, PostgresLeaseStore } from "@promin/postgres/agent";
import { createWorkflowRunner } from "@promin/workflow";
import { KubeConfig } from "@kubernetes/client-node";
import { buildAgent } from "./agent.ts";
import { openSecrets, readConfig, readSettings, readSkills, type AgentConfig } from "./config.ts";
import type { Settings } from "./config.ts";
import { RepositoryHeads, connect } from "./database.ts";
import { log } from "./log.ts";
import { Publisher } from "./publish.ts";

/** Runs turns and background jobs. Every worker can take every thread and every job. */
export async function runWorker(): Promise<void> {
  const settings = readSettings();
  const config = await readConfig(settings);
  const secrets = openSecrets(settings);
  const database = await connect(await secrets.read("DATABASE_URL"));
  const { db, sql } = database;
  const ownerId = `${hostname()}-${process.pid}`;
  const inbox = new PostgresAgentInbox({ db, namespaceId: config.name });
  const leaseMs = settings.LEASE_MS;
  const built = await buildAgent({
    config,
    skills: await readSkills(settings),
    database,
    secrets,
    runner: createWorkflowRunner({
      storage: await PostgresWorkflowStorage.create({ db, instanceId: ownerId }),
      lock: { durationMs: leaseMs, heartbeatIntervalMs: Math.floor(leaseMs / 3) },
    }),
    slack: new SlackClient({
      baseUrl: settings.SLACK_API_URL,
      token: () => secrets.read("SLACK_BOT_TOKEN"),
    }),
    hosts: createSandboxHosts({ settings, config }),
    heads: new RepositoryHeads(sql),
    publisher: new Publisher({
      githubApiUrl: settings.GITHUB_API_URL,
      githubToken: () => secrets.read("GITHUB_TOKEN"),
    }),
    onStale: (error) => {
      // The engine would show this to the model as a failed tool and go on.
      log("replaced", { error: error.message });
      process.exit(1);
    },
  });
  const { approvers } = config;
  const host = new AgentHost({
    agent: built.agent,
    namespaceId: config.name,
    channel: built.channel,
    inbox,
    gate: new AgentTurnGate({ leaseStore: new PostgresLeaseStore({ db }), defaultTtlMs: leaseMs }),
    ownerId,
    concurrency: settings.MAX_TURNS_PER_WORKER,
    ...(approvers && { mayDecide: ({ by }) => approvers.includes(by) }),
    onEvent: (event) => {
      const { type } = event;
      const item = event.item && { threadId: event.item.threadId, item: event.item.id };
      if (type === "error") log("turn-error", { ...item, error: String(event.error) });
      else log(type, { ...item, ...(type === "turn-ended" && { outcome: event.outcome }) });
    },
  });
  const jobWorker = new AgentJobWorker({
    store: built.jobStore,
    namespaceId: config.name,
    handlers: built.jobHandlers.map(({ kind, run }) => ({
      kind,
      run: (context) => {
        const { id, attempts } = context.job;
        log("job-started", { job: id, kind, attempts });
        return run(context);
      },
    })),
    report: reportJobsTo(inbox),
    concurrency: settings.MAX_JOBS_PER_WORKER,
    leaseMs,
    onError: ({ error, job }) => log("job-error", { job: job?.id, error: String(error) }),
  });
  process.once("SIGTERM", async () => {
    // Turns and jobs are durable: let go of them, and another worker carries on.
    await Promise.allSettled([host.handOver(), jobWorker.stop()]);
    process.exit(0);
  });
  host.start();
  if (built.jobHandlers.length > 0) jobWorker.start();
  log("worker-started", { ownerId, sandboxes: config.sandboxes.map(({ name }) => name) });
}

function createSandboxHosts(params: { settings: Settings; config: AgentConfig }) {
  const { settings, config: agentConfig } = params;
  const kubeConfig = new KubeConfig();
  kubeConfig.loadFromCluster();
  const longestMs = agentConfig.limits.jobMinutes * 60_000 + 60_000;
  const config = {
    kubeConfig,
    namespace: settings.SANDBOX_NAMESPACE,
    networkIsolation: settings.SANDBOX_NETWORK,
    imagePullPolicy: settings.SANDBOX_PULL_POLICY,
    limits: {
      cpu: settings.SANDBOX_CPU,
      memory: settings.SANDBOX_MEMORY,
      "ephemeral-storage": settings.SANDBOX_DISK,
    },
    requests: { cpu: "100m", memory: "256Mi", "ephemeral-storage": "256Mi" },
    runTimeoutMs: longestMs,
    maxLifetimeMs: Math.max(4 * 60 * 60_000, longestMs + 60 * 60_000),
    ...(settings.SANDBOX_RUNTIME_CLASS && { runtimeClassName: settings.SANDBOX_RUNTIME_CLASS }),
  };
  const claimName = settings.SHARED_VOLUME_CLAIM;
  return {
    image: new KubernetesSandboxHost(config),
    ...(claimName && {
      mirror: new KubernetesSandboxHost({
        ...config,
        scratchPath: "/workspace",
        sharedVolumes: [{ mountPath: "/shared", source: { persistentVolumeClaim: { claimName } } }],
      }),
    }),
  };
}
