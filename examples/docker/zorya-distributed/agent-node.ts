import { mkdir } from "node:fs/promises";
import { hostname } from "node:os";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import {
  AgentTurnGate,
  resolveLocalAgent,
  type LLMProvider,
  type RegisteredAgent,
} from "@promin/agent";
import {
  PgLeaderLeaseStore,
  PostgresWorkerRegistry,
  PostgresWorkflowStorage,
  PostgresWorkflowVersionRegistry,
} from "@promin/postgres";
import {
  PostgresAgentInstanceRegistry,
  PostgresAgentRegistry,
  PostgresLeaseStore,
  PostgresMemoryStore,
  PostgresPendingApprovalStore,
  PostgresRoleRegistry,
} from "@promin/postgres/agent";
import { createWorkflowRunner } from "@promin/workflow";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { LocalWorkflows, ZoryaAgents, ZoryaServer } from "@promin/zorya";

import {
  createCoordinatorFetch,
  createDataQualityAgent,
  createProfileTool,
  dataQualityAgentId,
} from "./data-quality.ts";

interface Registration {
  readonly deploymentId: string;
  readonly heartbeatPath: string;
  readonly unregisterPath: string;
  readonly ttlMs: number;
}

const agentId = required("AGENT_ID");
const agentApiKey = required("AGENT_API_KEY");
const agentWorkerApiKey = required("AGENT_WORKER_API_KEY");
const databaseUrl = required("DATABASE_URL");
const sharedDir = required("SHARED_DIR");
const coordinatorUrl = process.env.ZORYA_URL ?? "http://central:4100";
const coordinatorApiKey = required("ZORYA_API_KEY");
const publicUrl = required("AGENT_PUBLIC_URL").replace(/\/+$/, "");
const port = Number(process.env.PORT ?? 4200);
const instanceId = hostname();

await mkdir(sharedDir, { recursive: true });
const sql = postgres(databaseUrl, { max: 10, onnotice: () => {} });
const db = drizzle(sql) as unknown as DrizzleDb;
const storage = await PostgresWorkflowStorage.create({ db, instanceId });
const runner = createWorkflowRunner({
  storage,
  lock: { durationMs: 30_000, heartbeatIntervalMs: 5_000 },
});
const workflows = new LocalWorkflows({
  storage,
  runner,
  definitions: {},
  versionRegistry: new PostgresWorkflowVersionRegistry(db),
  cluster: { instanceId, leases: new PgLeaderLeaseStore({ db }) },
});
const agentRegistry = new PostgresAgentRegistry({ db });
const memory = new PostgresMemoryStore({ db });
const approvals = new PostgresPendingApprovalStore({ db });

const hostsDataQuality = agentId === "research-agent";
const registeredAgentIds = hostsDataQuality ? [agentId, dataQualityAgentId] : [agentId];

for (const id of registeredAgentIds) {
  if (await agentRegistry.get({ id })) continue;
  const isDataQuality = id === dataQualityAgentId;
  await agentRegistry
    .register({
      id,
      version: "v1",
      backend: {
        type: "local",
        model: { provider: "mock", id: "echo-v1" },
        role: {
          inline: {
            systemPrompt: isDataQuality
              ? "Profile the sample dataset selected in the data-quality app."
              : `You are ${id}, a deterministic Docker example agent.`,
            tools: isDataQuality ? ["profileDataset"] : [],
          },
        },
      },
      metadata: {
        description: `Replicated agent behind ${publicUrl}`,
        capabilities: ["chat"],
        tags: ["docker", "distributed", "replicated"],
      },
    })
    .catch(async (error: unknown) => {
      if (!(await agentRegistry.get({ id }))) throw error;
    });
}

const llm: LLMProvider = {
  chat: async ({ messages }) => {
    const task = String(messages.at(-1)?.content ?? "");
    return {
      content: `${agentId} on ${instanceId} heard: ${task}`,
      finishReason: "stop",
    };
  },
};
const dataQualityModel = createDataQualityAgent();
const profileTool = createProfileTool(createCoordinatorFetch(coordinatorUrl, coordinatorApiKey));
const agents = new ZoryaAgents({
  registry: agentRegistry,
  memory,
  approvals,
  instances: new PostgresAgentInstanceRegistry({ db }),
  roles: new PostgresRoleRegistry({ db }),
  turnGate: new AgentTurnGate({
    leaseStore: new PostgresLeaseStore({ db }),
    defaultTtlMs: 60_000,
  }),
  workerId: instanceId,
  turnRecovery: { intervalMs: 2_000, graceMs: 2_000 },
  resolve: (recipe: RegisteredAgent) =>
    resolveLocalAgent(recipe, {
      runner,
      memory,
      approvals,
      llm: () => (recipe.id === dataQualityAgentId ? dataQualityModel : llm),
      tools: recipe.id === dataQualityAgentId ? { profileDataset: profileTool } : {},
    }),
});
const server = new ZoryaServer({
  workflows,
  agents,
  apiKeys: [agentApiKey],
  remoteWorkers: {
    apiKeys: [agentWorkerApiKey],
    workerRegistry: await PostgresWorkerRegistry.create({ db, instanceId }),
  },
});
const listening = server.listen({ port, hostname: "0.0.0.0" });
await server.ready();

let registration: Registration | undefined;
let heartbeatTimer: ReturnType<typeof setInterval> | undefined;
let stopping = false;

await registerUntilReady();
console.log(`[${agentId}] ${instanceId} ready on ${publicUrl} (local port ${listening.port})`);

async function registerUntilReady(): Promise<void> {
  while (!stopping) {
    try {
      registration = await register();
      scheduleHeartbeat(registration);
      console.log(`[${agentId}] ${instanceId} registered as ${registration.deploymentId}`);
      return;
    } catch (error) {
      console.warn(`[${agentId}] registration failed; retrying`, messageOf(error));
      await Bun.sleep(1_000);
    }
  }
}

async function register(): Promise<Registration> {
  const response = await coordinatorFetch("/api/remote-deployments/register", {
    method: "POST",
    body: JSON.stringify({
      endpoint: publicUrl,
      agents: registeredAgentIds,
      auth: { kind: "bearer", token: agentApiKey },
      ttlMs: 15_000,
    }),
  });
  if (!response.ok) throw new Error(`register: ${response.status} ${await response.text()}`);
  return (await response.json()) as Registration;
}

function scheduleHeartbeat(current: Registration): void {
  if (heartbeatTimer) clearInterval(heartbeatTimer);
  heartbeatTimer = setInterval(() => void heartbeat(current), Math.floor(current.ttlMs / 3));
}

async function heartbeat(current: Registration): Promise<void> {
  if (stopping || registration?.deploymentId !== current.deploymentId) return;
  try {
    const response = await coordinatorFetch(current.heartbeatPath, { method: "POST" });
    if (response.status === 410) {
      registration = undefined;
      if (heartbeatTimer) clearInterval(heartbeatTimer);
      await registerUntilReady();
      return;
    }
    if (!response.ok) throw new Error(`${response.status} ${await response.text()}`);
  } catch (error) {
    console.warn(`[${agentId}] heartbeat failed; will retry`, messageOf(error));
  }
}

async function coordinatorFetch(path: string, init: RequestInit): Promise<Response> {
  return fetch(`${coordinatorUrl}${path}`, {
    ...init,
    headers: {
      authorization: `Bearer ${coordinatorApiKey}`,
      "content-type": "application/json",
      ...init.headers,
    },
  });
}

async function stop(): Promise<void> {
  if (stopping) return;
  stopping = true;
  if (heartbeatTimer) clearInterval(heartbeatTimer);
  if (registration) {
    await coordinatorFetch(registration.unregisterPath, { method: "DELETE" }).catch(() => {});
  }
  await server.stop();
  await sql.end({ timeout: 2 });
}

process.on("SIGINT", () => void stop());
process.on("SIGTERM", () => void stop());

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required`);
  return value;
}

function messageOf(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
