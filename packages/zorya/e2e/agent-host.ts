// ---------------------------------------------------------------------------
// One replica of a Zorya deployment that hosts local agents, for the
// multi-replica end-to-end tests. Every replica is this same program on the
// same Postgres database and the same shared directory; nothing a request
// needs lives in one process, so any replica can take any request.
//
//   DATABASE_URL=postgres://… PORT=4410 INSTANCE_ID=a SHARED_DIR=/mnt/shared \
//     bun --conditions=@promin/source packages/zorya/e2e/agent-host.ts
//
// Tuning (ms): LEASE_TTL_MS (thread turn lease), LOCK_MS / LOCK_BEAT_MS (run
// lock and its heartbeat), RECOVERY_MS / GRACE_MS (interrupted-turn
// recovery), SCAN_MS (fragment folder scan), CANCEL_WATCH_MS.
// The database must be migrated (`migrate` from @promin/postgres) first.
// Prints `READY <port>` once every service started.
//
// The model is scripted by the task text, so runs need no provider key and
// are the same on every replica:
//   echo:<text>            answers "<instance> says <text>"
//   slow:<ms>:<text>       the same, after <ms> (stops at once when cancelled)
//   write:<file>:<text>    calls the approval-gated writeFile tool, then answers
//   read:<file>            calls readFile, then answers with what it read
// ---------------------------------------------------------------------------

import { mkdir } from "node:fs/promises";
import path from "node:path";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import {
  AgentTurnGate,
  createFilesystemTools,
  resolveLocalAgent,
  type LLMProvider,
  type RegisteredAgent,
} from "@promin/agent";
import {
  PgLeaderLeaseStore,
  PgSchedulerStorage,
  PostgresWorkerRegistry,
  PostgresWorkflowStorage,
  PostgresWorkflowVersionRegistry,
} from "@promin/postgres";
import {
  PostgresAgentInstanceRegistry,
  PostgresAgentRegistry,
  PostgresFragmentRegistry,
  PostgresLeaseStore,
  PostgresMemoryStore,
  PostgresPendingApprovalStore,
  PostgresRoleRegistry,
} from "@promin/postgres/agent";
import { createWorkflowRunner } from "@promin/workflow";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import {
  LocalWorkflows,
  ZoryaAgents,
  ZoryaFragments,
  ZoryaScheduler,
  ZoryaServer,
} from "../src/index.ts";

const env = (name: string, fallback: number) => Number(process.env[name] ?? fallback);
const url = process.env.DATABASE_URL;
if (!url) throw new Error("DATABASE_URL is required");
const sharedDir = process.env.SHARED_DIR;
if (!sharedDir) throw new Error("SHARED_DIR is required");
const port = env("PORT", 4410);
const instanceId = process.env.INSTANCE_ID ?? `agent-host-${process.pid}`;

const workspace = path.join(sharedDir, "workspace");
const fragmentRoot = path.join(sharedDir, "fragments");
await mkdir(workspace, { recursive: true });
await mkdir(fragmentRoot, { recursive: true });

const sql = postgres(url, { max: 10, onnotice: () => {} });
const db = drizzle(sql) as unknown as DrizzleDb;

const cluster = { instanceId, leases: new PgLeaderLeaseStore({ db }) };
const storage = await PostgresWorkflowStorage.create({ db, instanceId });
const runner = createWorkflowRunner({
  storage,
  lock: {
    durationMs: env("LOCK_MS", 120_000),
    heartbeatIntervalMs: env("LOCK_BEAT_MS", 30_000),
  },
});
const workflows = new LocalWorkflows({
  storage,
  runner,
  definitions: {},
  versionRegistry: new PostgresWorkflowVersionRegistry(db),
  cluster,
});

const agentRegistry = new PostgresAgentRegistry({ db });
const memory = new PostgresMemoryStore({ db });
const approvals = new PostgresPendingApprovalStore({ db });
const fragmentRegistry = new PostgresFragmentRegistry({ db });

/** The newest user or tool message decides what the scripted model does next. */
const llm: LLMProvider = {
  chat: async ({ messages, signal }) => {
    const last = messages[messages.length - 1];
    if (last?.role === "tool") {
      return {
        content: `${instanceId} got: ${String(last.content)}`,
        finishReason: "stop",
      };
    }
    const task = typeof last?.content === "string" ? last.content : "";
    if (task.startsWith("[Scheduled trigger")) console.log(`SCHEDULED ${instanceId} ${task}`);
    const write = /write:([^:\s]+):(.*)/s.exec(task);
    if (write) {
      return {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [
          {
            id: `write-${write[1]}`,
            name: "writeFile",
            input: { path: write[1], content: write[2] },
          },
        ],
      };
    }
    const read = /read:(\S+)/.exec(task);
    if (read) {
      return {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [{ id: `read-${read[1]}`, name: "readFile", input: { path: read[1] } }],
      };
    }
    const slow = /(?:slow|streamkill):(\d+):(.*)/s.exec(task);
    if (slow) {
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(resolve, Number(slow[1]));
        signal?.addEventListener(
          "abort",
          () => {
            clearTimeout(timer);
            reject(new DOMException("aborted", "AbortError"));
          },
          { once: true },
        );
      });
      return { content: `${instanceId} says ${slow[2]}`, finishReason: "stop" };
    }
    const echo = /echo:(.*)/s.exec(task);
    return {
      content: `${instanceId} says ${echo ? echo[1] : task}`,
      finishReason: "stop",
    };
  },
  chatStream: async function* (params) {
    const last = params.messages[params.messages.length - 1];
    const task = typeof last?.content === "string" ? last.content : "";
    const interrupted = /streamkill:(\d+):(.*)/s.exec(task);
    if (interrupted) {
      yield { delta: `${instanceId} partial ` };
      await new Promise<void>((resolve, reject) => {
        const timer = setTimeout(resolve, Number(interrupted[1]));
        params.signal?.addEventListener(
          "abort",
          () => {
            clearTimeout(timer);
            reject(new DOMException("aborted", "AbortError"));
          },
          { once: true },
        );
      });
      yield { delta: `${instanceId} says ${interrupted[2]}` };
      yield { delta: "", finishReason: "stop" };
      return;
    }
    const response = await llm.chat(params);
    if (response.content) yield { delta: response.content };
    yield {
      delta: "",
      finishReason: response.finishReason,
      ...(response.toolCalls !== undefined && {
        toolCalls: response.toolCalls,
      }),
      ...(response.usage !== undefined && { usage: response.usage }),
    };
  },
};

const files = createFilesystemTools({ rootDir: workspace });
const turnGate = new AgentTurnGate({
  leaseStore: new PostgresLeaseStore({ db }),
  defaultTtlMs: env("LEASE_TTL_MS", 300_000),
});
const agents = new ZoryaAgents({
  registry: agentRegistry,
  memory,
  approvals,
  instances: new PostgresAgentInstanceRegistry({ db }),
  roles: new PostgresRoleRegistry({ db }),
  turnGate,
  workerId: instanceId,
  streaming: { cancelWatchMs: env("CANCEL_WATCH_MS", 2_000) },
  turnRecovery: {
    intervalMs: env("RECOVERY_MS", 15_000),
    graceMs: env("GRACE_MS", 10_000),
    onTurn: (event) => console.log(`RECOVERY ${instanceId} ${event.workflowId} ${event.outcome}`),
  },
  resolve: (recipe: RegisteredAgent) =>
    resolveLocalAgent(recipe, {
      runner,
      memory,
      approvals,
      llm: () => llm,
      tools: { readFile: files.readFile, writeFile: files.writeFile },
    }),
});
const schedulePollMs = env("SCHEDULE_MS", 1_000);
const scheduler = new ZoryaScheduler({
  storage: new PgSchedulerStorage({ db }),
  workflows,
  agents,
  instanceId,
  pollIntervalMs: schedulePollMs,
  leaderLockTtlMs: Math.max(schedulePollMs * 3, 500),
  onError: (event) =>
    console.error(
      `SCHEDULER ${instanceId} ${event.phase} ${event.scheduleId ?? "-"} ${String(event.error)}`,
    ),
});
const fragments = new ZoryaFragments({
  registry: fragmentRegistry,
  scan: {
    root: fragmentRoot,
    intervalMs: env("SCAN_MS", 5_000),
    onTick: (tick) => {
      if (tick.changed.length > 0) console.log(`SCANNED ${instanceId} ${tick.changed.join(",")}`);
    },
  },
});

// Every replica registers the same recipe; the registry reuses the stored version.
if (!(await agentRegistry.get({ id: "worker" }))) {
  await agentRegistry
    .register({
      id: "worker",
      version: "v1",
      backend: {
        type: "local",
        model: { provider: "scripted", id: "task-script" },
        role: {
          inline: {
            systemPrompt: "A scripted test agent.",
            tools: ["readFile", "writeFile"],
          },
        },
      },
    })
    .catch(async (err: unknown) => {
      // A peer registered it in between.
      if (!(await agentRegistry.get({ id: "worker" }))) throw err;
    });
}

const server = new ZoryaServer({
  insecure: true,
  workflows,
  scheduler,
  agents,
  fragments,
  remoteWorkers: {
    workerRegistry: await PostgresWorkerRegistry.create({ db, instanceId }),
  },
  logger: {
    log: () => {},
    warn: () => {},
    error: (m, ...a) => console.error(`[${instanceId}] ${m}`, ...a),
  },
});
const handle = server.listen({ port, hostname: "127.0.0.1" });
await server.ready();
console.log(`READY ${handle.port}`);

const shutdown = async () => {
  await server.stop();
  await sql.end({ timeout: 2 });
  process.exit(0);
};
process.on("SIGTERM", () => void shutdown());
process.on("SIGINT", () => void shutdown());
