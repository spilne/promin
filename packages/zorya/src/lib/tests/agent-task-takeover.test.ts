// ---------------------------------------------------------------------------
// An agent task survives its worker, and so does its event stream: worker
// A starts an agent task (`runAgentTask`), or claims an agent run triggered
// through the operator API (either way the run negotiates the durable
// agent-event stream), and dies mid-turn: its second LLM call never
// returns and it is cut off from the server. Zorya recovers the run,
// worker B claims it and finishes the turn from the journal. A viewer of
// `/api/runs/:id/agent-stream` opened during A's drive gets A's events,
// then B's, each once and in order, and the feed closes with the run.
//
// In process: ZoryaServer + QueuedWorkflows + ZoryaWorkers over the
// server's handler, no sockets. One FakeWallClock drives everything.
// ---------------------------------------------------------------------------

import { afterEach, describe, expect, it } from "bun:test";
import { z } from "zod";
import {
  agentAction,
  tool,
  WORKER_AGENT_EVENTS_STREAM,
  type AgentActionConfig,
  type DurableAgentEventBatch,
  type LLMResponse,
} from "@promin/agent";
import { FakeWallClock, InMemoryWorkflowStorage, type Workflow } from "@promin/workflow";
import {
  InMemoryWorkerRegistry,
  InMemoryWorkflowAdvertisementRegistry,
  InMemoryWorkflowStartQueue,
} from "@promin/workflow/distributed";
import { runAgentTask, ZoryaClient, ZoryaWorker } from "@promin/zorya-client";
import { ZoryaServer } from "../../server/server.ts";
import type { Logger } from "../../server/server-config.ts";
import { QueuedWorkflows } from "../../server/services/workflows/index.ts";
import { driveUntil } from "./support/worker-bridge.ts";

const quietLogger: Logger = { log() {}, warn() {}, error() {} };
const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const c of cleanups.splice(0).reverse()) await c();
});

type AgentConfig = AgentActionConfig<never> & { outputSchema?: undefined };

/** A connection-refused error, as Bun's fetch throws it. */
function refused(): Error {
  return Object.assign(new Error("Unable to connect."), { code: "ConnectionRefused" });
}

const greet = tool({
  name: "greet",
  description: "Returns a greeting",
  parameters: z.object({ name: z.string() }),
  execute: async ({ name }) => `hello ${name}`,
  idempotent: true,
});

/** Answers each call with the next response; `undefined` hangs the call forever. */
function scriptedLlm(responses: Array<LLMResponse | undefined>) {
  let i = 0;
  return {
    chat: async (): Promise<LLMResponse> => {
      const next = responses[i++];
      if (next === undefined) return new Promise<LLMResponse>(() => {});
      return next;
    },
  };
}

function deploy() {
  const clock = FakeWallClock.create("2026-01-01T00:00:00Z");
  const storage = new InMemoryWorkflowStorage({ clock });
  const queued = new QueuedWorkflows({
    storage,
    workflowStarts: new InMemoryWorkflowStartQueue({ clock, reclaimAfterMs: 6_000 }),
    advertisements: new InMemoryWorkflowAdvertisementRegistry({ clock }),
    workerRegistry: new InMemoryWorkerRegistry({ clock }),
    clock,
    wakeups: { sleepScanIntervalMs: 100, signalScanIntervalMs: 100 },
    maintenance: { intervalMs: 500, orphanGraceMs: 1_000, workerTimeoutMs: 3_000 },
  });
  const server = new ZoryaServer({
    insecure: true,
    workflows: queued,
    remoteWorkers: {},
    clock,
    logger: quietLogger,
  });
  server.start();
  cleanups.push(() => server.stop());
  const dead = new Set<string>();

  const worker = (params: { workerId: string; agent: AgentConfig }) => {
    const client = new ZoryaClient({
      url: "http://zorya.test",
      clock,
      retry: { maxElapsedMs: 2_000 },
      fetch: async (req) => {
        if (dead.has(params.workerId)) throw refused();
        return server.handle(req);
      },
    });
    const w = new ZoryaWorker({
      client,
      workflows: [agentAction(params.agent) as unknown as Workflow<unknown, unknown>],
      workerId: params.workerId,
      clock,
      heartbeatIntervalMs: 1_000,
      controlSocket: false,
      pollWorkflowStarts: { intervalMs: 100, jitter: 0, claimHeartbeatMs: 2_000 },
      lockedRetryDelayMs: 500,
      lock: { durationMs: 6_000, heartbeatIntervalMs: 2_000 },
      // The dead worker's retries are expected noise.
      onError: () => {},
    });
    w.start();
    cleanups.push(async () => {
      if (dead.has(params.workerId)) return;
      let stopped = false;
      const stopping = w.stop({ timeoutMs: 0 }).then(() => (stopped = true));
      await driveUntil({ clock, done: () => stopped, stepMs: 50 });
      await stopping;
    });
    return w;
  };
  return { clock, storage, server, worker, crash: (id: string) => dead.add(id) };
}

/** Reads SSE records as they arrive. */
function sse(res: Response) {
  const body = res.body!.getReader();
  const decoder = new TextDecoder();
  let text = "";
  let done = false;
  const records: Array<{ event: string; id?: string; data: unknown }> = [];
  void (async () => {
    for (;;) {
      const { value, done: finished } = await body.read();
      if (finished) {
        done = true;
        return;
      }
      text += decoder.decode(value, { stream: true });
      let cut: number;
      while ((cut = text.indexOf("\n\n")) >= 0) {
        const raw = text.slice(0, cut);
        text = text.slice(cut + 2);
        const record: { event: string; id?: string; data: unknown } = { event: "", data: null };
        for (const line of raw.split("\n")) {
          if (line.startsWith("event: ")) record.event = line.slice(7);
          else if (line.startsWith("id: ")) record.id = line.slice(4);
          else if (line.startsWith("data: ")) record.data = JSON.parse(line.slice(6));
        }
        records.push(record);
      }
    }
  })();
  return {
    records,
    done: () => done,
    types: () =>
      records
        .filter((r) => r.event === "agent-event")
        .map((r) => (r.data as { type: string }).type),
  };
}

type Deployment = ReturnType<typeof deploy>;

/**
 * Worker A starts the run (`start`), runs the tool and dies on its second
 * LLM call; worker B finishes the turn. A viewer opened during A's drive
 * gets A's events, then B's, each once, and the feed closes with the run.
 */
async function takeover(
  start: (params: { dep: Deployment; a: ZoryaWorker; agentA: AgentConfig }) => Promise<void>,
): Promise<void> {
  const dep = deploy();
  const base = { name: "greeter", tools: { greet }, maxSteps: 5 };
  const agentA: AgentConfig = {
    ...base,
    llm: scriptedLlm([
      {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [{ id: "t1", name: "greet", input: { name: "world" } }],
      },
      undefined, // A dies waiting for this one.
    ]),
  };
  const a = dep.worker({ workerId: "a", agent: agentA });
  await a.ready();
  await start({ dep, a, agentA });

  const persistedTypes = async () =>
    (
      await dep.storage.readStreamChunks({
        workflowId: "agent-1",
        streamId: WORKER_AGENT_EVENTS_STREAM,
      })
    ).flatMap((c) =>
      (c.payload as DurableAgentEventBatch).events.map((e) => (e as { type: string }).type),
    );
  // A ran the tool and persisted its events, then hung on its second call.
  await driveUntil({
    clock: dep.clock,
    done: async () => (await persistedTypes()).includes("tool.end"),
    stepMs: 50,
  });
  const viewer = sse(
    await dep.server.handle(new Request("http://zorya.test/api/runs/agent-1/agent-stream")),
  );
  await driveUntil({
    clock: dep.clock,
    done: () => viewer.types().includes("tool.end"),
    stepMs: 50,
  });

  dep.crash("a");
  dep.worker({
    workerId: "b",
    agent: { ...base, llm: scriptedLlm([{ content: "All done.", finishReason: "stop" }]) },
  });
  await driveUntil({
    clock: dep.clock,
    done: async () => (await dep.storage.loadWorkflowStatus("agent-1"))?.status === "completed",
    stepMs: 100,
  });
  expect((await dep.storage.loadWorkflow("agent-1"))?.result).toMatchObject({
    answer: "All done.",
  });

  // The viewer got A's drive, then B's, and the feed closed with the run.
  await driveUntil({ clock: dep.clock, done: () => viewer.done(), stepMs: 100 });
  const types = viewer.types();
  expect(types.slice(0, types.indexOf("tool.end") + 1)).toEqual(
    expect.arrayContaining(["turn.start", "tool.start", "tool.end"]),
  );
  expect(types.at(-1)).toBe("turn.end");
  // B replayed the tool from the journal: it ran, and was reported, once.
  expect(types.filter((t) => t === "tool.start")).toHaveLength(1);
  expect(types).toEqual(await persistedTypes());
  const ids = viewer.records.filter((r) => r.event === "agent-event").map((r) => r.id);
  expect(new Set(ids).size).toBe(ids.length);
}

describe("agent task takeover", () => {
  it("a worker killed mid-turn is taken over, and the run's stream carries both drives", () =>
    takeover(async ({ a, agentA }) => {
      void runAgentTask(a, agentA, { workflowId: "agent-1", input: { task: "say hi" } }).catch(
        () => {},
      );
    }));

  it("an agent run triggered through the API streams across the takeover too", () =>
    takeover(async ({ dep }) => {
      // Queued, then claimed by A: the claim negotiates the durable stream.
      const res = await dep.server.handle(
        new Request("http://zorya.test/api/workflows/greeter/runs", {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ workflowId: "agent-1", input: { task: "say hi" } }),
        }),
      );
      expect(res.status).toBe(202);
    }));
});
