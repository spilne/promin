// ---------------------------------------------------------------------------
// An agent task survives its worker, and so does its event stream: worker
// A drives an agent turn and dies mid-turn (its second LLM call never
// returns, and it is cut off from the server); worker B takes the run over
// and finishes it. Each worker emits on its own bus for the run
// (`agentBus`, through the hosted definition's `busFor`) and persists the
// events, so a viewer of `/api/runs/:id/agent-stream` sees A's events,
// then B's, in order, and the feed ends with the run.
//
// In process: ZoryaServer + QueuedWorkflows + ZoryaWorkers over the
// server's handler, their control sockets bridged into the server. A hosts
// the viewer's stream live, so its events arrive live and persisted and
// must be shown once; B takes over without being asked to host (it had no
// run when it connected), so its events arrive through the persisted log.
// One FakeWallClock drives everything.
// ---------------------------------------------------------------------------

import { afterEach, describe, expect, it } from "bun:test";
import { z } from "zod";
import {
  AGENT_EVENTS_STREAM,
  agentAction,
  agentEventsOfBatch,
  tool,
  type AgentActionConfig,
  type LLMResponse,
} from "@promin/agent";
import { FakeWallClock, InMemoryWorkflowStorage, type Workflow } from "@promin/workflow";
import {
  InMemoryWorkerRegistry,
  InMemoryWorkflowAdvertisementRegistry,
  InMemoryWorkflowStartQueue,
} from "@promin/workflow/distributed";
import { ZoryaClient, ZoryaWorker } from "@promin/zorya-client";
import { ZoryaServer } from "../../server/server.ts";
import type { Logger } from "../../server/server-config.ts";
import { QueuedWorkflows } from "../../server/services/workflows/index.ts";
import { bridgedWebSocket, driveUntil } from "./support/worker-bridge.ts";

const quietLogger: Logger = { log() {}, warn() {}, error() {} };
const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const c of cleanups.splice(0).reverse()) await c();
});

/** A connection-refused error, as Bun's fetch throws it. */
function refused(): Error {
  return Object.assign(new Error("Unable to connect."), { code: "ConnectionRefused" });
}

/** Held until the test opens it, so the viewer is watching before the tool runs. */
let openGate!: () => void;
let gate = new Promise<void>((resolve) => (openGate = resolve));

const greet = tool({
  name: "greet",
  description: "Returns a greeting",
  parameters: z.object({ name: z.string() }),
  execute: async ({ name }) => {
    await gate;
    return `hello ${name}`;
  },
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

  const worker = (params: {
    workerId: string;
    agent: AgentActionConfig<never> & { outputSchema?: undefined };
  }) => {
    const client = new ZoryaClient({
      url: "http://zorya.test",
      clock,
      retry: { maxElapsedMs: 2_000 },
      fetch: async (req) => {
        if (dead.has(params.workerId)) throw refused();
        return server.handle(req);
      },
    });
    const w: ZoryaWorker = new ZoryaWorker({
      client,
      workflows: [
        agentAction({ ...params.agent, busFor: (id) => w.agentBus(id) }) as unknown as Workflow<
          unknown,
          unknown
        >,
      ],
      workerId: params.workerId,
      clock,
      heartbeatIntervalMs: 1_000,
      controlSocket: { WebSocketImpl: bridgedWebSocket({ server }), reconnectDelayMs: 1_000 },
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
  return { clock, storage, queued, server, worker, crash: (id: string) => dead.add(id) };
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
  return { records, done: () => done };
}

describe("agent task takeover", () => {
  it("a worker killed mid-turn is taken over and the run's stream carries both drives", async () => {
    gate = new Promise<void>((resolve) => (openGate = resolve));
    const dep = deploy();
    const base = { name: "greeter", tools: { greet }, maxSteps: 5 };
    const a = dep.worker({
      workerId: "a",
      agent: {
        ...base,
        llm: scriptedLlm([
          {
            content: null,
            finishReason: "tool_calls",
            toolCalls: [{ id: "t1", name: "greet", input: { name: "world" } }],
          },
          undefined, // A dies waiting for this one.
        ]),
      },
    });
    await a.ready();
    await dep.queued.trigger("greeter", { task: "say hi" }, { workflowId: "agent-1" });

    // A viewer opens the feed while A drives the run, then the tool runs.
    await driveUntil({ clock: dep.clock, done: () => a.agentBus("agent-1") !== undefined });
    const viewer = sse(
      await dep.server.handle(new Request("http://zorya.test/api/runs/agent-1/agent-stream")),
    );
    await driveUntil({
      clock: dep.clock,
      done: () => viewer.records.some((r) => r.event === "hosted"),
    });
    openGate();
    // Live: the viewer has A's tool events before they are persisted.
    const seenLive = (type: string) =>
      viewer.records.some((r) => (r.data as { type?: string } | null)?.type === type);
    await driveUntil({ clock: dep.clock, done: () => seenLive("tool.end"), stepMs: 1 });
    const persisted = async () =>
      (
        await dep.storage.readStreamChunks({ workflowId: "agent-1", streamId: AGENT_EVENTS_STREAM })
      ).flatMap((c) => agentEventsOfBatch(c.payload));
    expect((await persisted()).some((e) => e.event.type === "tool.end")).toBe(false);
    // A persisted its events, then hung on its second call.
    await driveUntil({
      clock: dep.clock,
      done: async () => (await persisted()).some((e) => e.event.type === "tool.end"),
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
      maxSteps: 2_000,
    });
    expect((await dep.storage.loadWorkflow("agent-1"))?.result).toMatchObject({
      answer: "All done.",
    });

    // Two drives, in order: A's up to the tool, B's to the answer.
    const events = await persisted();
    const epochs = [...new Set(events.map((e) => e.epoch))];
    expect(epochs).toHaveLength(2);
    expect(epochs[0]!).toBeLessThan(epochs[1]!);
    const byDrive = epochs.map((epoch) =>
      events.filter((e) => e.epoch === epoch).map((e) => e.event.type),
    );
    expect(byDrive[0]).toEqual(expect.arrayContaining(["turn.start", "tool.start", "tool.end"]));
    expect(byDrive[1]).toContain("turn.end");
    expect(byDrive[1]).not.toContain("tool.start"); // B replayed the tool from the journal

    // A hosted the stream live while it drove the run.
    expect(viewer.records.some((r) => r.event === "hosted")).toBe(true);
    // The viewer saw every persisted event once, in order, then the end.
    await driveUntil({ clock: dep.clock, done: () => viewer.done(), stepMs: 500 });
    const seen = viewer.records.filter((r) => r.event === "agent-event");
    expect(seen.map((r) => r.id)).toEqual(events.map((e) => `${e.epoch}.${e.seq}`));
    expect(viewer.records.at(-1)).toMatchObject({ event: "end", data: { status: "completed" } });
  });
});
