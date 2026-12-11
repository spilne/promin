// ---------------------------------------------------------------------------
// runAgentTask and ZoryaWorker.agentBus: the agent run emits on the
// worker's bus for that run, which exists only while the worker drives it.
// Its events reach the caller's extra `bus`, and the non-transient ones are
// persisted to the run's AGENT_EVENTS_STREAM (so a viewer can be replayed
// them); the bus is dropped when the drive ends, whether the run completed
// or failed. Live relay through the control socket is covered by
// agent-stream.test.ts, a takeover by agent-task-takeover.test.ts.
//
// The worker is real; its client is a double over in-memory storage.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import {
  AGENT_EVENTS_STREAM,
  agentEventsOfBatch,
  SessionEventBus,
  tool,
  type AgentActionConfig,
  type LLMResponse,
  type SessionEvent,
} from "@promin/agent";
import { agentAction } from "@promin/agent";
import { FakeWallClock, InMemoryWorkflowStorage, type Workflow } from "@promin/workflow";
import { InMemoryWorkerRegistry } from "@promin/workflow/distributed";
import { runAgentTask, ZoryaWorker, type ZoryaClient } from "@promin/zorya-client";

function mockLLM(responses: LLMResponse[]) {
  let i = 0;
  return {
    chat: async () => {
      const resp = responses[i++];
      if (!resp) throw new Error("Mock LLM exhausted");
      return resp;
    },
  };
}

type StartWorkerRunParams = Parameters<ZoryaClient["startWorkerRun"]>[0];

/** A real worker hosting `agent`, over a client double backed by in-memory storage. */
function setup(agent: AgentActionConfig<never> & { outputSchema?: undefined }) {
  const clock = FakeWallClock.create(5_000);
  const storage = new InMemoryWorkflowStorage({ clock });
  const client = {
    startWorkerRun: async (p: StartWorkerRunParams) => {
      await storage.createWorkflow({
        workflowId: p.workflowId,
        workflowName: p.workflowName,
        input: p.input,
        runSource: p.runSource ?? "api",
        runSourceId: p.workerId,
      });
      return { workflowId: p.workflowId };
    },
    url: "http://zorya.test",
    storage,
    workerRegistry: new InMemoryWorkerRegistry({ clock }),
    advertise: async () => {},
    touchPresence: async () => ({ registered: true, advertised: true }),
    unadvertise: async () => {},
    claimWorkflowStarts: async () => [],
  } as unknown as ZoryaClient;
  const worker: ZoryaWorker = new ZoryaWorker({
    client,
    workflows: [
      agentAction({ ...agent, busFor: (id) => worker.agentBus(id) }) as unknown as Workflow<
        unknown,
        unknown
      >,
    ],
    workerId: "w-agent",
    clock,
    controlSocket: false,
    pollWorkflowStarts: false,
  });
  const persisted = async (workflowId: string) =>
    (await storage.readStreamChunks({ workflowId, streamId: AGENT_EVENTS_STREAM })).flatMap((c) =>
      agentEventsOfBatch(c.payload),
    );
  return { worker, storage, persisted };
}

const greetTool = tool({
  name: "greet",
  description: "Returns a greeting",
  parameters: z.object({ name: z.string() }),
  execute: async ({ name }) => `hello ${name}`,
});

describe("runAgentTask — the worker's bus for the run", () => {
  it("streams the run's events to the caller's bus and persists them; the bus lasts the drive", async () => {
    const agent = {
      name: "greet-agent",
      llm: mockLLM([
        {
          content: null,
          finishReason: "tool_calls",
          toolCalls: [{ id: "t1", name: "greet", input: { name: "world" } }],
        },
        { content: "All done.", finishReason: "stop" },
      ]),
      tools: { greet: greetTool },
    };
    const { worker, persisted } = setup(agent);
    expect(worker.agentBus("agent-run-1")).toBeUndefined(); // not driving it

    const extra = new SessionEventBus();
    const events: SessionEvent[] = [];
    extra.subscribe((e) => events.push(e));
    const result = await runAgentTask(worker, agent, {
      workflowId: "agent-run-1",
      input: { task: "say hi" },
      bus: extra,
    });

    expect(result.answer).toBe("All done.");
    const types: string[] = events.map((e) => e.type);
    for (const type of ["turn.start", "llm.call", "tool.start", "tool.end", "turn.end"]) {
      expect(types).toContain(type);
    }
    // Persisted once the drive ended, all from one drive.
    const stored = await persisted("agent-run-1");
    expect(stored.map((e) => e.event.type)).toEqual(
      events.filter((e) => !e.transient).map((e) => e.type),
    );
    expect(new Set(stored.map((e) => e.epoch)).size).toBe(1);
    // The drive is over: no bus for it any more.
    expect(worker.agentBus("agent-run-1")).toBeUndefined();
    await worker.stop({ timeoutMs: 0 });
  });

  it("drops the bus when the agent throws", async () => {
    // No LLM responses: the mock throws on the first call.
    const agent = { name: "fail-agent", llm: mockLLM([]) };
    const { worker, persisted } = setup(agent);
    await expect(
      runAgentTask(worker, agent, { workflowId: "agent-run-2", input: { task: "doomed" } }),
    ).rejects.toBeDefined();
    expect(worker.agentBus("agent-run-2")).toBeUndefined();
    expect((await persisted("agent-run-2")).map((e) => e.event.type)).toContain("turn.failed");
    await worker.stop({ timeoutMs: 0 });
  });
});
