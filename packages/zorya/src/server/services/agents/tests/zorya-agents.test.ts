// ---------------------------------------------------------------------------
// ZoryaAgents tests — schedule dispatch wiring + lifecycle.
// ---------------------------------------------------------------------------

import { describe, it, expect } from "bun:test";
import {
  InMemoryAgentRegistry,
  InMemoryMemoryStore,
  TurnInProgressError,
  type Agent,
} from "@promin/agent";
import type { DurableScheduleConfig, ScheduleTick } from "@promin/workflow/scheduler";
import { ZoryaAgents } from "../index.ts";

function makeAgent(): Agent & { calls: string[] } {
  const calls: string[] = [];
  const agent: Agent & { calls: string[] } = {
    calls,
    withScope: () => agent,
    invoke: async (input: { task: string }) => {
      calls.push(input.task);
      return { text: Promise.resolve("ok") };
    },
  } as unknown as Agent & { calls: string[] };
  return agent;
}

describe("ZoryaAgents.dispatchSchedule", () => {
  it("delegates to dispatchAgentSchedule with registry + resolve", async () => {
    const registry = new InMemoryAgentRegistry();
    await registry.register({
      id: "echo-bot",
      backend: { type: "local", llm: { provider: "echo" } },
    } as unknown as Parameters<typeof registry.register>[0]);

    const agent = makeAgent();
    let resolvedScope: unknown;
    const agents = new ZoryaAgents({
      registry,
      resolve: (_recipe, scope) => {
        resolvedScope = scope;
        return agent;
      },
      memory: new InMemoryMemoryStore(),
    });

    const schedule: DurableScheduleConfig = {
      id: "agent-sched",
      name: "agent-sched",
      intervalMs: 60_000,
      enabled: true,
      metadata: {
        agentTrigger: true,
        agentId: "echo-bot",
        task: "say hi",
        namespaceId: "tenant-a",
        createdByAgent: "echo-bot",
      },
    };

    const tick: ScheduleTick = {
      scheduleId: "agent-sched",
      scheduleName: "agent-sched",
      scheduledAt: new Date(),
      firedAt: new Date(),
      incarnation: "inc1",
      tickNumber: 0,
      metadata: schedule.metadata,
    };

    const scheduledPrincipal = {
      kind: "service-account" as const,
      id: "digest-scheduler",
      accessRoles: { "tenant-a": ["member"] },
      canActFor: false,
    };
    await agents.dispatchSchedule(tick, schedule, {
      context: { actor: scheduledPrincipal, effective: scheduledPrincipal },
      principal: scheduledPrincipal,
      runContext: { actor: { kind: "service-account", id: "digest-scheduler" } },
    });

    expect(agent.calls).toEqual(["say hi"]);
    expect(resolvedScope).toEqual({
      namespaceId: "tenant-a",
      principal: scheduledPrincipal,
      securityContext: { actor: { kind: "service-account", id: "digest-scheduler" } },
    });
  });
});

describe("ZoryaAgents.dispatchSchedule — starts the turn, doesn't await it", () => {
  const schedule: DurableScheduleConfig = {
    id: "digest",
    name: "digest",
    intervalMs: 60_000,
    enabled: true,
    metadata: {
      agentTrigger: true,
      agentId: "slow-bot",
      task: "summarise",
      namespaceId: "tenant-a",
      createdByAgent: "slow-bot",
    },
  };
  const tick: ScheduleTick = {
    scheduleId: "digest",
    scheduleName: "digest",
    scheduledAt: new Date(0),
    firedAt: new Date(0),
    incarnation: "inc1",
    tickNumber: 3,
    metadata: schedule.metadata,
  };

  it("resolves while the model is still answering, under the tick's run id", async () => {
    const registry = new InMemoryAgentRegistry();
    await registry.register({
      id: "slow-bot",
      backend: { type: "local", llm: { provider: "echo" } },
    } as unknown as Parameters<typeof registry.register>[0]);
    const runIds: Array<string | undefined> = [];
    let answer!: (text: string) => void;
    const agent = {
      withScope: () => agent,
      invoke: (_input: unknown, opts?: { runId?: string }) => {
        runIds.push(opts?.runId);
        return new Promise(
          (r) =>
            (answer = (text) =>
              r({ text: Promise.resolve(text), finishReason: Promise.resolve("stop") })),
        );
      },
    } as unknown as Agent;
    const agents = new ZoryaAgents({ registry, resolve: () => agent });

    const started = await agents.dispatchSchedule(tick, schedule);
    expect(runIds).toEqual(["digest.inc1.3"]);

    answer("done");
    expect(await started.done).toEqual({ ok: true, text: "done" });
  });

  it("marks a resolved incomplete turn as failed and keeps its finish reason", async () => {
    const registry = new InMemoryAgentRegistry();
    await registry.register({
      id: "slow-bot",
      backend: { type: "local", llm: { provider: "echo" } },
    } as unknown as Parameters<typeof registry.register>[0]);
    const agent = {
      withScope: () => agent,
      invoke: async () => ({
        text: Promise.resolve("partial answer"),
        finishReason: Promise.resolve("length"),
      }),
    } as unknown as Agent;
    const agents = new ZoryaAgents({ registry, resolve: () => agent });

    const started = await agents.dispatchSchedule(tick, schedule);
    expect(await started.done).toEqual({
      ok: false,
      text: "partial answer",
      finishReason: "length",
      error: "agent run finished with reason: length",
    });
  });

  it("rejects when the recipe is gone, so the tick is delivered again", async () => {
    const agents = new ZoryaAgents({
      registry: new InMemoryAgentRegistry(),
      resolve: () => makeAgent(),
    });
    await expect(agents.dispatchSchedule(tick, schedule)).rejects.toThrow("slow-bot");
  });
});

describe("ZoryaAgents lifecycle", () => {
  it("start/stop with no scan config is a no-op", async () => {
    const registry = new InMemoryAgentRegistry();
    const agents = new ZoryaAgents({
      registry,
      resolve: () => makeAgent(),
    });
    await agents.start();
    await agents.stop();
  });

  it("start is idempotent with scan disabled", async () => {
    const registry = new InMemoryAgentRegistry();
    const agents = new ZoryaAgents({
      registry,
      resolve: () => makeAgent(),
    });
    await agents.start();
    await agents.start(); // no-op (no scan config)
    await agents.stop();
    await agents.stop();
  });
});

describe("ZoryaAgents.turnGate", () => {
  const key = { namespaceId: "acme", threadId: "t-1" };

  it("is on by default: a second turn on a busy thread is refused", async () => {
    const agents = new ZoryaAgents({
      registry: new InMemoryAgentRegistry(),
      resolve: () => makeAgent(),
      memory: new InMemoryMemoryStore(),
    });
    const gate = agents.turnGate!;
    await gate.acquire({ key, ownerId: "w-1", policy: "strict" });
    await expect(gate.acquire({ key, ownerId: "w-2", policy: "strict" })).rejects.toBeInstanceOf(
      TurnInProgressError,
    );
  });

  it("`turnGate: false` turns it off", () => {
    const agents = new ZoryaAgents({
      registry: new InMemoryAgentRegistry(),
      resolve: () => makeAgent(),
      turnGate: false,
    });
    expect(agents.turnGate).toBeUndefined();
  });
});

describe("ZoryaAgents.dispatchSchedule — thread turns take the turn gate", () => {
  const schedule: DurableScheduleConfig = {
    id: "nudge",
    name: "nudge",
    intervalMs: 60_000,
    enabled: true,
    metadata: {
      agentTrigger: true,
      agentId: "thread-bot",
      task: "follow up",
      namespaceId: "acme",
      threadId: "t-1",
      createdByAgent: "thread-bot",
    },
  };
  const tick: ScheduleTick = {
    scheduleId: "nudge",
    scheduleName: "nudge",
    scheduledAt: new Date(0),
    firedAt: new Date(0),
    incarnation: "inc1",
    tickNumber: 1,
    metadata: schedule.metadata,
  };

  it("is refused while a turn holds the thread, and holds the lease while it runs", async () => {
    const registry = new InMemoryAgentRegistry();
    await registry.register({
      id: "thread-bot",
      backend: { type: "local", llm: { provider: "echo" } },
    } as unknown as Parameters<typeof registry.register>[0]);
    let answer!: () => void;
    const thread = {
      send: () => new Promise((r) => (answer = () => r({ text: Promise.resolve("done") }))),
    };
    const agent = { withScope: () => agent, thread: async () => thread };
    const agents = new ZoryaAgents({ registry, resolve: () => agent as unknown as Agent });
    const gate = agents.turnGate!;
    const key = { namespaceId: "acme", threadId: "t-1" };

    const live = await gate.acquire({ key, ownerId: "gateway", policy: "strict" });
    await expect(agents.dispatchSchedule(tick, schedule)).rejects.toBeInstanceOf(
      TurnInProgressError,
    );
    await gate.release(live.leaseId);

    const started = await agents.dispatchSchedule(tick, schedule);
    await expect(
      gate.acquire({ key, ownerId: "gateway", policy: "strict" }),
    ).rejects.toBeInstanceOf(TurnInProgressError);
    answer();
    await started.done;
    const after = await gate.acquire({ key, ownerId: "gateway", policy: "strict" });
    await gate.release(after.leaseId);
  });
});
