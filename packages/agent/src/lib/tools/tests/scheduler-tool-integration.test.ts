// ---------------------------------------------------------------------------
// Scheduler tool integration — proves the full loop:
//   1. An agent calls `scheduler.create(...)` via the scope flowing through
//      `ctx.scope` (no LocalAgent special-casing for the scheduler tool).
//   2. A schedule row lands in storage with the right metadata.
//   3. `dispatchAgentSchedule` re-invokes the registered agent with
//      `source: { kind: "scheduled", ... }` and the original task.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { InMemoryWorkflowStorage, createWorkflowRunner } from "@promin/workflow";
import { InMemorySchedulerStorage } from "@promin/workflow/scheduler";
import {
  AGENT_RUN_METADATA,
  LocalAgent,
  THREAD_TURN_RUN_METADATA,
} from "../../agent/local-agent.ts";
import { InMemoryAgentRegistry } from "../../versioned-registry/in-memory-registries.ts";
import { createDurableSchedulerTools } from "../durable-scheduler-tool.ts";
import { inProcessSchedulerClient } from "../scheduler-client.ts";
import { dispatchAgentSchedule, isAgentSchedule } from "../dispatch-agent-schedule.ts";
import type { AgentInput } from "../../agent/types.ts";
import type { LLMResponse } from "../../llm-provider.ts";
import { contentText } from "../../content-text.ts";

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

describe("scheduler tool — end-to-end via LocalAgent + dispatchAgentSchedule", () => {
  it("agent creates a schedule via ctx.scope, dispatch re-invokes the agent with source=scheduled", async () => {
    const securityContext = {
      actor: { kind: "service-account" as const, id: "writer-scheduler" },
      effective: { kind: "user" as const, id: "alice" },
    };
    const schedulerStorage = new InMemorySchedulerStorage();
    const workflowStorage = new InMemoryWorkflowStorage();
    const runner = createWorkflowRunner({ storage: workflowStorage });

    const schedulerTools = createDurableSchedulerTools({
      getClient: (scope) => inProcessSchedulerClient({ storage: schedulerStorage, scope }),
      // The scripted LLM stands in for a user who already agreed.
      requireApproval: false,
    });

    // First run: assistant calls schedulerCreate + we don't expect a
    // follow-up since the tool result is enough to wrap the turn.
    const llmResponses: LLMResponse[] = [
      {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [
          {
            id: "tc-1",
            name: "schedulerCreate",
            input: {
              task: "Check Twitter for AI posts",
              intervalMs: 3_600_000,
            },
          },
        ],
      },
      { content: "Scheduled.", finishReason: "stop" },
    ];

    const agent = new LocalAgent({
      namespaceId: "acme",
      resourceId: "alice",
      agentId: "writer",
      runner,
      agent: {
        name: "writer",
        llm: mockLLM(llmResponses),
        tools: { ...schedulerTools },
      },
    });

    const thread = await agent.thread("t1", { securityContext });
    const out = await thread.send({ task: "Set up a Twitter check every hour" });
    expect(await out.text).toBe("Scheduled.");

    // The tool wrote a row — verify scope routing landed correctly.
    const stored = await schedulerStorage.listSchedules({ namespace: "acme", limit: 10 });
    expect(stored).toHaveLength(1);
    const sched = stored[0]!;
    expect(sched.metadata).toMatchObject({
      agentTrigger: true,
      agentId: "writer",
      task: "Check Twitter for AI posts",
      namespaceId: "acme",
      resourceId: "alice",
      threadId: "t1",
      createdByAgent: "writer",
    });
    expect(sched.securityContext).toEqual(securityContext);

    // Now fire the schedule: dispatchAgentSchedule should re-invoke
    // the agent with source.kind === "scheduled" and the task wired
    // through. We use a fresh registry + a capturing fake agent so
    // the assertions don't drag the real LLM machinery in.
    const registry = new InMemoryAgentRegistry();
    await registry.register({
      id: "writer",
      backend: {
        type: "local",
        model: { provider: "x", id: "y" },
        role: { inline: { systemPrompt: null, tools: [] } },
      },
    });
    const captures: Array<{
      task: string;
      thread?: string;
      source: AgentInput["source"];
      runId?: string;
    }> = [];
    const fakeAgent = makeCapturingAgent(captures);

    const result = await dispatchAgentSchedule(
      {
        scheduleId: sched.id,
        scheduledAt: new Date("2026-04-28T15:00:00Z"),
        firedAt: new Date("2026-04-28T15:00:01Z"),
        incarnation: "inc1",
        tickNumber: 0,
      },
      sched,
      { registry, resolve: () => fakeAgent },
    );
    expect(result.ok).toBe(true);
    expect(captures).toHaveLength(1);
    expect(captures[0]).toMatchObject({
      task: "Check Twitter for AI posts",
      thread: "t1",
      source: {
        kind: "scheduled",
        firedAt: new Date("2026-04-28T15:00:00Z"),
        scheduleId: sched.id,
      },
    });
  });

  it("one-shot invoke forwards its durable identity through ToolScope into the schedule", async () => {
    const schedulerStorage = new InMemorySchedulerStorage();
    const workflowStorage = new InMemoryWorkflowStorage();
    const runner = createWorkflowRunner({ storage: workflowStorage });
    const securityContext = {
      actor: { kind: "service-account" as const, id: "writer-scheduler" },
      effective: { kind: "user" as const, id: "alice" },
    };
    const schedulerTools = createDurableSchedulerTools({
      getClient: (scope) => inProcessSchedulerClient({ storage: schedulerStorage, scope }),
      requireApproval: false,
    });
    const agent = new LocalAgent({
      namespaceId: "acme",
      resourceId: "alice",
      agentId: "writer",
      runner,
      agent: {
        name: "writer",
        llm: mockLLM([
          {
            content: null,
            finishReason: "tool_calls",
            toolCalls: [
              {
                id: "tc-security",
                name: "schedulerCreate",
                input: { task: "secure task", intervalMs: 3_600_000 },
              },
            ],
          },
          { content: "Scheduled.", finishReason: "stop" },
        ]),
        tools: { ...schedulerTools },
      },
    });

    const out = await agent.invoke({ task: "schedule it" }, { securityContext });
    expect(await out.text).toBe("Scheduled.");
    const [stored] = await schedulerStorage.listSchedules({ namespace: "acme", limit: 5 });
    expect(stored?.securityContext).toEqual(securityContext);
  });

  it("dispatch passes a deterministic runId so a duplicate tick lands on the same run row", async () => {
    // Two firings of the same tick (e.g. brief leader race) must produce
    // the SAME runId. Schedule history's join is keyed on this id; if the
    // dispatcher rolled fresh ids the join would miss and the UI would
    // show "pending" forever.
    const storage = new InMemorySchedulerStorage();
    const { schedulerCreate } = createDurableSchedulerTools({
      getClient: (scope) => inProcessSchedulerClient({ storage, scope }),
    });
    await schedulerCreate.execute(
      { task: "ping", intervalMs: 60_000 },
      {
        scope: {
          namespaceId: "acme",
          agentId: "writer",
          threadId: "t1",
          securityContext: { actor: { kind: "service-account", id: "writer-scheduler" } },
        },
      },
    );
    const [sched] = await storage.listSchedules({ namespace: "acme", limit: 5 });

    const registry = new InMemoryAgentRegistry();
    await registry.register({
      id: "writer",
      backend: {
        type: "local",
        model: { provider: "x", id: "y" },
        role: { inline: { systemPrompt: null, tools: [] } },
      },
    });
    const captures: Array<{
      task: string;
      thread?: string;
      source: AgentInput["source"];
      runId?: string;
    }> = [];
    const fakeAgent = makeCapturingAgent(captures);

    const tick = {
      scheduleId: sched!.id,
      scheduledAt: new Date("2026-04-28T15:00:00Z"),
      firedAt: new Date("2026-04-28T15:00:01Z"),
      incarnation: "inc1",
      tickNumber: 7,
    };
    await dispatchAgentSchedule(tick, sched!, { registry, resolve: () => fakeAgent });
    await dispatchAgentSchedule(tick, sched!, { registry, resolve: () => fakeAgent });

    expect(captures).toHaveLength(2);
    expect(captures[0]!.runId).toBe(`${sched!.id}.inc1.7`);
    expect(captures[1]!.runId).toBe(`${sched!.id}.inc1.7`);
  });

  it("LocalAgent.invoke honors caller-provided runId — the workflow row carries that exact id", async () => {
    // The dispatch path relies on this contract. If a caller passes
    // `runId: "X"`, `runner.run` must persist a row at `workflowId = "X"`
    // — that's the join key the schedule history endpoint uses.
    const workflowStorage = new InMemoryWorkflowStorage();
    const runner = createWorkflowRunner({ storage: workflowStorage });

    const llmResponses: LLMResponse[] = [{ content: "done.", finishReason: "stop" }];
    const agent = new LocalAgent({
      namespaceId: "acme",
      agentId: "writer",
      runner,
      agent: { name: "writer", llm: mockLLM(llmResponses), tools: {} },
    });

    const fixedId = "schedule-abc.42";
    const out = await agent.invoke({ task: "hi" }, { runId: fixedId });
    await out.text;

    const wf = await workflowStorage.loadWorkflow(fixedId);
    expect(wf).not.toBeNull();
    expect(wf!.workflowId).toBe(fixedId);
  });

  it("LocalAgent thread.send honors runId so a scheduled tick lands on the deterministic id", async () => {
    const workflowStorage = new InMemoryWorkflowStorage();
    const runner = createWorkflowRunner({ storage: workflowStorage });
    const llmResponses: LLMResponse[] = [{ content: "ok.", finishReason: "stop" }];
    const agent = new LocalAgent({
      namespaceId: "acme",
      agentId: "writer",
      runner,
      agent: { name: "writer", llm: mockLLM(llmResponses), tools: {} },
    });

    const fixedId = "sched-xyz.0";
    const thread = await agent.thread("t1");
    const out = await thread.send(
      { task: "hello" },
      {
        runId: fixedId,
        runMetadata: {
          [AGENT_RUN_METADATA.origin]: "schedule",
          [AGENT_RUN_METADATA.scheduleId]: "sched-xyz",
        },
      },
    );
    await out.text;

    const wf = await workflowStorage.loadWorkflow(fixedId);
    expect(wf).not.toBeNull();
    expect(wf!.workflowId).toBe(fixedId);
    expect(wf!.metadata).toMatchObject({
      [AGENT_RUN_METADATA.origin]: "schedule",
      [AGENT_RUN_METADATA.scheduleId]: "sched-xyz",
      [THREAD_TURN_RUN_METADATA.agentId]: "writer",
      [THREAD_TURN_RUN_METADATA.threadId]: "t1",
    });
  });

  it("isAgentSchedule + the fire-callback shape match the schedule the tool writes", async () => {
    // Sanity check on the contract — what the tool writes is what
    // isAgentSchedule recognises (so the loop's fire override picks
    // up the row without re-running the agent).
    const storage = new InMemorySchedulerStorage();
    const { schedulerCreate } = createDurableSchedulerTools({
      getClient: (scope) => inProcessSchedulerClient({ storage, scope }),
    });
    await schedulerCreate.execute(
      { task: "ping", cron: "0 * * * *" },
      {
        scope: {
          namespaceId: "acme",
          resourceId: "alice",
          threadId: "t-x",
          agentId: "writer",
          securityContext: {
            actor: { kind: "service-account", id: "writer-scheduler" },
            effective: { kind: "user", id: "alice" },
          },
        },
      },
    );
    const [sched] = await storage.listSchedules({ namespace: "acme", limit: 5 });
    expect(sched).toBeDefined();
    expect(isAgentSchedule(sched!)).toBe(true);
  });
});

function makeCapturingAgent(
  captures: Array<{
    task: string;
    thread?: string;
    source: AgentInput["source"];
    runId?: string;
  }>,
) {
  const noopOutput = {
    text: Promise.resolve("ok"),
    finishReason: Promise.resolve("stop"),
    usage: Promise.resolve({ inputTokens: 0, outputTokens: 0 }),
    messages: Promise.resolve([]),
    events: { async *[Symbol.asyncIterator]() {} },
    fullStream: { async *[Symbol.asyncIterator]() {} },
    textStream: { async *[Symbol.asyncIterator]() {} },
    cancel: async () => {},
  } as unknown as Awaited<ReturnType<LocalAgent["invoke"]>>;
  const agent: any = {
    withScope: () => agent,
    invoke: async (input: AgentInput, opts?: { runId?: string }) => {
      captures.push({ task: contentText(input.task), source: input.source, runId: opts?.runId });
      return noopOutput;
    },
    thread: async (id: string) => ({
      id,
      isNew: false,
      send: async (input: AgentInput, opts?: { runId?: string }) => {
        captures.push({
          task: contentText(input.task),
          thread: id,
          source: input.source,
          runId: opts?.runId,
        });
        return noopOutput;
      },
      stream: () => noopOutput,
    }),
  };
  return agent;
}
