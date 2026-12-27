import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
  createWorkflowRunner,
  FakeWallClock,
  InMemoryWorkflowStorage,
  WorkflowLockError,
  type WorkflowRunner,
} from "@promin/workflow";
import { z } from "zod";
import { agent } from "../../agent/agent-builder.ts";
import type { Agent, AgentRunOutput } from "../../agent/types.ts";
import { ApprovalNotReadyError } from "../../approvals/pending-approval-store.ts";
import { InMemoryPendingApprovalStore } from "../../approvals/in-memory-pending-approval-store.ts";
import { InMemoryAgentJobStore } from "../../jobs/in-memory-agent-job-store.ts";
import { AgentTurnGate } from "../../lease/agent-turn-gate.ts";
import { InMemoryLeaseStore } from "../../lease/in-memory-lease-store.ts";
import { InMemoryMemoryStore } from "../../memory/in-memory-memory-store.ts";
import type { LLMProvider } from "../../llm-provider.ts";
import { createAccessPolicy } from "../../policy/access-policy.ts";
import { scriptedLLM } from "../../testing/scripted-llm.ts";
import { tool } from "../../tool.ts";
import { AgentHost, reportJobsTo, type AgentHostConfig } from "../agent-host.ts";
import { agentInboxTestSuite } from "../agent-inbox-test-suite.ts";
import { InMemoryAgentInbox } from "../in-memory-agent-inbox.ts";
import type { AgentChannel, ChannelInput, ChannelOutcome } from "../types.ts";

agentInboxTestSuite(() => {
  const clock = FakeWallClock.create(0);
  return {
    inbox: new InMemoryAgentInbox({ clock }),
    advance: async (ms) => void clock.advance(ms),
  };
});

const call = (id: string, name: string) => ({
  content: null,
  finishReason: "tool_calls" as const,
  toolCalls: [{ id, name, input: {} }],
});
let inbox: InMemoryAgentInbox;
let ends: Array<{ id: string; outcome: ChannelOutcome }>;
let executed: string[];
let gate: AgentTurnGate;
let stores: { memory: InMemoryMemoryStore; approvals: InMemoryPendingApprovalStore };
let runner: WorkflowRunner;
let blocker: { started: () => void; wait: (signal: AbortSignal) => Promise<void> };
const hosts: AgentHost[] = [];

beforeEach(() => {
  inbox = new InMemoryAgentInbox();
  ends = [];
  executed = [];
  gate = new AgentTurnGate({ leaseStore: new InMemoryLeaseStore() });
  stores = { memory: new InMemoryMemoryStore(), approvals: new InMemoryPendingApprovalStore() };
  runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
  blocker = { started: () => {}, wait: async () => {} };
});
afterEach(async () => {
  await Promise.all(hosts.splice(0).map((host) => host.drain()));
});

/** Items hold the `ChannelInput` itself. */
const channel: AgentChannel = {
  open: async ({ item }) => ({
    input: item.kind === "event" ? (item.payload as ChannelInput) : null,
    end: async (outcome) => void ends.push({ id: item.id, outcome }),
  }),
};

/** A run that ends with this error before it does anything. */
function failed(error: Error): AgentRunOutput {
  const text = Promise.reject(error);
  text.catch(() => {});
  return {
    text,
    fullStream: (async function* () {})(),
  } as Partial<AgentRunOutput> as AgentRunOutput;
}

function host(
  llm: LLMProvider,
  config: Partial<AgentHostConfig> = {},
  wrap: (agent: Agent) => Pick<Agent, "thread"> = (agent) => agent,
): AgentHost {
  const make = (name: string, requireApproval = false) =>
    tool({
      name,
      description: name,
      requireApproval,
      parameters: z.object({}),
      execute: async (_, ctx) => {
        blocker.started();
        await blocker.wait(ctx!.signal!);
        executed.push(`${name}:${ctx!.scope!.securityContext?.actor.id}`);
        return "ok";
      },
    });
  const made = new AgentHost({
    agent: wrap(
      agent("a")
        .model(llm)
        .tools(make("look"), make("change", true), make("secret"))
        .configure({
          llmRetry: false,
          toolPolicy: createAccessPolicy({
            rules: [
              { tools: ["secret"], people: ["boss"], action: "run" },
              { tools: ["secret"], action: { deny: "Only for the boss." } },
            ],
          }),
        })
        .build({ namespaceId: "n", runner, ...stores }),
    ),
    namespaceId: "n",
    channel,
    inbox,
    gate,
    ownerId: `host-${hosts.length}`,
    pollMs: 5,
    retryMs: 5,
    ...config,
  });
  hosts.push(made);
  made.start();
  return made;
}

const say = (id: string, params: { threadId?: string; from?: string } = {}) => {
  const { threadId = "t", from = "ann" } = params;
  const payload: ChannelInput = { type: "message", task: id, from };
  return inbox.add({ id, threadId, payload });
};
const decide = (id: string, toolCallId: string, by = "ann") => {
  const payload: ChannelInput = { type: "decision", toolCallId, approved: true, by };
  return inbox.add({ id, threadId: "t", payload });
};
async function ended(count: number) {
  for (let i = 0; i < 2_000 && ends.length < count; i++) await Bun.sleep(2);
  expect(ends.map(({ id, outcome }) => `${id} ${outcome.type}`)).toHaveLength(count);
  return ends.map(({ outcome }) => outcome);
}

describe("AgentHost", () => {
  it("answers the messages of a thread one after the other", async () => {
    const llm = scriptedLLM(["one", "two"]);
    await say("m1");
    await say("m2");
    host(llm);
    const outcomes = await ended(2);
    expect(outcomes).toEqual([
      { type: "answered", text: "one", finishReason: "stop" },
      { type: "answered", text: "two", finishReason: "stop" },
    ]);
    expect(JSON.stringify(llm.calls[1]!.messages)).toContain("m1");
  });

  it("runs each message once, however many hosts there are", async () => {
    const texts = Array.from({ length: 12 }, () => "hi");
    const llm = scriptedLLM(texts);
    for (let i = 0; i < 12; i++) await say(`m${i}`, { threadId: `t${i % 5}` });
    for (let i = 0; i < 3; i++) host(llm);
    await ended(12);
    await Bun.sleep(30);
    expect(ends).toHaveLength(12);
    expect(llm.calls).toHaveLength(12);
  });

  it("asks, refuses a decision by the wrong person, and goes on after the right one", async () => {
    await say("m1");
    host(scriptedLLM([call("c1", "change"), "changed"]), { mayDecide: ({ by }) => by === "lead" });
    const [first] = await ended(1);
    expect(first).toMatchObject({ type: "waiting", approvals: [{ toolName: "change" }] });
    const { toolCallId } = (first as Extract<ChannelOutcome, { type: "waiting" }>).approvals[0]!;
    await decide("d1", toolCallId, "ann");
    expect((await ended(2))[1]).toEqual({ type: "refused", by: "ann" });
    expect(executed).toEqual([]);
    await decide("d2", toolCallId, "lead");
    expect((await ended(3))[2]).toMatchObject({ type: "answered", text: "changed" });
    // It still runs for the person who asked.
    expect(executed).toEqual(["change:ann"]);
    await decide("d3", toolCallId, "lead");
    expect((await ended(4))[3]).toEqual({ type: "ignored" });
  });

  it("keeps a notice until the open question is answered", async () => {
    await say("m1");
    const llm = scriptedLLM([call("c1", "change"), "changed", "the job is done"]);
    host(llm);
    const [first] = await ended(1);
    const store = new InMemoryAgentJobStore();
    const thread = { namespaceId: "n", threadId: "t" };
    const job = { id: "job-1", thread, kind: "k", title: "Render", input: null, startedBy: "ann" };
    await store.create({ job });
    await store.claim({ namespaceId: "n", kinds: ["k"], leaseMs: 1_000 });
    await store.finish({ id: "job-1", epoch: 1, status: "done", result: "Saved x.", costUsd: 0 });
    const [finished] = await store.unreported({ namespaceId: "n", limit: 1 });
    await reportJobsTo(inbox)(finished!);
    await reportJobsTo(inbox)(finished!);
    await ended(2);
    expect(llm.calls).toHaveLength(1);
    const { toolCallId } = (first as Extract<ChannelOutcome, { type: "waiting" }>).approvals[0]!;
    await decide("d1", toolCallId);
    const outcomes = await ended(4);
    expect(outcomes[3]).toMatchObject({ type: "answered", text: "the job is done" });
    expect(JSON.stringify(llm.calls.at(-1)!.messages)).toContain("Saved x.");
  });

  it("tells a person who writes while a question is open", async () => {
    await say("m1");
    await say("m2");
    host(scriptedLLM([call("c1", "change"), "changed"]));
    expect((await ended(2)).map(({ type }) => type)).toEqual(["waiting", "blocked"]);
  });

  it("gives each person their own access", async () => {
    await say("m1", { from: "ann", threadId: "t1" });
    const llm = scriptedLLM([call("c1", "secret"), "no", call("c2", "secret"), "yes"]);
    host(llm);
    await ended(1);
    expect(JSON.stringify(llm.calls[1]!.messages)).toContain("Only for the boss.");
    await say("m2", { from: "boss", threadId: "t2" });
    await ended(2);
    expect(executed).toEqual(["secret:boss"]);
  });

  it("stops a running turn, and not the message after it", async () => {
    const running = new Promise<void>((resolve) => (blocker.started = resolve));
    blocker.wait = (signal) =>
      new Promise((_, reject) => signal.addEventListener("abort", () => reject(signal.reason)));
    await say("m1");
    host(scriptedLLM([call("c1", "look"), "after"]));
    await running;
    await inbox.requestStop({ id: "s1", threadId: "t" });
    await say("m2");
    const outcomes = await ended(2);
    expect(outcomes.map(({ type }) => type)).toEqual(["stopped", "answered"]);
  });

  it("reports a failure and goes on with the next message", async () => {
    await say("m1");
    const llm = scriptedLLM(["fine"]);
    let failed = false;
    const flaky: LLMProvider = {
      ...llm,
      chat: (...args: Parameters<LLMProvider["chat"]>) => {
        if (failed) return llm.chat(...args);
        failed = true;
        return Promise.reject(new Error("no model"));
      },
    };
    host(flaky);
    expect(await ended(1)).toMatchObject([{ type: "failed" }]);
    await say("m2");
    expect((await ended(2))[1]).toMatchObject({ type: "answered", text: "fine" });
  });

  it("does not run a turn again when only telling people failed", async () => {
    await say("m1");
    const llm = scriptedLLM(["answer"]);
    let broken = 2;
    const flaky: AgentChannel = {
      open: async (params) => {
        const turn = await channel.open(params);
        return {
          ...turn,
          end: async (outcome) => {
            if (broken-- > 0) throw new Error("the channel is down");
            await turn.end(outcome);
          },
        };
      },
    };
    host(llm, { channel: flaky });
    expect(await ended(1)).toMatchObject([{ type: "answered", text: "answer" }]);
    expect(llm.calls).toHaveLength(1);
  });

  /** Fails `times` times, then does what it should. */
  const flakyEnd = (times: number): AgentChannel => {
    let left = times;
    return {
      open: async (params) => {
        const turn = await channel.open(params);
        return {
          ...turn,
          end: async (outcome) => {
            if (left-- > 0) throw new Error("the channel is down");
            await turn.end(outcome);
          },
        };
      },
    };
  };
  const question = (outcome: ChannelOutcome | undefined) =>
    (outcome as Extract<ChannelOutcome, { type: "waiting" }>).approvals[0]!.toolCallId;

  it("waits longer before each new attempt", async () => {
    const clock = FakeWallClock.create(0);
    inbox = new InMemoryAgentInbox({ clock });
    const attempts: number[] = [];
    const down: AgentChannel = {
      open: () => {
        attempts.push(clock.currentTimeMs());
        return Promise.reject(new Error("the channel is down"));
      },
    };
    await say("m1");
    const made = host(scriptedLLM([]), { channel: down, clock, pollMs: 100, retryMs: 1_000 });
    for (let i = 0; i < 3_000 && attempts.length < 4; i++) {
      await new Promise((resolve) => setTimeout(resolve, 0));
      clock.advance(100);
    }
    const waits = attempts.slice(1).map((at, i) => at - attempts[i]!);
    expect(waits).toHaveLength(3);
    expect(waits[0]).toBeGreaterThanOrEqual(1_000);
    expect(waits[1]).toBeGreaterThanOrEqual(2_000);
    expect(waits[2]).toBeGreaterThanOrEqual(4_000);
    await made.handOver();
  });

  it("does not count the time in which a dead host's run lock is left", async () => {
    await say("m1");
    let locked = 6;
    const error = new WorkflowLockError({ workflowId: "w", message: "locked" });
    host(scriptedLLM(["fine"]), { maxAttempts: 3 }, (agent) => ({
      ...agent,
      thread: (...args) => (locked-- > 0 ? Promise.reject(error) : agent.thread(...args)),
    }));
    expect(await ended(1)).toMatchObject([{ type: "answered", text: "fine" }]);
  });

  it("tells the answer to a decision again when telling it failed", async () => {
    await say("m1");
    const first = host(scriptedLLM([call("c1", "change"), "changed"]));
    const [asked] = await ended(1);
    await first.drain();
    await decide("d1", question(asked));
    host(scriptedLLM(["changed"]), { channel: flakyEnd(2) });
    expect((await ended(2))[1]).toMatchObject({ type: "answered", text: "changed" });
    expect(executed).toEqual(["change:ann"]);
  });

  it("carries out a decision that the channel cannot show", async () => {
    await say("m1");
    const errors: unknown[] = [];
    const mute: AgentChannel = {
      open: async (params) => ({
        ...(await channel.open(params)),
        decided: () => Promise.reject(new Error("no update")),
      }),
    };
    host(scriptedLLM([call("c1", "change"), "changed"]), {
      channel: mute,
      onEvent: (event) => event.type === "error" && errors.push(event.error),
    });
    const [asked] = await ended(1);
    await decide("d1", question(asked));
    expect((await ended(2))[1]).toMatchObject({ type: "answered", text: "changed" });
    expect(String(errors[0])).toContain("no update");
  });

  it("tries a decision again while another process still has the turn", async () => {
    await say("m1");
    let busy = 2;
    const key = {
      namespaceId: "n",
      threadId: "t",
      toolCallId: "c1",
      agentId: null,
      resourceId: null,
    };
    host(scriptedLLM([call("c1", "change"), "changed"]), { maxAttempts: 2 }, (agent) => ({
      ...agent,
      thread: async (...args) => {
        const thread = await agent.thread(...args);
        const resumeStream = thread.resumeStream!.bind(thread);
        thread.resumeStream = (...input) =>
          busy-- > 0 ? failed(new ApprovalNotReadyError(key)) : resumeStream(...input);
        return thread;
      },
    }));
    const [asked] = await ended(1);
    await decide("d1", question(asked));
    expect((await ended(2))[1]).toMatchObject({ type: "answered", text: "changed" });
    expect(executed).toEqual(["change:ann"]);
  });

  it("keeps a notice through a click that does nothing", async () => {
    await say("m1");
    host(scriptedLLM([call("c1", "change"), "changed", "noted"]));
    const [asked] = await ended(1);
    const notice = { text: "The job ended.", startedBy: "ann" };
    await inbox.add({ id: "n1", threadId: "t", kind: "notice", payload: notice });
    await ended(2);
    await decide("old", "another-call");
    for (let i = 0; i < 500 && ends.filter(({ id }) => id === "n1").length < 2; i++) {
      await Bun.sleep(2);
    }
    expect(ends.filter(({ id }) => id === "n1").map(({ outcome }) => outcome.type)).toEqual([
      "held",
      "held",
    ]);
    await decide("d1", question(asked));
    const last = (await ended(6)).at(-1);
    expect(last).toMatchObject({ type: "answered", text: "noted" });
  });

  it("asks again when its host died before people saw the question", async () => {
    await say("m1");
    const llm = scriptedLLM([call("c1", "change"), "changed"]);
    const save = inbox.saveOutcome.bind(inbox);
    let crash = true;
    inbox.saveOutcome = async (params) => {
      if (crash) {
        crash = false;
        throw new Error("the database went away");
      }
      await save(params);
    };
    host(llm);
    const [asked] = await ended(1);
    expect(asked).toMatchObject({ type: "waiting", approvals: [{ toolName: "change" }] });
  });

  it("finds a free thread behind many that other hosts have", async () => {
    for (let i = 0; i < 25; i++) {
      await say(`busy${i}`, { threadId: `busy${i}` });
      const key = { namespaceId: "n", threadId: `busy${i}` };
      await gate.hold({ key, ownerId: "other", policy: "strict" });
    }
    await say("free", { threadId: "free" });
    host(scriptedLLM(["hello"]), { concurrency: 1 });
    await ended(1);
    expect(ends[0]!.id).toBe("free");
  });

  it("stops its turns when it hands them over, and tells nobody", async () => {
    const running = new Promise<void>((resolve) => (blocker.started = resolve));
    let reason: unknown;
    blocker.wait = (signal) =>
      new Promise((_, reject) =>
        signal.addEventListener("abort", () => {
          reason = signal.reason;
          reject(signal.reason);
        }),
      );
    await say("m1");
    const events: string[] = [];
    const first = host(scriptedLLM([call("c1", "look")]), {
      onEvent: ({ type }) => events.push(type),
    });
    await running;
    await first.handOver();
    for (let i = 0; i < 500 && !events.includes("turn-lost"); i++) await Bun.sleep(2);
    expect(events).toContain("turn-lost");
    expect(String(reason)).toContain("handed over");
    expect(ends).toEqual([]);
    expect(await inbox.waitingThreads({ limit: 1 })).toEqual(["t"]);
  });
});
