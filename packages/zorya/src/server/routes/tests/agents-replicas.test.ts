// ---------------------------------------------------------------------------
// Two Zorya instances over the same stores (as two processes on one
// database): what one instance starts, the other can cancel and recover,
// and a turn that loses its thread's lease stops without writing.
//
// Each "replica" is a real ZoryaServer with its own runner, turn-stream hub
// and gate; the storage, memory, approvals, registry and lease store are
// shared objects standing in for the shared database.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import {
  AGENT_RUN_METADATA,
  AGENT_TURN_WORKFLOW_TYPE,
  AgentTurnGate,
  agentScheduleRecoveryTarget,
  frameTask,
  InMemoryAgentRegistry,
  InMemoryLeaseStore,
  InMemoryMemoryStore,
  InMemoryPendingApprovalStore,
  resolveLocalAgent,
  threadTurnRunMetadata,
  threadTurnWorkflowId,
  type LLMProvider,
  type AgentTool,
  type RegisteredAgent,
} from "@promin/agent";
import {
  FakeWallClock,
  InMemoryWorkflowStorage,
  createWorkflowRunner,
  isCancelledRun,
  type WorkflowStorage,
} from "@promin/workflow";
import {
  InMemorySchedulerStorage,
  scheduleTickRunId,
  type DurableScheduleConfig,
  type ScheduleTick,
} from "@promin/workflow/scheduler";
import {
  AGENT_RUN_INTERRUPTED_ERROR_TAG,
  AgentTurnRecovery,
  LocalWorkflows,
  ZoryaAgents,
  ZoryaScheduler,
  type TurnRecoveryEvent,
} from "../../../index.ts";
import { ZoryaServer } from "../../server.ts";
import { localBackend, req } from "./agent-gateway-harness.ts";

const NS = "ns";
const scope = { namespaceId: NS, resourceId: "alice" };
const LEASE_TTL_MS = 60_000;
const key = { namespaceId: NS, threadId: "t1" };

/**
 * The production clustered store issues durable fencing epochs. The ordinary
 * in-memory store intentionally does not, so this replica harness adds the
 * monotonic epochs that a shared store supplies.
 */
class ReplicaLeaseStore extends InMemoryLeaseStore {
  private readonly generationByKey = new Map<string, number>();
  private readonly epochByLeaseId = new Map<string, number>();

  override async acquire(params: Parameters<InMemoryLeaseStore["acquire"]>[0]) {
    const result = await super.acquire(params);
    if (!result.acquired) {
      return {
        acquired: false as const,
        currentLease: this.withEpoch(result.currentLease),
      };
    }
    const encoded = `${params.key.namespaceId}|${params.key.threadId}`;
    const epoch = (this.generationByKey.get(encoded) ?? 0) + 1;
    this.generationByKey.set(encoded, epoch);
    this.epochByLeaseId.set(result.lease.leaseId, epoch);
    return { acquired: true as const, lease: { ...result.lease, epoch } };
  }

  override async renew(params: Parameters<InMemoryLeaseStore["renew"]>[0]) {
    const result = await super.renew(params);
    return result.renewed
      ? { renewed: true as const, lease: this.withEpoch(result.lease) }
      : {
          renewed: false as const,
          currentLease: result.currentLease ? this.withEpoch(result.currentLease) : null,
        };
  }

  override async get(params: Parameters<InMemoryLeaseStore["get"]>[0]) {
    const lease = await super.get(params);
    return lease ? this.withEpoch(lease) : null;
  }

  private withEpoch<T extends { readonly leaseId: string }>(lease: T): T & { epoch?: number } {
    const epoch = this.epochByLeaseId.get(lease.leaseId);
    return { ...lease, ...(epoch !== undefined && { epoch }) };
  }
}

/** Hide the indexed orphan query to exercise the age-only storage fallback. */
function withoutOrphanQuery(inner: InMemoryWorkflowStorage): WorkflowStorage {
  return new Proxy(inner, {
    get(target, prop, receiver) {
      if (prop === "listOrphanedRuns") return undefined;
      const value = Reflect.get(target, prop, receiver);
      return typeof value === "function" ? value.bind(target) : value;
    },
    has(target, prop) {
      return prop === "listOrphanedRuns" ? false : Reflect.has(target, prop);
    },
  });
}

/** Yield to the event loop until `check` holds (bounded, no real waiting). */
async function until(check: () => boolean | Promise<boolean>): Promise<void> {
  for (let i = 0; i < 500; i++) {
    if (await check()) return;
    await new Promise((resolve) => setTimeout(resolve, 0));
  }
  throw new Error("condition not reached");
}

/** An LLM whose answer the test releases; it gives up when the turn is aborted. */
function heldLlm() {
  let release!: (text: string) => void;
  const answer = new Promise<string>((resolve) => (release = resolve));
  let calls = 0;
  let aborted = false;
  const llm: LLMProvider = {
    chat: async ({ signal }) => {
      calls++;
      const gone = new Promise<never>((_, reject) => {
        const stop = () => {
          aborted = true;
          reject(new DOMException("aborted", "AbortError"));
        };
        if (signal?.aborted) stop();
        else signal?.addEventListener("abort", stop, { once: true });
      });
      return {
        content: await Promise.race([answer, gone]),
        finishReason: "stop",
      };
    },
  };
  return {
    llm,
    release,
    calls: () => calls,
    aborted: () => aborted,
  };
}

const instantLlm = (text: string): LLMProvider => ({
  chat: async () => ({ content: text, finishReason: "stop" }),
});

async function shared(roleTools: readonly string[] = []) {
  const clock = FakeWallClock.create("2026-01-01T00:00:00Z");
  const storage = new InMemoryWorkflowStorage({ clock });
  const memory = new InMemoryMemoryStore();
  const approvals = new InMemoryPendingApprovalStore({ clock });
  const registry = new InMemoryAgentRegistry({ clock });
  const leaseStore = new ReplicaLeaseStore({ clock });
  const schedulerStorage = new InMemorySchedulerStorage({ clock });
  await registry.register({
    id: "support",
    backend: {
      ...localBackend,
      role: {
        inline: {
          ...localBackend.role.inline,
          tools: [...roleTools],
        },
      },
    },
  });

  function replica(params: {
    id: string;
    llm: LLMProvider;
    persist?: boolean;
    tools?: Record<string, AgentTool<any, any>>;
  }) {
    const runner = createWorkflowRunner({ storage });
    const recovered: TurnRecoveryEvent[] = [];
    const agents = new ZoryaAgents({
      registry,
      approvals,
      memory,
      workerId: params.id,
      turnGate: new AgentTurnGate({
        leaseStore,
        defaultTtlMs: LEASE_TTL_MS,
        clock,
      }),
      turnRecovery: {
        graceMs: 1_000,
        onTurn: (event) => recovered.push(event),
      },
      streaming: { persist: params.persist ?? true },
      resolve: (recipe: RegisteredAgent) =>
        resolveLocalAgent(recipe, {
          runner,
          memory,
          approvals,
          llm: () => params.llm,
          tools: params.tools ?? {},
        }),
    });
    const workflows = new LocalWorkflows({
      storage,
      runner,
      definitions: {},
      sleepScanIntervalMs: 0,
    });
    const scheduler = new ZoryaScheduler({
      storage: schedulerStorage,
      workflows,
      agents,
      clock,
    });
    const server = new ZoryaServer({
      insecure: true,
      workflows,
      scheduler,
      agents,
      clock,
      logger: { log: () => {}, warn: () => {}, error: () => {} },
    });
    return { server, agents, scheduler, recovered, recovery: server.agentTurnRecovery! };
  }

  const contents = async () => (await memory.getMessages(key)).map((m) => m.content);
  return {
    clock,
    storage,
    schedulerStorage,
    memory,
    leaseStore,
    registry,
    replica,
    contents,
  };
}

describe("two replicas — durable stream reattach", () => {
  it("reattaches through the replica that is not running the turn and follows it to finish", async () => {
    const world = await shared();
    const held = heldLlm();
    const a = world.replica({ id: "replica-a", llm: held.llm });
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });

    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "question",
      }),
    );
    expect(started.status).toBe(200);
    const turnId = started.headers.get("x-turn-id")!;
    const firstReading = started.text();
    await until(() => held.calls() === 1);

    const attached = await b.server.handle(
      req(
        "GET",
        `/api/agents/support/threads/t1/stream?namespaceId=${NS}&resourceId=alice&turnId=${encodeURIComponent(turnId)}`,
      ),
    );
    expect(attached.status).toBe(200);
    let replayed: string | undefined;
    void attached.text().then((text) => (replayed = text));

    held.release("all green");
    expect(await firstReading).toContain("event: finish");
    await until(() => {
      world.clock.advance(500);
      return replayed !== undefined;
    });
    expect(replayed!).toContain(`id: ${turnId}:0`);
    expect(replayed!).toContain("event: finish");
    expect(replayed!).toContain('"text":"all green"');

    await a.server.stop();
    await b.server.stop();
  });

  it("a bare GET chooses the current shared turn over an older turn retained locally", async () => {
    const world = await shared();
    const held = heldLlm();
    const a = world.replica({ id: "replica-a", llm: held.llm });
    const b = world.replica({ id: "replica-b", llm: instantLlm("old answer") });

    const old = await b.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "old question",
        turnKey: "old-turn",
      }),
    );
    const oldTurnId = old.headers.get("x-turn-id")!;
    expect(await old.text()).toContain("event: finish");

    const current = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "current question",
        turnKey: "current-turn",
      }),
    );
    const currentTurnId = current.headers.get("x-turn-id")!;
    const currentReading = current.text();
    await until(() => held.calls() === 1);

    const attached = await b.server.handle(
      req("GET", `/api/agents/support/threads/t1/stream?namespaceId=${NS}&resourceId=alice`),
    );
    const selectedTurnId = attached.headers.get("x-turn-id");
    let replayed: string | undefined;
    void attached.text().then((text) => (replayed = text));
    held.release("current answer");
    await currentReading;
    await until(() => {
      world.clock.advance(500);
      return replayed !== undefined;
    });

    expect(oldTurnId).not.toBe(currentTurnId);
    expect(selectedTurnId).toBe(currentTurnId);
    expect(replayed!).toContain('"text":"current answer"');
    await a.server.stop();
    await b.server.stop();
  });

  it("a same-task POST with the same turn key attaches through the other replica", async () => {
    const world = await shared();
    const held = heldLlm();
    const a = world.replica({ id: "replica-a", llm: held.llm });
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });
    const body = { ...scope, task: "same question", turnKey: "same-turn" };

    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", body),
    );
    const turnId = started.headers.get("x-turn-id")!;
    const firstReading = started.text();
    await until(() => held.calls() === 1);

    const attached = await b.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", body),
    );
    expect(attached.status).toBe(200);
    expect(attached.headers.get("x-turn-id")).toBe(turnId);
    let replayed: string | undefined;
    void attached.text().then((text) => (replayed = text));

    held.release("same answer");
    await firstReading;
    await until(() => {
      world.clock.advance(500);
      return replayed !== undefined;
    });
    expect(replayed!).toContain('"text":"same answer"');
    await a.server.stop();
    await b.server.stop();
  });

  it("a different-task POST with the same turn key is rejected on the other replica", async () => {
    const world = await shared();
    const held = heldLlm();
    const a = world.replica({ id: "replica-a", llm: held.llm });
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });

    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "original question",
        turnKey: "conflicting-turn",
      }),
    );
    const firstReading = started.text();
    await until(() => held.calls() === 1);

    const conflict = await b.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "different question",
        turnKey: "conflicting-turn",
      }),
    );
    const status = conflict.status;
    const payload = status === 422 ? await conflict.json() : null;
    if (status !== 422 && conflict.body) await conflict.body.cancel();
    held.release("done");
    await firstReading;

    expect(status).toBe(422);
    expect(payload).toMatchObject({ error: "idempotency_key_mismatch" });
    await a.server.stop();
    await b.server.stop();
  });

  it("a bare GET replays the most recent completed turn when this replica retained nothing", async () => {
    const world = await shared();
    const a = world.replica({
      id: "replica-a",
      llm: instantLlm("completed answer"),
    });
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });

    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "completed question",
        turnKey: "completed-turn",
      }),
    );
    const turnId = started.headers.get("x-turn-id")!;
    expect(await started.text()).toContain("event: finish");

    const replay = await b.server.handle(
      req("GET", `/api/agents/support/threads/t1/stream?namespaceId=${NS}&resourceId=alice`),
    );
    expect(replay.status).toBe(200);
    expect(replay.headers.get("x-turn-id")).toBe(turnId);
    expect(await replay.text()).toContain('"text":"completed answer"');
    await a.server.stop();
    await b.server.stop();
  });

  it("resumes after Last-Event-ID without replaying the acknowledged frame", async () => {
    const world = await shared();
    const held = heldLlm();
    const a = world.replica({ id: "replica-a", llm: held.llm });
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });
    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "resume question",
        turnKey: "resume-turn",
      }),
    );
    const turnId = started.headers.get("x-turn-id")!;
    const firstReading = started.text();
    await until(() => held.calls() === 1);

    const attached = await b.server.handle(
      req(
        "GET",
        `/api/agents/support/threads/t1/stream?namespaceId=${NS}&resourceId=alice&turnId=${encodeURIComponent(turnId)}`,
        undefined,
        { "last-event-id": `${turnId}:0` },
      ),
    );
    let replayed: string | undefined;
    void attached.text().then((text) => (replayed = text));
    held.release("resumed answer");
    await firstReading;
    await until(() => {
      world.clock.advance(500);
      return replayed !== undefined;
    });

    expect(replayed!).not.toContain(`id: ${turnId}:0\n`);
    expect(replayed!).toContain(`id: ${turnId}:1\n`);
    expect(replayed!).toContain("event: finish");
    await a.server.stop();
    await b.server.stop();
  });

  it("does not expose a named turn through another resource's thread", async () => {
    const world = await shared();
    const held = heldLlm();
    const a = world.replica({ id: "replica-a", llm: held.llm });
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });
    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "private stream",
      }),
    );
    const turnId = started.headers.get("x-turn-id")!;
    const reading = started.text();
    await until(() => held.calls() === 1);
    await world.memory.createThread({
      namespaceId: NS,
      threadId: "t2",
      resourceId: "bob",
    });
    await world.memory.setThreadMetadata(
      { namespaceId: NS, threadId: "t2", resourceId: "bob" },
      { agentId: "support" },
    );

    const denied = await b.server.handle(
      req(
        "GET",
        `/api/agents/support/threads/t2/stream?namespaceId=${NS}&resourceId=bob&turnId=${encodeURIComponent(turnId)}`,
      ),
    );
    expect(denied.status).toBe(404);
    held.release("private answer");
    await reading;
    await a.server.stop();
    await b.server.stop();
  });

  it("keeps cross-replica reattach disabled when persistence is off", async () => {
    const world = await shared();
    const held = heldLlm();
    const a = world.replica({ id: "replica-a", llm: held.llm, persist: false });
    const b = world.replica({
      id: "replica-b",
      llm: instantLlm("unused"),
      persist: false,
    });
    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "local only",
      }),
    );
    const turnId = started.headers.get("x-turn-id")!;
    const reading = started.text();
    await until(() => held.calls() === 1);

    const missing = await b.server.handle(
      req(
        "GET",
        `/api/agents/support/threads/t1/stream?namespaceId=${NS}&resourceId=alice&turnId=${encodeURIComponent(turnId)}`,
      ),
    );
    expect(missing.status).toBe(404);
    held.release("done");
    await reading;
    await a.server.stop();
    await b.server.stop();
  });
});

describe("two replicas — cancel", () => {
  it("a cancel that reaches the other replica stops the turn where it runs", async () => {
    const world = await shared();
    const held = heldLlm();
    const a = world.replica({ id: "replica-a", llm: held.llm });
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });

    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "long question",
      }),
    );
    expect(started.status).toBe(200);
    const turnId = started.headers.get("x-turn-id")!;
    const reading = started.text();
    await until(() => held.calls() === 1);

    // The load balancer sends the cancel to the replica that is not running the turn.
    const cancelling = b.server.handle(req("POST", "/api/agents/support/threads/t1/cancel", scope));
    await until(async () => {
      const run = await world.storage.loadWorkflow(turnId);
      return run !== null && isCancelledRun(run);
    });
    // Replica A notices on its next check of the runs it is pumping.
    world.clock.advance(2_000);
    await until(() => held.aborted());
    await reading;
    await until(async () => (await world.leaseStore.get(key)) === null);
    // B's answer waits (on the clock) for A to let go of the thread.
    let answered: Response | undefined;
    void cancelling.then((res) => (answered = res));
    await until(() => {
      world.clock.advance(100);
      return answered !== undefined;
    });
    expect(answered!.status).toBe(200);
    expect(await answered!.json()).toEqual({
      turnId,
      cancelled: true,
      stopped: true,
    });

    // The thread takes a new turn at once, on either replica.
    const next = await b.server.handle(
      req("POST", "/api/agents/support/threads/t1", {
        ...scope,
        task: "again",
      }),
    );
    expect(next.status).toBe(200);
    await a.server.stop();
    await b.server.stop();
  });

  it("answers 404 when no turn of the thread is running anywhere", async () => {
    const world = await shared();
    const a = world.replica({ id: "replica-a", llm: instantLlm("done") });
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });
    expect(
      (
        await a.server.handle(
          req("POST", "/api/agents/support/threads/t1", {
            ...scope,
            task: "hi",
          }),
        )
      ).status,
    ).toBe(200);
    const res = await b.server.handle(req("POST", "/api/agents/support/threads/t1/cancel", scope));
    expect(res.status).toBe(404);
    expect(await res.json()).toMatchObject({ error: "turn_not_running" });
    await a.server.stop();
    await b.server.stop();
  });

  it("does not let a caller cancel another resource's turn by naming its run", async () => {
    const world = await shared();
    const held = heldLlm();
    const a = world.replica({ id: "replica-a", llm: held.llm });
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });
    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "private",
      }),
    );
    const turnId = started.headers.get("x-turn-id")!;
    const reading = started.text();
    await until(() => held.calls() === 1);
    // Bob owns thread t2 and names Alice's run.
    await world.memory.createThread({
      namespaceId: NS,
      threadId: "t2",
      resourceId: "bob",
    });
    await world.memory.setThreadMetadata(
      { namespaceId: NS, threadId: "t2", resourceId: "bob" },
      { agentId: "support" },
    );
    const res = await b.server.handle(
      req("POST", "/api/agents/support/threads/t2/cancel", {
        namespaceId: NS,
        resourceId: "bob",
        turnId,
      }),
    );
    expect(res.status).toBe(404);
    // Alice's turn runs on and finishes.
    held.release("fine");
    expect(await reading).toContain("event: finish");
    expect((await world.storage.loadWorkflow(turnId))?.status).toBe("completed");
    await a.server.stop();
    await b.server.stop();
  });
});

describe("two replicas — a turn that loses its lease", () => {
  it("is cancelled and commits nothing once another owner holds the thread", async () => {
    const world = await shared();
    const held = heldLlm();
    const a = world.replica({ id: "replica-a", llm: held.llm });
    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "question",
      }),
    );
    const reading = started.text();
    await until(() => held.calls() === 1);
    expect(await world.contents()).toEqual(["question"]);

    // As after a pause longer than the lease: it is gone, and replica B has the thread.
    const lost = (await world.leaseStore.get(key))!;
    await world.leaseStore.release({ leaseId: lost.leaseId });
    const taken = await world.leaseStore.acquire({
      key,
      ownerId: "replica-b",
      ttlMs: LEASE_TTL_MS,
    });
    expect(taken.acquired).toBe(true);

    // A's next renewal finds the thread taken: the turn is told to stop.
    world.clock.advance(LEASE_TTL_MS / 3);
    await until(() => held.aborted());
    const frames = await reading;
    expect(frames).not.toContain("event: finish");
    // Nothing of the stopped turn reached the thread after its question.
    expect(await world.contents()).toEqual(["question"]);
    // And B's lease is untouched by A letting go.
    expect((await world.leaseStore.get(key))?.ownerId).toBe("replica-b");
    await a.server.stop();
  });

  it("cannot overwrite working memory after another holder advances the fence", async () => {
    const world = await shared(["late_write"]);
    let release!: () => void;
    const resume = new Promise<void>((resolve) => (release = resolve));
    let toolStarted = false;
    let toolFinished = false;
    let toolFence: { readonly epoch?: number; readonly signal: AbortSignal } | undefined;
    const lateWrite: AgentTool<Record<string, never>, string> = {
      name: "late_write",
      description: "write after a pause",
      parameters: z.object({}),
      execute: async (_input, ctx) => {
        toolFence = ctx?.turnFence;
        toolStarted = true;
        try {
          await resume;
          await world.memory.setThreadWorking(key, "stale holder", {
            ...(ctx?.turnFence?.epoch !== undefined && { turnEpoch: ctx.turnFence.epoch }),
          });
          return "written";
        } finally {
          toolFinished = true;
        }
      },
    };
    const llm: LLMProvider = {
      chat: async () => ({
        content: null,
        finishReason: "tool_calls",
        toolCalls: [{ id: "late-1", name: "late_write", input: {} }],
      }),
    };
    const a = world.replica({
      id: "replica-a",
      llm,
      tools: { late_write: lateWrite },
    });
    const started = await a.server.handle(
      req("POST", "/api/agents/support/threads/t1/stream", {
        ...scope,
        task: "write late",
      }),
    );
    const reading = started.text();
    await until(() => toolStarted);

    const lost = (await world.leaseStore.get(key))!;
    await world.leaseStore.release({ leaseId: lost.leaseId });
    const taken = await world.leaseStore.acquire({
      key,
      ownerId: "replica-b",
      ttlMs: LEASE_TTL_MS,
    });
    expect(taken.acquired).toBe(true);
    if (!taken.acquired) throw new Error("lease takeover failed");
    await world.memory.setThreadWorking(key, "new holder", {
      ...(taken.lease.epoch !== undefined && { turnEpoch: taken.lease.epoch }),
    });

    world.clock.advance(LEASE_TTL_MS / 3);
    await until(() => toolFence?.signal.aborted === true);
    release();
    await until(() => toolFinished);
    await reading;

    expect((await world.memory.getThread(key))?.workingMemory).toBe("new holder");
    await a.server.stop();
  });
});

describe("two replicas — recovery of an interrupted turn", () => {
  /** A turn's run as its process left it: created, its question recorded, never finished. */
  async function interruptedTurn(world: Awaited<ReturnType<typeof shared>>) {
    const workflowId = threadTurnWorkflowId({
      namespaceId: NS,
      threadId: "t1",
      turnKey: "k1",
    });
    await world.memory.createThread({ ...key, resourceId: "alice" });
    await world.memory.setThreadMetadata({ ...key, resourceId: "alice" }, { agentId: "support" });
    await world.storage.createWorkflow({
      workflowId,
      workflowName: "support",
      input: { task: "what is the status?", messages: [] },
      namespace: NS,
      metadata: threadTurnRunMetadata({
        agentId: "support",
        threadId: "t1",
        resourceId: "alice",
      }),
    });
    // Nobody has touched the run for longer than recovery's grace period.
    world.clock.advance(5_000);
    return workflowId;
  }

  it("the surviving replica finishes the turn under the same run id", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("all green") });
    const workflowId = await interruptedTurn(world);

    expect(await b.recovery.sweep()).toEqual({ found: 1 });
    await b.recovery.idle();

    expect(b.recovered).toEqual([
      {
        workflowId,
        turn: { agentId: "support", threadId: "t1", resourceId: "alice" },
        origin: "thread",
        outcome: "recovered",
      },
    ]);
    expect((await world.storage.loadWorkflow(workflowId))?.status).toBe("completed");
    expect(await world.contents()).toEqual(["what is the status?", "all green"]);
    expect(await world.leaseStore.get(key)).toBeNull();
    // Nothing is left to recover.
    expect(await b.recovery.sweep()).toEqual({ found: 0 });
    await b.server.stop();
  });

  it("streams a reset and the recovered answer after persisted partial text", async () => {
    const world = await shared();
    const b = world.replica({
      id: "replica-b",
      llm: instantLlm("recovered answer"),
    });
    const workflowId = await interruptedTurn(world);
    await world.storage.appendStreamChunk({
      workflowId,
      streamId: "agent-turn",
      appendedBy: "external",
      chunkId: "0",
      payload: {
        firstSeq: 0,
        frames: [
          { event: "thread", data: { turnId: workflowId } },
          { event: null, data: { delta: "partial answer" } },
        ],
      },
    });

    const attached = await b.server.handle(
      req(
        "GET",
        `/api/agents/support/threads/t1/stream?namespaceId=${NS}&resourceId=alice&turnId=${encodeURIComponent(workflowId)}`,
      ),
    );
    expect(attached.status).toBe(200);
    let replayed: string | undefined;
    void attached.text().then((text) => (replayed = text));

    expect(await b.recovery.sweep()).toEqual({ found: 1 });
    await b.recovery.idle();
    await until(() => {
      world.clock.advance(500);
      return replayed !== undefined;
    });

    expect(replayed!).toContain(`id: ${workflowId}:1`);
    expect(replayed!).toContain("event: reset");
    expect(replayed!).toContain('"fromSeq":1');
    expect(replayed!).toContain('"text":"recovered answer"');
    expect(replayed!).toContain("event: finish");
    await b.server.stop();
  });

  it("leaves the turn alone while its thread's lease is held, and takes it once that expired", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("all green") });
    const workflowId = await interruptedTurn(world);
    // The lease of the process that died is still running out.
    await world.leaseStore.acquire({
      key,
      ownerId: "replica-a",
      ttlMs: LEASE_TTL_MS,
    });

    await b.recovery.sweep();
    await b.recovery.idle();
    expect(b.recovered.map((e) => e.outcome)).toEqual(["thread_busy"]);
    expect((await world.storage.loadWorkflow(workflowId))?.status).toBe("pending");

    world.clock.advance(LEASE_TTL_MS + 1);
    await b.recovery.sweep();
    await b.recovery.idle();
    expect(b.recovered.map((e) => e.outcome)).toEqual(["thread_busy", "recovered"]);
    expect(await world.contents()).toEqual(["what is the status?", "all green"]);
    await b.server.stop();
  });

  it("cancels a turn whose agent no longer exists, so it stops counting as in flight", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });
    const workflowId = await interruptedTurn(world);
    for (const version of await world.registry.versions({ id: "support" })) {
      await world.registry.unregister({
        id: "support",
        version: version.version,
      });
    }

    await b.recovery.sweep();
    await b.recovery.idle();
    expect(b.recovered).toMatchObject([{ workflowId, outcome: "cancelled" }]);
    const run = await world.storage.loadWorkflow(workflowId);
    expect(run !== null && isCancelledRun(run)).toBe(true);
    await b.server.stop();
  });

  it("leaves runs that are not thread turns to the workflow layers", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("unused") });
    await world.storage.createWorkflow({
      workflowId: "plain-run",
      workflowName: "some-workflow",
      input: {},
      namespace: NS,
    });
    world.clock.advance(5_000);
    expect(await b.recovery.sweep()).toEqual({ found: 0 });
    expect((await world.storage.loadWorkflow("plain-run"))?.status).toBe("pending");
    await b.server.stop();
  });
});

describe("two replicas — recovery by agent run origin", () => {
  async function interruptedSchedule(
    world: Awaited<ReturnType<typeof shared>>,
    params: { id: string; threadId?: string },
  ): Promise<{ runId: string; tick: ScheduleTick; schedule: DurableScheduleConfig }> {
    const task = `run ${params.id}`;
    const schedule: DurableScheduleConfig = {
      id: params.id,
      intervalMs: 60_000,
      enabled: true,
      securityContext: {
        actor: { kind: "operator", id: "operator" },
        effective: { kind: "user", id: "alice" },
      },
      metadata: {
        agentTrigger: true,
        agentId: "support",
        task,
        namespaceId: NS,
        resourceId: "alice",
        ...(params.threadId !== undefined && { threadId: params.threadId }),
        createdByAgent: "support",
      },
    };
    await world.schedulerStorage.upsertSchedule(schedule);
    const incarnation = (await world.schedulerStorage.loadScheduleState(params.id))!.incarnation;
    const scheduledAt = new Date(world.clock.currentTimeMs() - 2_000);
    const tick: ScheduleTick = {
      scheduleId: params.id,
      scheduledAt,
      firedAt: scheduledAt,
      incarnation,
      tickNumber: 3,
    };
    const runId = scheduleTickRunId(tick);
    if (params.threadId !== undefined) {
      const threadKey = { namespaceId: NS, threadId: params.threadId, resourceId: "alice" };
      await world.memory.createThread(threadKey);
      await world.memory.setThreadMetadata(threadKey, { agentId: "support" });
    }
    const source = {
      kind: "scheduled" as const,
      firedAt: scheduledAt,
      scheduleId: params.id,
    };
    await world.storage.createWorkflow({
      workflowId: runId,
      workflowName: "support",
      workflowType: AGENT_TURN_WORKFLOW_TYPE,
      namespace: NS,
      securityContext: {
        actor: { kind: "operator", id: "operator" },
        effective: { kind: "user", id: "alice" },
      },
      input: { task: frameTask({ task, source }), messages: [] },
      metadata: {
        [AGENT_RUN_METADATA.origin]: "schedule",
        [AGENT_RUN_METADATA.agentId]: "support",
        [AGENT_RUN_METADATA.scheduleId]: params.id,
        [AGENT_RUN_METADATA.scheduleIncarnation]: incarnation,
        [AGENT_RUN_METADATA.scheduleTick]: tick.tickNumber,
        [AGENT_RUN_METADATA.scheduleAt]: scheduledAt.getTime(),
        [AGENT_RUN_METADATA.scheduleTarget]: agentScheduleRecoveryTarget(
          schedule as DurableScheduleConfig & {
            metadata: import("@promin/agent").AgentScheduleMetadata;
          },
        ),
        ...(params.threadId !== undefined &&
          threadTurnRunMetadata({
            agentId: "support",
            threadId: params.threadId,
            resourceId: "alice",
          })),
      },
    });
    world.clock.advance(5_000);
    return { runId, tick, schedule };
  }

  it("redelivers non-thread and thread schedule ticks through the scheduler", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("recovered schedule") });
    const oneShot = await interruptedSchedule(world, { id: "one-shot-schedule" });
    const threaded = await interruptedSchedule(world, {
      id: "thread-schedule",
      threadId: "scheduled-thread",
    });

    expect(await b.recovery.sweep()).toEqual({ found: 2 });
    await b.recovery.idle();
    await until(async () => {
      const runs = await Promise.all([
        world.storage.loadWorkflow(oneShot.runId),
        world.storage.loadWorkflow(threaded.runId),
      ]);
      return runs.every((run) => run?.status === "completed");
    });

    expect(b.recovered).toEqual(
      expect.arrayContaining([
        expect.objectContaining({
          workflowId: oneShot.runId,
          origin: "schedule",
          outcome: "recovered",
        }),
        expect.objectContaining({
          workflowId: threaded.runId,
          origin: "schedule",
          turn: {
            agentId: "support",
            threadId: "scheduled-thread",
            resourceId: "alice",
          },
          outcome: "recovered",
        }),
      ]),
    );
    expect(
      (await world.memory.getMessages({ namespaceId: NS, threadId: "scheduled-thread" })).map(
        (message) => message.content,
      ),
    ).toEqual([
      frameTask({
        task: "run thread-schedule",
        source: {
          kind: "scheduled",
          firedAt: threaded.tick.scheduledAt,
          scheduleId: threaded.tick.scheduleId,
        },
      }),
      "recovered schedule",
    ]);
    await b.server.stop();
  });

  it("cancels the old run when its schedule was deleted or recreated", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("must not run") });
    const interrupted = await interruptedSchedule(world, { id: "deleted-schedule" });
    await world.schedulerStorage.deleteSchedule(interrupted.schedule.id);
    await world.schedulerStorage.upsertSchedule(interrupted.schedule);

    expect(await b.recovery.sweep()).toEqual({ found: 1 });
    await b.recovery.idle();
    expect(b.recovered).toMatchObject([
      { workflowId: interrupted.runId, origin: "schedule", outcome: "cancelled" },
    ]);
    expect(isCancelledRun((await world.storage.loadWorkflow(interrupted.runId))!)).toBe(true);
    await b.server.stop();
  });

  it("cancels an old tick when an in-place edit changes its execution target", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("must not run") });
    const interrupted = await interruptedSchedule(world, { id: "edited-schedule" });
    const before = await world.schedulerStorage.loadScheduleState(interrupted.schedule.id);
    await world.schedulerStorage.upsertSchedule({
      ...interrupted.schedule,
      metadata: {
        ...interrupted.schedule.metadata,
        task: "a different task",
      },
    });
    expect(
      (await world.schedulerStorage.loadScheduleState(interrupted.schedule.id))?.incarnation,
    ).toBe(before?.incarnation);

    expect(await b.recovery.sweep()).toEqual({ found: 1 });
    await b.recovery.idle();
    expect(isCancelledRun((await world.storage.loadWorkflow(interrupted.runId))!)).toBe(true);
    await b.server.stop();
  });

  it("fails interrupted gateway one-shots once and ignores unstamped child runs", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("must not run") });
    await world.storage.createWorkflow({
      workflowId: "interrupted-invoke",
      workflowName: "support",
      workflowType: AGENT_TURN_WORKFLOW_TYPE,
      namespace: NS,
      input: { task: "gateway call", messages: [] },
      metadata: {
        [AGENT_RUN_METADATA.origin]: "invoke",
        [AGENT_RUN_METADATA.agentId]: "support",
      },
    });
    await world.storage.createWorkflow({
      workflowId: "sub-agent-child",
      workflowName: "support",
      namespace: NS,
      parentWorkflowId: "parent-run",
      input: { task: "child", messages: [] },
    });
    world.clock.advance(5_000);

    expect(await b.recovery.sweep()).toEqual({ found: 1 });
    await b.recovery.idle();
    const interrupted = await world.storage.loadWorkflow("interrupted-invoke");
    expect(interrupted).toMatchObject({
      status: "failed",
      errorTag: AGENT_RUN_INTERRUPTED_ERROR_TAG,
    });
    expect((await world.storage.loadWorkflow("sub-agent-child"))?.status).toBe("pending");
    expect(b.recovered).toMatchObject([
      { workflowId: "interrupted-invoke", origin: "invoke", outcome: "interrupted" },
    ]);
    expect(await b.recovery.sweep()).toEqual({ found: 0 });
    await b.server.stop();
  });

  it("ignores incomplete or inconsistent origin metadata", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("must not run") });
    await world.storage.createWorkflow({
      workflowId: "missing-agent-id",
      workflowName: "ordinary",
      input: null,
      metadata: { [AGENT_RUN_METADATA.origin]: "invoke" },
    });
    await world.storage.createWorkflow({
      workflowId: "wrong-workflow-name",
      workflowName: "ordinary",
      input: null,
      metadata: {
        [AGENT_RUN_METADATA.origin]: "invoke",
        [AGENT_RUN_METADATA.agentId]: "support",
      },
    });
    world.clock.advance(5_000);

    expect(await b.recovery.sweep()).toEqual({ found: 0 });
    expect((await world.storage.loadWorkflow("missing-agent-id"))?.status).toBe("pending");
    expect((await world.storage.loadWorkflow("wrong-workflow-name"))?.status).toBe("pending");
    await b.server.stop();
  });

  it("does not terminate a live invoke through the age-only orphan fallback", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("must not run") });
    await world.storage.createWorkflow({
      workflowId: "live-invoke",
      workflowName: "support",
      workflowType: AGENT_TURN_WORKFLOW_TYPE,
      namespace: NS,
      input: { task: "still running", messages: [] },
      metadata: {
        [AGENT_RUN_METADATA.origin]: "invoke",
        [AGENT_RUN_METADATA.agentId]: "support",
      },
    });
    const held = await world.storage.tryLock({
      workflowId: "live-invoke",
      lockDurationMs: 60_000,
    });
    expect(held.acquired).toBe(true);
    world.clock.advance(5_000);
    const events: TurnRecoveryEvent[] = [];
    const recovery = new AgentTurnRecovery({
      agents: b.agents,
      storage: withoutOrphanQuery(world.storage),
      scheduler: b.scheduler,
      clock: world.clock,
      graceMs: 1_000,
      onTurn: (event) => events.push(event),
    });

    expect(await recovery.sweep()).toEqual({ found: 1 });
    await recovery.idle();
    expect((await world.storage.loadWorkflow("live-invoke"))?.status).toBe("pending");
    expect(events).toMatchObject([
      { workflowId: "live-invoke", origin: "invoke", outcome: "run_busy" },
    ]);
    await world.storage.releaseLock({
      workflowId: "live-invoke",
      ...(held.token !== undefined && { guard: { fenceToken: held.token } }),
    });
    await b.server.stop();
  });

  it("does not terminalize a fresh run generation found after the orphan scan", async () => {
    const world = await shared();
    const b = world.replica({ id: "replica-b", llm: instantLlm("must not run") });
    await world.storage.createWorkflow({
      workflowId: "rerun-race",
      workflowName: "support",
      workflowType: AGENT_TURN_WORKFLOW_TYPE,
      namespace: NS,
      input: { task: "old run", messages: [] },
      metadata: {
        [AGENT_RUN_METADATA.origin]: "invoke",
        [AGENT_RUN_METADATA.agentId]: "support",
      },
    });
    world.clock.advance(5_000);
    let advanced = false;
    const racingStorage: WorkflowStorage = new Proxy(world.storage, {
      get(target, prop, receiver) {
        if (prop === "tryLockAndLoad") {
          return async (params: Parameters<WorkflowStorage["tryLockAndLoad"]>[0]) => {
            if (!advanced) {
              advanced = true;
              await target.startFreshRun({
                workflowId: "rerun-race",
                expectedRun: 1,
                nextInput: { value: { task: "fresh run", messages: [] } },
              });
            }
            return target.tryLockAndLoad(params);
          };
        }
        const value = Reflect.get(target, prop, receiver);
        return typeof value === "function" ? value.bind(target) : value;
      },
    });
    const recovery = new AgentTurnRecovery({
      agents: b.agents,
      storage: racingStorage,
      scheduler: b.scheduler,
      clock: world.clock,
      graceMs: 1_000,
    });

    expect(await recovery.sweep()).toEqual({ found: 1 });
    await recovery.idle();
    expect(await world.storage.loadWorkflow("rerun-race")).toMatchObject({
      run: 2,
      status: "pending",
      input: { task: "fresh run", messages: [] },
    });
    await b.server.stop();
  });
});
