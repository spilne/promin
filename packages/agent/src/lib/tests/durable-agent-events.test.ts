import { describe, expect, it } from "bun:test";
import {
  InMemoryWorkflowStorage,
  completeSignal,
  createWorkflowRunner,
  type AppendStreamChunkParams,
  workflow,
} from "@promin/workflow";
import { z } from "zod";
import { agentAction } from "../agent-action.ts";
import { LLMHttpError } from "../adapters/llm-http.ts";
import type { LLMProvider } from "../llm-provider.ts";
import {
  AGENT_STREAM_BYTES_METADATA_KEY,
  AGENT_STREAM_PROTOCOL_METADATA_KEY,
  AGENT_STREAM_STATE_METADATA_KEY,
  WORKER_AGENT_EVENTS_STREAM,
  flushDurableAgentEvents,
  persistDurableAgentEvent,
  reconstructDurableAgentText,
  type DurableAgentEventBatch,
} from "../durable-agent-events.ts";
import { tool } from "../tool.ts";
import { crashAndRecover, lastMessage, reactiveLLM } from "./engine-harness.ts";

const protocolMetadata = {
  [AGENT_STREAM_PROTOCOL_METADATA_KEY]: 1,
  [AGENT_STREAM_BYTES_METADATA_KEY]: 0,
};

function actThenAnswer() {
  return reactiveLLM((messages) =>
    lastMessage(messages)?.role === "tool"
      ? { content: "done", finishReason: "stop" }
      : {
          content: null,
          finishReason: "tool_calls",
          toolCalls: [{ id: "call-1", name: "deploy", input: { env: "prod" } }],
        },
  );
}

async function batches(storage: InMemoryWorkflowStorage, workflowId: string) {
  const chunks = await storage.readStreamChunks({
    workflowId,
    streamId: WORKER_AGENT_EVENTS_STREAM,
  });
  return {
    chunks,
    events: chunks.flatMap(
      (chunk) => (chunk.payload as DurableAgentEventBatch).events as Array<{ type?: string }>,
    ),
  };
}

function deferred() {
  let resolve!: () => void;
  const promise = new Promise<void>((done) => {
    resolve = done;
  });
  return { promise, resolve };
}

describe("durable agent events", () => {
  it("continues the same stream when another runner resumes an approval", async () => {
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "durable-approval";
    await storage.createWorkflow({
      workflowId,
      workflowName: "durable-approval-agent",
      input: { task: "ship it" },
      runSource: "agent",
      metadata: protocolMetadata,
    });
    const deploy = tool({
      name: "deploy",
      description: "deploy",
      parameters: z.object({ env: z.string() }),
      requireApproval: true,
      execute: async () => "deployed",
    });
    const build = () =>
      agentAction({ name: "durable-approval-agent", llm: actThenAnswer(), tools: { deploy } });

    const firstRunner = createWorkflowRunner({ storage, executorId: "worker-a" });
    const first = await firstRunner.runSafe({
      workflow: build(),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(first.error).toBeTruthy();
    const before = await batches(storage, workflowId);
    expect(before.events.map((event) => event.type)).toContain("approval.requested");

    const state = await storage.loadWorkflow(workflowId);
    const waiting = Object.values(state!.steps).find(
      (step) => step.status === "waiting_for_signal",
    )!;
    await completeSignal({
      storage,
      workflowId,
      stepName: waiting.stepName,
      signalName: "approve:call-1",
      value: { approved: true },
    });

    const secondRunner = createWorkflowRunner({ storage, executorId: "worker-b" });
    const result = await secondRunner.run({
      workflow: build(),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(result.answer).toBe("done");

    const after = await batches(storage, workflowId);
    expect(after.chunks.map((chunk) => chunk.chunkIndex)).toEqual(
      after.chunks.map((_, index) => index),
    );
    const types = after.events.map((event) => event.type);
    expect(types.filter((type) => type === "turn.start")).toHaveLength(1);
    expect(types.filter((type) => type === "approval.requested")).toHaveLength(1);
    expect(types).toContain("approval.decision");
    expect(types).toContain("tool.start");
    expect(types.at(-1)).toBe("turn.end");
  });

  for (const failure of ["before", "after"] as const) {
    it(`retries an append whose ${failure}-commit response fails without duplicating events`, async () => {
      const storage = new InMemoryWorkflowStorage();
      const workflowId = `append-${failure}`;
      await storage.createWorkflow({
        workflowId,
        workflowName: `append-${failure}-agent`,
        input: { task: "hello" },
        runSource: "agent",
        metadata: protocolMetadata,
      });
      const original = storage.appendStreamChunk.bind(storage);
      let attempts = 0;
      storage.appendStreamChunk = async (params: AppendStreamChunkParams) => {
        if (params.streamId !== WORKER_AGENT_EVENTS_STREAM) return original(params);
        attempts += 1;
        if (attempts === 1) {
          if (failure === "after") await original(params);
          throw new Error(`${failure} commit`);
        }
        return original(params);
      };

      const runner = createWorkflowRunner({ storage });
      const result = await runner.run({
        workflow: agentAction({
          name: `append-${failure}-agent`,
          llm: reactiveLLM(() => ({ content: "hello", finishReason: "stop" })),
        }),
        workflowId,
        input: undefined,
        useStoredInput: true,
      });
      expect(result.answer).toBe("hello");
      expect(attempts).toBe(2);
      const persisted = await batches(storage, workflowId);
      expect(persisted.chunks).toHaveLength(1);
      expect(persisted.events.map((event) => event.type)).toEqual([
        "turn.start",
        "stream.reset",
        "token.delta",
        "llm.call",
        "turn.end",
      ]);
    });
  }

  it("finishes retrying one logical batch before a later batch can append", async () => {
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "ordered-batch-retry";
    await storage.createWorkflow({
      workflowId,
      workflowName: "ordered-batch-retry-agent",
      input: { task: "hello" },
      runSource: "agent",
      metadata: protocolMetadata,
    });
    const original = storage.appendStreamChunk.bind(storage);
    const firstAttempt = deferred();
    const releaseFirst = deferred();
    let attempts = 0;
    storage.appendStreamChunk = async (params: AppendStreamChunkParams) => {
      if (params.streamId !== WORKER_AGENT_EVENTS_STREAM) return original(params);
      attempts += 1;
      if (attempts === 1) {
        firstAttempt.resolve();
        await releaseFirst.promise;
        throw new Error("first batch failed before commit");
      }
      return original(params);
    };

    const running = createWorkflowRunner({ storage }).run({
      workflow: agentAction({
        name: "ordered-batch-retry-agent",
        llm: reactiveLLM(() => ({ content: "x".repeat(5_000), finishReason: "stop" })),
      }),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    await firstAttempt.promise;
    releaseFirst.resolve();
    expect((await running).answer).toBe("x".repeat(5_000));

    const persisted = await batches(storage, workflowId);
    expect(persisted.chunks.length).toBeGreaterThan(1);
    expect((persisted.chunks[0]!.payload as DurableAgentEventBatch).events).toEqual(
      expect.arrayContaining([expect.objectContaining({ type: "turn.start" })]),
    );
    expect(persisted.events.at(-1)).toMatchObject({ type: "turn.end" });
  });

  it("serializes the retry lifecycle of directly adjacent batches", async () => {
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "adjacent-batch-retry";
    await storage.createWorkflow({
      workflowId,
      workflowName: "adjacent-batch-retry-agent",
      input: null,
      runSource: "agent",
      metadata: protocolMetadata,
    });
    const original = storage.appendStreamChunk.bind(storage);
    const firstAttempt = deferred();
    const releaseFirst = deferred();
    let attempts = 0;
    storage.appendStreamChunk = async (params: AppendStreamChunkParams) => {
      if (params.streamId !== WORKER_AGENT_EVENTS_STREAM) return original(params);
      attempts += 1;
      if (attempts === 1) {
        firstAttempt.resolve();
        await releaseFirst.promise;
        throw new Error("first batch failed before commit");
      }
      return original(params);
    };
    const wf = workflow<null>({ name: "adjacent-batch-retry-agent" })
      .journaled("emit", function* () {
        persistDurableAgentEvent({
          type: "tool.progress",
          turn: 0,
          step: 0,
          toolCallId: "first",
          name: "work",
          payload: "a".repeat(5_000),
          ts: 1,
        });
        persistDurableAgentEvent({
          type: "tool.progress",
          turn: 0,
          step: 0,
          toolCallId: "second",
          name: "work",
          payload: "b".repeat(5_000),
          ts: 2,
        });
        flushDurableAgentEvents();
        return "ok";
      })
      .build();

    const running = createWorkflowRunner({ storage }).run({
      workflow: wf,
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    await firstAttempt.promise;
    releaseFirst.resolve();
    expect(await running).toBe("ok");
    const persisted = await batches(storage, workflowId);
    expect(
      persisted.chunks.map(
        (chunk) =>
          ((chunk.payload as DurableAgentEventBatch).events[0] as { toolCallId?: string })
            .toolCallId,
      ),
    ).toEqual(["first", "second"]);
  });

  it("stops the observer path after bounded retries when stream storage stays down", async () => {
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "append-permanent-failure";
    await storage.createWorkflow({
      workflowId,
      workflowName: "append-permanent-failure-agent",
      input: { task: "hello" },
      runSource: "agent",
      metadata: protocolMetadata,
    });
    const original = storage.appendStreamChunk.bind(storage);
    let attempts = 0;
    storage.appendStreamChunk = async (params: AppendStreamChunkParams) => {
      if (params.streamId !== WORKER_AGENT_EVENTS_STREAM) return original(params);
      attempts += 1;
      throw new Error("stream storage unavailable");
    };

    const result = await createWorkflowRunner({ storage }).runSafe({
      workflow: agentAction({
        name: "append-permanent-failure-agent",
        llm: reactiveLLM(() => ({ content: "hello", finishReason: "stop" })),
      }),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(result.error).toBeTruthy();
    expect(attempts).toBe(3);
    expect((await batches(storage, workflowId)).chunks).toEqual([]);
    expect((await storage.loadWorkflow(workflowId))?.metadata).toMatchObject({
      [AGENT_STREAM_STATE_METADATA_KEY]: "failed",
    });
  });

  it("never persists a later batch after the first batch permanently fails", async () => {
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "failed-prefix";
    await storage.createWorkflow({
      workflowId,
      workflowName: "failed-prefix-agent",
      input: { task: "hello" },
      runSource: "agent",
      metadata: protocolMetadata,
    });
    const original = storage.appendStreamChunk.bind(storage);
    let attempts = 0;
    storage.appendStreamChunk = async (params: AppendStreamChunkParams) => {
      if (params.streamId !== WORKER_AGENT_EVENTS_STREAM) return original(params);
      attempts += 1;
      if (attempts <= 3) throw new Error("first batch is unavailable");
      return original(params);
    };

    const result = await createWorkflowRunner({ storage }).runSafe({
      workflow: agentAction({
        name: "failed-prefix-agent",
        llm: reactiveLLM(() => ({ content: "x".repeat(5_000), finishReason: "stop" })),
      }),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(result.error).toBeTruthy();
    expect(attempts).toBe(3);
    expect((await batches(storage, workflowId)).chunks).toEqual([]);
  });

  it("fails the run instead of allowing a suffix after durable stream storage fails", async () => {
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "failed-stream-resume";
    await storage.createWorkflow({
      workflowId,
      workflowName: "failed-stream-resume-agent",
      input: { task: "ship it" },
      runSource: "agent",
      metadata: protocolMetadata,
    });
    const deploy = tool({
      name: "deploy",
      description: "deploy",
      parameters: z.object({ env: z.string() }),
      requireApproval: true,
      execute: async () => "deployed",
    });
    const original = storage.appendStreamChunk.bind(storage);
    storage.appendStreamChunk = async (params: AppendStreamChunkParams) => {
      if (params.streamId === WORKER_AGENT_EVENTS_STREAM) throw new Error("stream unavailable");
      return original(params);
    };
    const build = () =>
      agentAction({ name: "failed-stream-resume-agent", llm: actThenAnswer(), tools: { deploy } });

    const first = await createWorkflowRunner({ storage, executorId: "worker-a" }).runSafe({
      workflow: build(),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(first.error).toBeTruthy();
    expect((await storage.loadWorkflow(workflowId))?.metadata).toMatchObject({
      [AGENT_STREAM_STATE_METADATA_KEY]: "failed",
    });
    storage.appendStreamChunk = original;
    const result = await createWorkflowRunner({ storage, executorId: "worker-b" }).runSafe({
      workflow: build(),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(result.error).toBeTruthy();
    expect((await batches(storage, workflowId)).chunks).toEqual([]);
  });

  it("still fails closed when both the stream append and failure-metadata write fail", async () => {
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "append-and-metadata-failure";
    await storage.createWorkflow({
      workflowId,
      workflowName: "append-and-metadata-failure-agent",
      input: { task: "hello" },
      runSource: "agent",
      metadata: protocolMetadata,
    });
    const append = storage.appendStreamChunk.bind(storage);
    const setMetadata = storage.setWorkflowMetadata.bind(storage);
    storage.appendStreamChunk = async (params: AppendStreamChunkParams) => {
      if (params.streamId === WORKER_AGENT_EVENTS_STREAM) throw new Error("append unavailable");
      return append(params);
    };
    storage.setWorkflowMetadata = async (params) => {
      if (AGENT_STREAM_STATE_METADATA_KEY in params.patch) {
        throw new Error("metadata unavailable");
      }
      return setMetadata(params);
    };
    const build = () =>
      agentAction({
        name: "append-and-metadata-failure-agent",
        llm: reactiveLLM(() => ({ content: "hello", finishReason: "stop" })),
      });

    const first = await createWorkflowRunner({
      storage,
      hooks: { onMetadataWriteError() {} },
    }).runSafe({
      workflow: build(),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(first.error).toBeTruthy();
    expect(await storage.loadWorkflow(workflowId)).toMatchObject({ status: "failed" });
    expect((await storage.loadWorkflow(workflowId))?.metadata).not.toHaveProperty(
      AGENT_STREAM_STATE_METADATA_KEY,
    );

    storage.appendStreamChunk = append;
    storage.setWorkflowMetadata = setMetadata;
    const second = await createWorkflowRunner({
      storage,
      executorId: "worker-b",
      hooks: { onMetadataWriteError() {} },
    }).runSafe({
      workflow: build(),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(second.error).toBeTruthy();
    expect((await batches(storage, workflowId)).chunks).toEqual([]);
  });

  it("resets a partial model attempt after a worker crashes before activity completion", async () => {
    let workerAStalled = false;
    const releaseA = deferred();
    const provider = (worker: "A" | "B"): LLMProvider => ({
      chat: async () => ({ content: "unused", finishReason: "stop" }),
      chatStream: async function* () {
        if (worker === "A") {
          yield { delta: "partial-".repeat(700) };
          await Promise.resolve();
          workerAStalled = true;
          await releaseA.promise;
          yield { delta: "stale", finishReason: "stop" };
          return;
        }
        yield { delta: "complete", finishReason: "stop" };
      },
    });

    const recovered = await crashAndRecover({
      workflowId: "streaming-attempt-crash",
      input: { task: "answer" },
      build: (worker) =>
        agentAction({
          name: "streaming-attempt-crash-agent",
          llm: provider(worker),
          runMetadata: protocolMetadata,
        }),
      stalled: () => workerAStalled,
      release: releaseA.resolve,
    });
    expect(recovered.result.answer).toBe("complete");
    const persisted = await batches(recovered.storage, "streaming-attempt-crash");
    expect(persisted.events.filter((event) => event.type === "stream.reset")).toHaveLength(2);
    expect(reconstructDurableAgentText(persisted.events)).toBe("complete");
  });

  it("resets partial token text before an in-process model retry", async () => {
    let calls = 0;
    const llm: LLMProvider = {
      chat: async () => ({ content: "unused", finishReason: "stop" }),
      chatStream: async function* () {
        calls += 1;
        if (calls === 1) {
          yield { delta: "partial" };
          throw new LLMHttpError({ status: 503, provider: "test", body: "busy" });
        }
        yield { delta: "complete", finishReason: "stop" };
      },
    };
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "streaming-model-retry";
    await storage.createWorkflow({
      workflowId,
      workflowName: "streaming-model-retry-agent",
      input: { task: "answer" },
      runSource: "agent",
      metadata: protocolMetadata,
    });
    const result = await createWorkflowRunner({ storage }).run({
      workflow: agentAction({
        name: "streaming-model-retry-agent",
        llm,
        llmRetry: { baseDelayMs: 0 },
      }),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(result.answer).toBe("complete");
    const persisted = await batches(storage, workflowId);
    expect(persisted.events.filter((event) => event.type === "stream.reset")).toHaveLength(2);
    expect(reconstructDurableAgentText(persisted.events)).toBe("complete");
  });

  it("observer failure overrides approval suspension when the failure latch cannot persist", async () => {
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "approval-stream-and-latch-failure";
    await storage.createWorkflow({
      workflowId,
      workflowName: "approval-stream-and-latch-failure-agent",
      input: { task: "ship it" },
      runSource: "agent",
      metadata: protocolMetadata,
    });
    const deploy = tool({
      name: "deploy",
      description: "deploy",
      parameters: z.object({ env: z.string() }),
      requireApproval: true,
      execute: async () => "deployed",
    });
    const append = storage.appendStreamChunk.bind(storage);
    const setMetadata = storage.setWorkflowMetadata.bind(storage);
    storage.appendStreamChunk = async (params: AppendStreamChunkParams) => {
      if (params.streamId === WORKER_AGENT_EVENTS_STREAM) {
        const events = (params.payload as DurableAgentEventBatch).events as Array<{
          type?: string;
        }>;
        if (events.some((event) => event.type === "approval.requested")) {
          throw new Error("stream unavailable during suspension");
        }
      }
      return append(params);
    };
    storage.setWorkflowMetadata = async (params) => {
      if (AGENT_STREAM_STATE_METADATA_KEY in params.patch) throw new Error("latch unavailable");
      return setMetadata(params);
    };
    const build = () =>
      agentAction({
        name: "approval-stream-and-latch-failure-agent",
        llm: actThenAnswer(),
        tools: { deploy },
      });
    const first = await createWorkflowRunner({
      storage,
      executorId: "worker-a",
      hooks: { onMetadataWriteError() {} },
    }).runSafe({
      workflow: build(),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(first.error).toBeTruthy();
    expect(await storage.loadWorkflow(workflowId)).toMatchObject({ status: "failed" });
    expect((await storage.loadWorkflow(workflowId))?.metadata).not.toHaveProperty(
      AGENT_STREAM_STATE_METADATA_KEY,
    );

    storage.appendStreamChunk = append;
    storage.setWorkflowMetadata = setMetadata;
    const second = await createWorkflowRunner({ storage, executorId: "worker-b" }).runSafe({
      workflow: build(),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    expect(second.error).toBeTruthy();
    expect((await batches(storage, workflowId)).chunks).toEqual([]);
  });

  it("replaces one oversized event instead of storing its content", async () => {
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "oversized-agent-event";
    await storage.createWorkflow({
      workflowId,
      workflowName: "oversized-agent",
      input: { task: "x".repeat(100_000) },
      runSource: "agent",
      metadata: protocolMetadata,
    });
    await createWorkflowRunner({ storage }).run({
      workflow: agentAction({
        name: "oversized-agent",
        llm: reactiveLLM(() => ({ content: "ok", finishReason: "stop" })),
      }),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    const persisted = await batches(storage, workflowId);
    expect(persisted.events[0]).toMatchObject({
      type: "stream.event_truncated",
      originalType: "turn.start",
      maxBytes: 65_536,
    });
    expect(JSON.stringify(persisted.events)).not.toContain("x".repeat(1_000));
  });

  it("records one explicit marker when the per-run byte budget is exhausted", async () => {
    const storage = new InMemoryWorkflowStorage();
    const workflowId = "capped-agent-events";
    await storage.createWorkflow({
      workflowId,
      workflowName: "capped-agent",
      input: { task: "hello" },
      runSource: "agent",
      metadata: protocolMetadata,
    });
    await storage.appendStreamChunk({
      workflowId,
      streamId: WORKER_AGENT_EVENTS_STREAM,
      appendedBy: "external",
      payload: {
        protocol: 1,
        events: [{ type: "seed" }],
        bytes: 4 * 1_048_576 - 512,
      } satisfies DurableAgentEventBatch,
    });
    await createWorkflowRunner({ storage }).run({
      workflow: agentAction({
        name: "capped-agent",
        llm: reactiveLLM(() => ({ content: "ok", finishReason: "stop" })),
      }),
      workflowId,
      input: undefined,
      useStoredInput: true,
    });
    const persisted = await batches(storage, workflowId);
    expect(persisted.events).toHaveLength(2);
    expect(persisted.events[1]).toMatchObject({
      type: "stream.truncated",
      reason: "max_bytes",
      maxBytes: 4 * 1_048_576,
    });
  });
});
