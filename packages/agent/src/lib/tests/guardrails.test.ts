import { describe, expect, it } from "bun:test";
import { InMemoryWorkflowStorage, createWorkflowRunner } from "@promin/workflow";
import { agentAction, type AgentGuardrailsConfig, type AgentResult } from "../agent-action.ts";
import type { LLMProvider, LLMResponse, LLMStreamChunk } from "../llm-provider.ts";
import type { Message } from "../message.ts";
import { SessionEventBus, type SessionEvent } from "../session-logger.ts";

function runner(storage = new InMemoryWorkflowStorage()) {
  return createWorkflowRunner({ storage });
}

async function run(
  action: ReturnType<typeof agentAction>,
  workflowId = `guardrail-${Math.random().toString(36).slice(2)}`,
): Promise<AgentResult> {
  return runner().run({ workflow: action, workflowId, input: { task: "private task" } });
}

function response(content: string): LLMResponse {
  return { content, finishReason: "stop" };
}

describe("agentAction guardrails", () => {
  it("runs async input guardrails after beforeLLM processors", async () => {
    let providerMessages: Message[] = [];
    const llm: LLMProvider = {
      chat: async ({ messages }) => {
        providerMessages = messages;
        return response("ok");
      },
    };
    const guardrails: AgentGuardrailsConfig = {
      input: [
        {
          id: "input-policy",
          stage: "input",
          evaluate: async (messages) => {
            expect(messages.at(-1)).toEqual({ role: "system", content: "processor" });
            return {
              action: "transform",
              value: [...messages, { role: "system", content: "guardrail" }],
              reason: "context_added",
            };
          },
        },
      ],
    };

    const result = await run(
      agentAction({
        name: "input-transform",
        llm,
        processors: {
          beforeLLM: (messages) => [...messages, { role: "system", content: "processor" }],
        },
        guardrails,
      }),
    );

    expect(result.answer).toBe("ok");
    expect(providerMessages.slice(-2)).toEqual([
      { role: "system", content: "processor" },
      { role: "system", content: "guardrail" },
    ]);
  });

  it("blocks input before the provider and emits a content-free event", async () => {
    let providerCalls = 0;
    const bus = new SessionEventBus();
    const events: SessionEvent[] = [];
    bus.subscribe((event) => events.push(event));

    const result = await runner().runSafe({
      workflow: agentAction({
        name: "input-block",
        llm: {
          chat: async () => {
            providerCalls += 1;
            return response("must not run");
          },
        },
        guardrails: {
          input: [
            {
              id: "deny-input",
              stage: "input",
              evaluate: () => ({
                action: "block",
                reason: "input_policy_denied",
                metadata: { category: "policy", unsafe: { raw: "private task" } },
              }),
            },
          ],
        },
        bus,
      }),
      workflowId: "input-block",
      input: { task: "private task" },
    });

    expect(result.error).toBeTruthy();
    expect(providerCalls).toBe(0);
    const checked = events.find((event) => event.type === "guardrail.checked");
    expect(checked).toMatchObject({
      type: "guardrail.checked",
      turn: 0,
      step: 0,
      guardrailId: "deny-input",
      stage: "input",
      action: "block",
      reason: "input_policy_denied",
      metadata: { category: "policy" },
    });
    expect(JSON.stringify(checked)).not.toContain("private task");
  });

  it("transforms stream deltas before callbacks and token events", async () => {
    const callbackDeltas: string[] = [];
    const eventDeltas: string[] = [];
    const bus = new SessionEventBus();
    bus.subscribe((event) => {
      if (event.type === "token.delta") eventDeltas.push(event.delta);
    });
    const llm: LLMProvider = {
      chat: async () => response("fallback"),
      chatStream: async function* (): AsyncIterable<LLMStreamChunk> {
        yield { delta: "hello " };
        yield { delta: "world", finishReason: "stop" };
      },
    };

    const result = await run(
      agentAction({
        name: "stream-transform",
        llm,
        bus,
        onChunk: (delta) => callbackDeltas.push(delta),
        guardrails: {
          stream: [
            {
              id: "uppercase",
              stage: "stream",
              evaluate: (delta) => ({ action: "transform", value: delta.toUpperCase() }),
            },
          ],
        },
      }),
    );

    expect(result.answer).toBe("HELLO WORLD");
    expect(callbackDeltas).toEqual(["HELLO ", "WORLD"]);
    expect(eventDeltas).toEqual(callbackDeltas);
  });

  it("never exposes a stream chunk that trips a guardrail", async () => {
    const callbackDeltas: string[] = [];
    const events: SessionEvent[] = [];
    const bus = new SessionEventBus();
    bus.subscribe((event) => events.push(event));
    const llm: LLMProvider = {
      chat: async () => response("fallback"),
      chatStream: async function* (): AsyncIterable<LLMStreamChunk> {
        yield { delta: "safe" };
        yield { delta: "SECRET" };
        yield { delta: "after" };
      },
    };

    const result = await runner().runSafe({
      workflow: agentAction({
        name: "stream-block",
        llm,
        bus,
        onChunk: (delta) => callbackDeltas.push(delta),
        guardrails: {
          stream: [
            {
              id: "secret-filter",
              stage: "stream",
              evaluate: (delta) =>
                delta === "SECRET"
                  ? { action: "block", reason: "secret_detected" }
                  : { action: "allow" },
            },
          ],
        },
      }),
      workflowId: "stream-block",
      input: { task: "go" },
    });

    expect(result.error).toBeTruthy();
    expect(callbackDeltas).toEqual(["safe"]);
    expect(
      events.filter((event) => event.type === "token.delta").map((event) => event.delta),
    ).toEqual(["safe"]);
    expect(JSON.stringify(events)).not.toContain("SECRET");
    expect(events).toContainEqual(
      expect.objectContaining({
        type: "guardrail.checked",
        action: "block",
        guardrailId: "secret-filter",
      }),
    );
  });

  it("runs output guardrails after afterLLM processors and can block the result", async () => {
    const transformed = await run(
      agentAction({
        name: "output-transform",
        llm: { chat: async () => response("raw") },
        processors: {
          afterLLM: (value) => ({ ...value, content: `${value.content}-processed` }),
        },
        guardrails: {
          output: [
            {
              id: "output-policy",
              stage: "output",
              evaluate: async (value) => ({
                action: "transform",
                value: { ...value, content: `${value.content}-guarded` },
              }),
            },
          ],
        },
      }),
    );
    expect(transformed.answer).toBe("raw-processed-guarded");

    const blocked = await runner().runSafe({
      workflow: agentAction({
        name: "output-block",
        llm: { chat: async () => response("private output") },
        guardrails: {
          output: [
            {
              id: "deny-output",
              stage: "output",
              evaluate: () => ({ action: "block", reason: "output_policy_denied" }),
            },
          ],
        },
      }),
      workflowId: "output-block",
      input: { task: "go" },
    });
    expect(blocked.error).toBeTruthy();
    expect(String(blocked.error)).not.toContain("private output");
  });

  it("buffers streamed text until an output transform approves the final response", async () => {
    const callbackDeltas: string[] = [];
    const eventDeltas: string[] = [];
    const bus = new SessionEventBus();
    bus.subscribe((event) => {
      if (event.type === "token.delta") eventDeltas.push(event.delta);
    });
    const result = await run(
      agentAction({
        name: "output-stream-transform",
        llm: {
          chat: async () => response("fallback"),
          chatStream: async function* () {
            yield { delta: "private " };
            yield { delta: "answer", finishReason: "stop" as const };
          },
        },
        bus,
        onChunk: (delta) => callbackDeltas.push(delta),
        guardrails: {
          output: [
            {
              id: "replace-output",
              stage: "output",
              evaluate: (value) => ({
                action: "transform",
                value: { ...value, content: "approved answer" },
              }),
            },
          ],
        },
      }),
    );

    expect(result.answer).toBe("approved answer");
    expect(callbackDeltas).toEqual(["approved answer"]);
    expect(eventDeltas).toEqual(callbackDeltas);
  });

  it("does not expose any streamed text when an output guardrail blocks", async () => {
    const callbackDeltas: string[] = [];
    const thinkingDeltas: string[] = [];
    const events: SessionEvent[] = [];
    const bus = new SessionEventBus();
    bus.subscribe((event) => events.push(event));
    const result = await runner().runSafe({
      workflow: agentAction({
        name: "output-stream-block",
        llm: {
          chat: async () => response("fallback"),
          chatStream: async function* () {
            yield { delta: "", thinkingDelta: "private reasoning" };
            yield {
              delta: "private output",
              thinkingBlocks: [{ thinking: "private reasoning", signature: "sig" }],
              finishReason: "stop" as const,
            };
          },
        },
        bus,
        onChunk: (delta) => callbackDeltas.push(delta),
        onThinking: (delta) => thinkingDeltas.push(delta),
        guardrails: {
          output: [
            {
              id: "deny-output",
              stage: "output",
              evaluate: () => ({ action: "block", reason: "output_policy_denied" }),
            },
          ],
        },
      }),
      workflowId: "output-stream-block",
      input: { task: "go" },
    });

    expect(result.error).toBeTruthy();
    expect(callbackDeltas).toEqual([]);
    expect(thinkingDeltas).toEqual([]);
    expect(events.filter((event) => event.type === "token.delta")).toEqual([]);
    expect(JSON.stringify(events)).not.toContain("private output");
    expect(JSON.stringify(events)).not.toContain("private reasoning");
  });

  it("emits only final approved thinking when an output guardrail transforms it", async () => {
    const thinkingDeltas: string[] = [];
    await run(
      agentAction({
        name: "output-thinking-transform",
        llm: {
          chat: async () => response("fallback"),
          chatStream: async function* () {
            yield { delta: "", thinkingDelta: "private reasoning" };
            yield {
              delta: "answer",
              thinkingBlocks: [{ thinking: "private reasoning", signature: "sig" }],
              finishReason: "stop" as const,
            };
          },
        },
        onChunk: () => {},
        onThinking: (delta) => thinkingDeltas.push(delta),
        guardrails: {
          output: [
            {
              id: "redact-thinking",
              stage: "output",
              evaluate: (value) => ({
                action: "transform",
                value: {
                  ...value,
                  thinkingBlocks: [{ thinking: "[approved reasoning]", signature: "sig" }],
                },
              }),
            },
          ],
        },
      }),
    );

    expect(thinkingDeltas).toEqual(["[approved reasoning]"]);
  });

  it("applies output guardrails to partial text when a stream is aborted", async () => {
    const controller = new AbortController();
    let started!: () => void;
    const firstChunk = new Promise<void>((resolve) => (started = resolve));
    const callbackDeltas: string[] = [];
    const workflowRunner = runner();
    const pending = workflowRunner.run({
      workflow: agentAction({
        name: "output-stream-abort",
        signal: controller.signal,
        llm: {
          chat: async () => response("fallback"),
          chatStream: async function* () {
            yield { delta: "private partial" };
            started();
            await new Promise<void>((_, reject) =>
              controller.signal.addEventListener("abort", () => {
                const error = new Error("aborted");
                error.name = "AbortError";
                reject(error);
              }),
            );
          },
        },
        onChunk: (delta) => callbackDeltas.push(delta),
        guardrails: {
          output: [
            {
              id: "abort-redaction",
              stage: "output",
              evaluate: (value) => ({
                action: "transform",
                value: { ...value, content: "[redacted partial]" },
              }),
            },
          ],
        },
      }),
      workflowId: "output-stream-abort",
      input: { task: "go" },
    });
    await firstChunk;
    controller.abort();
    const result = await pending;

    expect(result.finishReason).toBe("cancelled");
    expect(result.answer).toBe("[redacted partial]");
    expect(callbackDeltas).toEqual(["[redacted partial]"]);
  });

  it("journals decisions once and rebuilds guardrail trace spans on replay", async () => {
    let checks = 0;
    const storage = new InMemoryWorkflowStorage();
    const workflowRunner = runner(storage);
    const bus = new SessionEventBus();
    const events: SessionEvent[] = [];
    bus.subscribe((event) => events.push(event));
    const workflow = agentAction({
      name: "guardrail-replay",
      llm: { chat: async () => response("answer") },
      bus,
      guardrails: {
        input: [
          {
            id: "input-audit",
            stage: "input",
            recordAllows: true,
            evaluate: () => {
              checks += 1;
              return { action: "allow", metadata: { classifier: "local" } };
            },
          },
        ],
        output: [
          {
            id: "output-transform",
            stage: "output",
            evaluate: (value) => {
              checks += 1;
              return {
                action: "transform",
                value: { ...value, content: "safe answer" },
                reason: "normalized",
              };
            },
          },
        ],
      },
    });
    const params = {
      workflow,
      workflowId: "guardrail-replay",
      input: { task: "go" },
    } as const;

    const first = await workflowRunner.run(params);
    const eventCount = events.length;
    const replay = await workflowRunner.run(params);

    expect(first.answer).toBe("safe answer");
    expect(replay.answer).toBe("safe answer");
    expect(checks).toBe(2);
    expect(events).toHaveLength(eventCount);
    expect(first.trace?.spans.filter((span) => span.kind === "guardrail")).toEqual([
      expect.objectContaining({
        kind: "guardrail",
        guardrailId: "input-audit",
        stage: "input",
        action: "allow",
        metadata: { classifier: "local" },
      }),
      expect.objectContaining({
        kind: "guardrail",
        guardrailId: "output-transform",
        stage: "output",
        action: "transform",
        reason: "normalized",
      }),
    ]);
    expect(replay.trace).toEqual(first.trace);
  });
});
