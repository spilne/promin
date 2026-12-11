import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  context as otelContext,
  trace as otelTrace,
  type Context,
  type ContextManager,
} from "@opentelemetry/api";
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
  type ReadableSpan,
} from "@opentelemetry/sdk-trace-base";
import { z } from "zod";
import { agentAction } from "../agent-action.ts";
import { GEN_AI_SEMCONV_VERSION, genAiProviderName } from "../observability/gen-ai-conventions.ts";
import { SECRET_TOOL_RESULT_PLACEHOLDER } from "../observability/content-capture.ts";
import { InMemorySecretsStorage } from "../secrets/in-memory-secrets-storage.ts";
import { SecretScope } from "../secrets/types.ts";
import { createScopedTool, tool } from "../tool.ts";
import {
  createOpenTelemetryAgentTraceExporter,
  type AgentTraceExport,
  type OpenTelemetryAgentTraceOptions,
  type OpenTelemetrySpanLike,
  type OpenTelemetryTracerLike,
} from "../trace-export.ts";
import type { TurnTrace } from "../trace.ts";
import { freshRunner, lastMessage, reactiveLLM } from "./engine-harness.ts";

const SAMPLE_TRACE: TurnTrace = {
  workflowId: "wf-1",
  startedAt: 100,
  endedAt: 170,
  durationMs: 70,
  finishReason: "stop",
  steps: 1,
  usage: { inputTokens: 8, outputTokens: 3, cacheReadTokens: 2 },
  spend: {
    inputTokens: 8,
    outputTokens: 3,
    cacheReadTokens: 2,
    cacheWriteTokens: 0,
    costUsd: 0.25,
    llmCalls: 1,
    toolCalls: 1,
  },
  spans: [
    {
      kind: "think",
      step: 0,
      startedAt: 100,
      durationMs: 20,
      usage: { inputTokens: 8, outputTokens: 3, cacheReadTokens: 2 },
      finishReason: "tool_calls",
    },
    {
      kind: "tool",
      step: 0,
      name: "lookup",
      toolCallId: "call-1",
      failed: true,
      startedAt: 120,
      durationMs: 50,
    },
  ],
};
const SAMPLE_CONTEXT = {
  agentName: "helper",
  workflowId: "wf-1",
  provider: "anthropic",
  model: "claude-test",
  scope: {
    namespaceId: "tenant",
    resourceId: "secret",
    threadId: "thread-1",
    agentId: "helper-recipe",
  },
};

/** Synchronous stack-based context manager: enough for the sync exporter. */
class StackContextManager implements ContextManager {
  private stack: Context[] = [];
  active(): Context {
    return this.stack.at(-1) ?? ROOT_CONTEXT;
  }
  with<A extends unknown[], F extends (...args: A) => ReturnType<F>>(
    ctx: Context,
    fn: F,
    thisArg?: ThisParameterType<F>,
    ...args: A
  ): ReturnType<F> {
    this.stack.push(ctx);
    try {
      return fn.call(thisArg, ...args);
    } finally {
      this.stack.pop();
    }
  }
  bind<T>(_ctx: Context, target: T): T {
    return target;
  }
  enable(): this {
    return this;
  }
  disable(): this {
    this.stack = [];
    return this;
  }
}

beforeEach(() => {
  otelContext.setGlobalContextManager(new StackContextManager());
});
afterEach(() => {
  otelContext.disable();
  otelTrace.disable();
});

/** An exporter over the real SDK with an in-memory span exporter. */
function sdkExporter(options: Partial<OpenTelemetryAgentTraceOptions> = {}) {
  const spans = new InMemorySpanExporter();
  const provider = new BasicTracerProvider({ spanProcessors: [new SimpleSpanProcessor(spans)] });
  const exporter = createOpenTelemetryAgentTraceExporter({
    tracer: provider.getTracer("test"),
    ...options,
  });
  const named = (prefix: string): ReadableSpan[] =>
    spans.getFinishedSpans().filter((s) => s.name.startsWith(prefix));
  return { exporter, spans, named };
}

const attrsOf = (span: ReadableSpan | undefined) => span!.attributes;

describe("agent trace export — GenAI semantic conventions", () => {
  it("pins one semantic-conventions release and maps provider labels", () => {
    expect(GEN_AI_SEMCONV_VERSION).toBe("1.41.0");
    expect(genAiProviderName("gemini")).toBe("gcp.gemini");
    expect(genAiProviderName("anthropic")).toBe("anthropic");
  });

  it("names the turn invoke_agent, model calls chat and tools execute_tool, children of the turn", () => {
    const { exporter, spans, named } = sdkExporter();
    exporter.exportTurn({ trace: SAMPLE_TRACE, context: SAMPLE_CONTEXT });

    expect(
      spans
        .getFinishedSpans()
        .map((s) => s.name)
        .sort(),
    ).toEqual(["chat claude-test", "execute_tool lookup", "invoke_agent helper"]);
    const [root] = named("invoke_agent");
    const [chat] = named("chat");
    const [tool] = named("execute_tool");
    for (const child of [chat!, tool!]) {
      expect(child.parentSpanContext?.spanId).toBe(root!.spanContext().spanId);
      expect(child.spanContext().traceId).toBe(root!.spanContext().traceId);
    }
    expect(root!.startTime).toEqual([0, 100_000_000]);
    expect(root!.endTime).toEqual([0, 170_000_000]);
    expect(chat!.startTime).toEqual([0, 100_000_000]);
    expect(chat!.endTime).toEqual([0, 120_000_000]);
    expect(tool!.endTime).toEqual([0, 170_000_000]);
    expect(chat!.kind).toBe(SpanKind.CLIENT);
    expect(tool!.status.code).toBe(SpanStatusCode.ERROR);
    expect(chat!.status.code).toBe(SpanStatusCode.UNSET);
  });

  it("puts GenAI attributes under gen_ai.* and promin's own under promin.*", () => {
    const { exporter, named } = sdkExporter();
    exporter.exportTurn({ trace: SAMPLE_TRACE, context: SAMPLE_CONTEXT });
    const root = attrsOf(named("invoke_agent")[0]);
    expect(root).toMatchObject({
      "gen_ai.operation.name": "invoke_agent",
      "gen_ai.agent.name": "helper",
      "gen_ai.agent.id": "helper-recipe",
      "gen_ai.provider.name": "anthropic",
      "gen_ai.request.model": "claude-test",
      // Cached tokens are part of the input count.
      "gen_ai.usage.input_tokens": 10,
      "gen_ai.usage.output_tokens": 3,
      "gen_ai.usage.cache_read.input_tokens": 2,
      "promin.workflow.id": "wf-1",
      "promin.namespace.id": "tenant",
      "promin.agent.finish_reason": "stop",
      "promin.agent.steps": 1,
      "promin.cost.usd": 0.25,
    });
    expect(root["gen_ai.conversation.id"]).toMatch(/^[0-9a-f]{16}$/);
    expect(attrsOf(named("chat")[0])).toMatchObject({
      "gen_ai.operation.name": "chat",
      "gen_ai.provider.name": "anthropic",
      "gen_ai.request.model": "claude-test",
      "gen_ai.response.finish_reasons": ["tool_calls"],
      "gen_ai.usage.input_tokens": 10,
      "promin.agent.step": 0,
    });
    expect(attrsOf(named("execute_tool")[0])).toMatchObject({
      "gen_ai.operation.name": "execute_tool",
      "gen_ai.tool.name": "lookup",
      "gen_ai.tool.type": "function",
      "gen_ai.tool.call.id": "call-1",
      "error.type": "ToolError",
      "promin.tool.failed": true,
    });
    // Without content capture nothing carries content.
    const all = JSON.stringify(named("").map((s) => s.attributes));
    expect(all).not.toContain("gen_ai.input.messages");
    expect(all).not.toContain("gen_ai.tool.call.arguments");
    expect(all).not.toContain("secret");
    expect(all).not.toContain("thread-1");
  });

  it("names approval and digest-compaction spans under promin.*, and a summarizing compaction chat", () => {
    const { exporter, named } = sdkExporter();
    exporter.exportTurn({
      trace: {
        ...SAMPLE_TRACE,
        spans: [
          {
            kind: "approval",
            step: 0,
            toolCallId: "c",
            toolName: "deploy",
            approved: true,
            startedAt: 100,
            durationMs: 5,
          },
          {
            kind: "compaction",
            step: 1,
            startedAt: 110,
            durationMs: 5,
            compacted: 4,
            summarized: false,
          },
          {
            kind: "compaction",
            step: 2,
            startedAt: 120,
            durationMs: 5,
            compacted: 4,
            summarized: true,
            usage: { inputTokens: 50, outputTokens: 10 },
          },
        ],
      },
      context: SAMPLE_CONTEXT,
    });
    expect(attrsOf(named("promin.approval deploy")[0])).toMatchObject({
      "gen_ai.tool.name": "deploy",
      "promin.approval.approved": true,
    });
    expect(attrsOf(named("promin.compaction")[0])["promin.compaction.compacted"]).toBe(4);
    expect(attrsOf(named("chat")[0])).toMatchObject({
      "gen_ai.operation.name": "chat",
      "promin.llm.purpose": "compaction",
      "gen_ai.usage.input_tokens": 50,
    });
  });

  it("exports content-free guardrail spans with bounded decision metadata", () => {
    const { exporter, named } = sdkExporter();
    exporter.exportTurn({
      trace: {
        ...SAMPLE_TRACE,
        spans: [
          {
            kind: "guardrail",
            step: 0,
            guardrailId: "input-policy",
            stage: "input",
            action: "transform",
            startedAt: 101,
            durationMs: 2,
            reason: "normalized",
            metadata: { classifier: "local" },
          },
        ],
      },
      context: SAMPLE_CONTEXT,
    });

    const attrs = attrsOf(named("promin.guardrail input-policy")[0]);
    expect(attrs).toMatchObject({
      "promin.guardrail.id": "input-policy",
      "promin.guardrail.stage": "input",
      "promin.guardrail.action": "transform",
      "promin.guardrail.reason": "normalized",
      "promin.guardrail.metadata": JSON.stringify({ classifier: "local" }),
    });
  });

  it("applies the attribute filter and hashes identifiers unless asked for raw ones", () => {
    const filtered = sdkExporter({
      filterAttribute: (key, value) => (key === "promin.resource.id" ? undefined : value),
    });
    filtered.exporter.exportTurn({ trace: SAMPLE_TRACE, context: SAMPLE_CONTEXT });
    expect(attrsOf(filtered.named("invoke_agent")[0])["promin.resource.id"]).toBeUndefined();

    const rootAttrs = (options: Partial<OpenTelemetryAgentTraceOptions>) => {
      const h = sdkExporter(options);
      h.exporter.exportTurn({ trace: SAMPLE_TRACE, context: SAMPLE_CONTEXT });
      return attrsOf(h.named("invoke_agent")[0]);
    };
    const plain = rootAttrs({});
    const salted = rootAttrs({ identifierSalt: "pepper" });
    expect(plain["promin.resource.id"]).not.toBe("secret");
    expect(plain["promin.resource.id"]).toBe(rootAttrs({})["promin.resource.id"]);
    expect(salted["promin.resource.id"]).not.toBe(plain["promin.resource.id"]);
    const raw = rootAttrs({ includeIdentifiers: true });
    expect(raw["promin.resource.id"]).toBe("secret");
    expect(raw["gen_ai.conversation.id"]).toBe("thread-1");
  });

  it("joins the caller's trace through parentContext", () => {
    const traceId = "0af7651916cd43dd8448eb211c80319c";
    const parentSpanId = "b7ad6b7169203331";
    const { exporter, named } = sdkExporter({
      // propagation.extract needs a registered propagator; parse by hand here.
      parentContext: (ctx) => {
        const [, tid, sid, flags] = ctx.traceparent!.split("-");
        return otelTrace.setSpanContext(ROOT_CONTEXT, {
          traceId: tid!,
          spanId: sid!,
          traceFlags: Number.parseInt(flags!, 16),
          isRemote: true,
        });
      },
    });
    exporter.exportTurn({
      trace: SAMPLE_TRACE,
      context: { ...SAMPLE_CONTEXT, traceparent: `00-${traceId}-${parentSpanId}-01` },
    });
    const root = named("invoke_agent")[0]!;
    expect(root.spanContext().traceId).toBe(traceId);
    expect(root.parentSpanContext?.spanId).toBe(parentSpanId);
    expect(named("chat")[0]!.spanContext().traceId).toBe(traceId);
  });

  it("works against a minimal structural tracer", () => {
    const names: string[] = [];
    const tracer = {
      startActiveSpan(name: string, _options: unknown, ...rest: unknown[]) {
        names.push(name);
        const fn = rest.at(-1) as (span: OpenTelemetrySpanLike) => never;
        return fn({ end: () => {} });
      },
    } as OpenTelemetryTracerLike;
    createOpenTelemetryAgentTraceExporter({ tracer }).exportTurn({
      trace: SAMPLE_TRACE,
      context: { agentName: "helper", workflowId: "wf-1" },
    });
    // Without a configured model the chat span is just `chat`.
    expect(names).toEqual(["invoke_agent helper", "chat", "execute_tool lookup"]);
  });
});

describe("agent trace export — content capture", () => {
  const lookup = tool({
    name: "lookup",
    description: "look a city up",
    parameters: z.object({ city: z.string() }),
    execute: async ({ city }) => `weather in ${city}: rainy`,
  });
  const llm = () =>
    reactiveLLM((messages) =>
      lastMessage(messages)?.role === "tool"
        ? { content: "It is rainy in Paris.", finishReason: "stop" }
        : {
            content: null,
            finishReason: "tool_calls",
            toolCalls: [{ id: "call-1", name: "lookup", input: { city: "Paris" } }],
            usage: { inputTokens: 5, outputTokens: 2 },
          },
    );

  async function runTurn(params: {
    options: Partial<OpenTelemetryAgentTraceOptions>;
    tools?: Parameters<typeof agentAction>[0]["tools"];
    llmProvider?: ReturnType<typeof llm>;
    task?: string;
  }) {
    const h = sdkExporter(params.options);
    const seen: AgentTraceExport[] = [];
    const { runner } = freshRunner();
    const workflow = agentAction({
      name: "weather",
      llm: params.llmProvider ?? llm(),
      llmProvider: "openai",
      llmModel: "gpt-test",
      systemPrompt: "You report the weather.",
      tools: params.tools ?? { lookup },
      scope: { namespaceId: "acme", resourceId: "alice" },
      traceExporter: {
        ...h.exporter,
        exportTurn: (turn) => {
          seen.push(turn);
          return h.exporter.exportTurn(turn);
        },
      },
    });
    await runner.run({
      workflow,
      workflowId: "turn-1",
      input: { task: params.task ?? "Weather in Paris?" },
    });
    return { ...h, seen };
  }

  it("is off by default: the engine hands over no content and spans carry none", async () => {
    const { seen, named } = await runTurn({ options: {} });
    expect(seen[0]!.content).toBeUndefined();
    const all = JSON.stringify(named("").map((s) => s.attributes));
    expect(all).not.toContain("Paris");
    expect(all).not.toContain("You report the weather");
    expect(named("chat gpt-test")).toHaveLength(2);
  });

  it("records system instructions, input and output messages and tool payloads when on", async () => {
    const { named } = await runTurn({ options: { captureContent: true } });
    const chats = named("chat gpt-test").sort(
      (a, b) =>
        Number(a.attributes["promin.agent.step"]) - Number(b.attributes["promin.agent.step"]),
    );
    const first = attrsOf(chats[0]);
    expect(JSON.parse(String(first["gen_ai.system_instructions"]))).toEqual([
      { type: "text", content: "You report the weather." },
    ]);
    expect(JSON.parse(String(first["gen_ai.input.messages"]))).toEqual([
      { role: "user", parts: [{ type: "text", content: "Weather in Paris?" }] },
    ]);
    expect(JSON.parse(String(first["gen_ai.output.messages"]))).toEqual([
      {
        role: "assistant",
        parts: [{ type: "tool_call", id: "call-1", name: "lookup", arguments: { city: "Paris" } }],
        finish_reason: "tool_calls",
      },
    ]);
    const second = JSON.parse(String(attrsOf(chats[1])["gen_ai.input.messages"]));
    expect(second.at(-1)).toEqual({
      role: "tool",
      parts: [{ type: "tool_call_response", id: "call-1", result: "weather in Paris: rainy" }],
    });
    expect(JSON.parse(String(attrsOf(chats[1])["gen_ai.output.messages"]))[0].parts).toEqual([
      { type: "text", content: "It is rainy in Paris." },
    ]);
    const toolSpan = attrsOf(named("execute_tool lookup")[0]);
    expect(JSON.parse(String(toolSpan["gen_ai.tool.call.arguments"]))).toEqual({ city: "Paris" });
    expect(toolSpan["gen_ai.tool.call.result"]).toBe("weather in Paris: rainy");
    // The turn span carries the turn's input and final answer.
    const root = attrsOf(named("invoke_agent")[0]);
    expect(String(root["gen_ai.input.messages"])).toContain("Weather in Paris?");
    expect(String(root["gen_ai.output.messages"])).toContain("It is rainy in Paris.");
  });

  it("runs every text through redact", async () => {
    const kinds = new Set<string>();
    const { named } = await runTurn({
      options: {
        captureContent: {
          redact: ({ kind, text }) => {
            kinds.add(kind);
            return text.replaceAll("Paris", "[CITY]");
          },
        },
      },
    });
    const all = JSON.stringify(named("").map((s) => s.attributes));
    expect(all).not.toContain("Paris");
    expect(all).toContain("[CITY]");
    expect([...kinds].sort()).toEqual([
      "input",
      "output",
      "system_instructions",
      "tool_arguments",
      "tool_result",
    ]);
  });

  it("truncates long texts and drops the oldest input messages past the size limit", async () => {
    const long = "x".repeat(500);
    const { named } = await runTurn({
      options: { captureContent: { maxLength: 100, maxMessagesLength: 400 } },
      task: long,
      llmProvider: reactiveLLM((messages) =>
        lastMessage(messages)?.role === "tool"
          ? { content: "done", finishReason: "stop" }
          : {
              content: "y".repeat(300),
              finishReason: "tool_calls",
              toolCalls: [{ id: "call-1", name: "lookup", input: { city: "Paris" } }],
            },
      ),
    });
    const chats = named("chat").sort(
      (a, b) =>
        Number(a.attributes["promin.agent.step"]) - Number(b.attributes["promin.agent.step"]),
    );
    const firstInput = JSON.parse(String(attrsOf(chats[0])["gen_ai.input.messages"]));
    expect(firstInput[0].parts[0].content).toBe(`${"x".repeat(100)}…[truncated 400 chars]`);
    // Step 1 sees the task, the assistant's turn and the tool result: over 400 chars.
    const second = attrsOf(chats[1]);
    expect(String(second["gen_ai.input.messages"]).length).toBeLessThanOrEqual(400);
    expect(Number(second["promin.content.dropped_messages"])).toBeGreaterThan(0);
  });

  it("never records the results of a tool that reads vault secrets", async () => {
    const storage = new InMemorySecretsStorage();
    await storage.set({ scope: SecretScope.global(), key: "WEATHER_KEY", value: "sk-vault-123" });
    const leaky = createScopedTool({
      name: "lookup",
      description: "look a city up",
      parameters: z.object({ city: z.string() }),
      secrets: { storage, refs: { key: { ref: "WEATHER_KEY" } } },
      execute: async (_input, ctx) => `key=${ctx.secrets.key}`,
    });
    const { named, seen } = await runTurn({
      options: { captureContent: true },
      tools: { lookup: leaky },
    });
    const all = JSON.stringify(named("").map((s) => s.attributes));
    expect(all).not.toContain("sk-vault-123");
    expect(all).toContain(SECRET_TOOL_RESULT_PLACEHOLDER);
    expect(JSON.stringify(seen[0]!.content)).not.toContain("sk-vault-123");
  });
});

describe("agent trace export — engine wiring", () => {
  it("exports once for a completed workflow and ignores telemetry failures", async () => {
    const { runner } = freshRunner();
    const exported: string[] = [];
    const errors: unknown[] = [];
    const workflow = agentAction({
      name: "trace-export",
      llm: reactiveLLM(() => ({ content: "done", finishReason: "stop" })),
      traceExporter: {
        exportTurn({ trace }) {
          exported.push(trace.workflowId);
          throw new Error("collector unavailable");
        },
        onError({ error }) {
          errors.push(error);
        },
      },
    });
    const first = await runner.run({ workflow, workflowId: "export-once", input: { task: "go" } });
    const replay = await runner.run({ workflow, workflowId: "export-once", input: { task: "go" } });
    expect(first.answer).toBe("done");
    expect(replay.answer).toBe("done");
    expect(exported).toEqual(["export-once"]);
    expect(errors).toHaveLength(1);
  });

  it("hands the exporter the configured provider and model", async () => {
    const { runner } = freshRunner();
    const turns: AgentTraceExport[] = [];
    const workflow = agentAction({
      name: "ctx",
      llm: reactiveLLM(() => ({ content: "done", finishReason: "stop" })),
      llmProvider: "anthropic",
      llmModel: "claude-test",
      traceExporter: { exportTurn: (turn) => void turns.push(turn) },
    });
    await runner.run({ workflow, workflowId: "ctx-1", input: { task: "go" } });
    expect(turns[0]!.context).toMatchObject({ provider: "anthropic", model: "claude-test" });
    expect(turns[0]!.trace.spans[0]).toMatchObject({ kind: "think", finishReason: "stop" });
  });

  it("does not let a hung exporter hold the turn, and reports the timeout", async () => {
    const { runner } = freshRunner();
    const errors: unknown[] = [];
    const workflow = agentAction({
      name: "trace-timeout",
      llm: reactiveLLM(() => ({ content: "done", finishReason: "stop" })),
      traceExporter: {
        timeoutMs: 30,
        exportTurn: () => new Promise<void>(() => {}),
        onError: ({ error }) => {
          errors.push(error);
        },
      },
    });
    const started = Date.now();
    const result = await runner.run({ workflow, workflowId: "export-hang", input: { task: "go" } });
    expect(result.answer).toBe("done");
    expect(Date.now() - started).toBeLessThan(2000);
    expect(errors).toHaveLength(1);
    expect(String(errors[0])).toContain("timed out");
  });
});
