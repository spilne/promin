// ---------------------------------------------------------------------------
// agentAction — `toolSearch`: deferred tools stay out of the prompt until a
// search loads them.
//
//   - A step offers the `always` tools and `_search_tools`, whose
//     description lists the deferred tools by name.
//   - A search loads its matches: they are offered from the next step on.
//   - A deferred tool called before it is loaded does not run.
//   - What a search loaded is journaled: a turn resumed after a suspend
//     offers the same tools without searching again.
//   - Without `toolSearch`, or with every tool in `always`, nothing changes.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { completeSignal } from "@promin/workflow";
import { agentAction } from "../agent-action.ts";
import type { LLMResponse } from "../llm-provider.ts";
import type { Message } from "../message.ts";
import { SEARCH_TOOL_NAME } from "../tool-search.ts";
import { tool, type AgentTool } from "../tool.ts";
import { collectingBus, freshRunner, reactiveLLM } from "./engine-harness.ts";

function make(params: {
  name: string;
  description: string;
  ran?: string[];
  requireApproval?: boolean;
}): AgentTool<any, any> {
  return tool({
    name: params.name,
    description: params.description,
    parameters: z.object({}),
    ...(params.requireApproval && { requireApproval: true }),
    execute: async () => {
      params.ran?.push(params.name);
      return `${params.name} ran`;
    },
  });
}

function toolSet(ran: string[], options: { gated?: string } = {}) {
  return Object.fromEntries(
    [
      make({ name: "find_jobs", description: "List jobs.", ran }),
      make({ name: "list_exceptions", description: "Open exceptions.", ran }),
      make({ name: "acknowledge_exception", description: "Mark an exception as seen.", ran }),
      make({ name: "list_trucks", description: "Fleet vehicles.", ran }),
    ].map((t) => [t.name, t.name === options.gated ? { ...t, requireApproval: true } : t]),
  );
}

/** Replies with `script[n]` on the n-th model call. */
function scripted(script: ReadonlyArray<LLMResponse>) {
  return reactiveLLM((messages: ReadonlyArray<Message>) => {
    const step = messages.filter((m) => m.role === "assistant").length;
    const reply = script[step];
    if (!reply) throw new Error(`no scripted reply for step ${step}`);
    return reply;
  });
}

const call = (id: string, name: string, input: unknown = {}): LLMResponse => ({
  content: null,
  finishReason: "tool_calls",
  toolCalls: [{ id, name, input }],
});
const answer = (content: string): LLMResponse => ({ content, finishReason: "stop" });

const offeredAt = (llm: ReturnType<typeof scripted>, step: number): string[] =>
  (llm.calls[step]?.tools ?? []).map((t) => t.name);

describe("agentAction — tool search", () => {
  it("offers the always tools and a search tool listing the rest by name", async () => {
    const llm = scripted([answer("hi")]);
    const { runner } = freshRunner();
    await runner.run({
      workflow: agentAction({
        name: "offer",
        llm,
        tools: toolSet([]),
        toolSearch: { always: ["find_jobs"] },
      }),
      workflowId: "search-offer",
      input: { task: "hi" },
    });

    expect(offeredAt(llm, 0)).toEqual(["find_jobs", SEARCH_TOOL_NAME]);
    const search = llm.calls[0]!.tools!.find((t) => t.name === SEARCH_TOOL_NAME)!;
    expect(search.description).toContain(
      "Tools not loaded yet: acknowledge_exception, list_exceptions, list_trucks.",
    );
  });

  it("loads what a search finds and runs it on a later step", async () => {
    const ran: string[] = [];
    const llm = scripted([
      call("c1", SEARCH_TOOL_NAME, { query: "exceptions" }),
      call("c2", "list_exceptions"),
      answer("done"),
    ]);
    const { bus, events } = collectingBus();
    const { runner } = freshRunner();
    const result = await runner.run({
      workflow: agentAction({
        name: "load",
        llm,
        tools: toolSet(ran),
        toolSearch: { always: ["find_jobs"] },
        bus,
      }),
      workflowId: "search-load",
      input: { task: "what is open?" },
    });

    expect(result.answer).toBe("done");
    expect(ran).toEqual(["list_exceptions"]);
    expect(offeredAt(llm, 1)).toEqual([
      "find_jobs",
      "list_exceptions",
      "acknowledge_exception",
      SEARCH_TOOL_NAME,
    ]);
    const searchResult = result.turnMessages.find((m) => m.role === "tool");
    expect(String(searchResult?.content)).toContain("Loaded 2 tools");
    expect(String(searchResult?.content)).toContain("- list_exceptions: Open exceptions.");
    // The loaded tools leave the search tool's list.
    const search = llm.calls[1]!.tools!.find((t) => t.name === SEARCH_TOOL_NAME)!;
    expect(search.description).toContain("Tools not loaded yet: list_trucks.");
    expect(events.filter((e) => e.type === "tool.end").map((e) => "name" in e && e.name)).toEqual([
      SEARCH_TOOL_NAME,
      "list_exceptions",
    ]);
  });

  it("does not run a deferred tool that was not loaded", async () => {
    const ran: string[] = [];
    const llm = scripted([call("c1", "list_trucks"), answer("ok")]);
    const { runner } = freshRunner();
    const result = await runner.run({
      workflow: agentAction({
        name: "unloaded",
        llm,
        tools: toolSet(ran),
        toolSearch: { always: ["find_jobs"] },
      }),
      workflowId: "search-unloaded",
      input: { task: "trucks?" },
    });

    expect(ran).toEqual([]);
    const toolResult = result.turnMessages.find((m) => m.role === "tool");
    expect(toolResult).toMatchObject({ isError: true });
    expect(String(toolResult?.content)).toContain('tool "list_trucks" is not loaded');
  });

  it("does not run a tool called in the same step as the search that loads it", async () => {
    const ran: string[] = [];
    const llm = scripted([
      {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [
          { id: "c1", name: SEARCH_TOOL_NAME, input: { query: "trucks" } },
          { id: "c2", name: "list_trucks", input: {} },
        ],
      },
      call("c3", "list_trucks"),
      answer("ok"),
    ]);
    const { runner } = freshRunner();
    await runner.run({
      workflow: agentAction({
        name: "same-step",
        llm,
        tools: toolSet(ran),
        toolSearch: { always: [] },
      }),
      workflowId: "search-same-step",
      input: { task: "trucks?" },
    });

    // Only the call made after the model saw the tool's schema ran.
    expect(ran).toEqual(["list_trucks"]);
  });

  it("reports an unusable query and a search with no match as results", async () => {
    const llm = scripted([
      call("c1", SEARCH_TOOL_NAME, {}),
      call("c2", SEARCH_TOOL_NAME, { query: "invoices" }),
      answer("ok"),
    ]);
    const { runner } = freshRunner();
    const result = await runner.run({
      workflow: agentAction({
        name: "bad-search",
        llm,
        tools: toolSet([]),
        toolSearch: { always: [] },
      }),
      workflowId: "search-bad",
      input: { task: "go" },
    });

    const results = result.turnMessages.filter((m) => m.role === "tool");
    expect(results[0]).toMatchObject({ isError: true });
    expect(String(results[0]?.content)).toContain("Invalid input");
    expect(String(results[1]?.content)).toContain('No tools match "invoices"');
    expect(offeredAt(llm, 2)).toEqual([SEARCH_TOOL_NAME]);
  });

  it("caps what one search loads at maxResults", async () => {
    const llm = scripted([call("c1", SEARCH_TOOL_NAME, { query: "exception" }), answer("ok")]);
    const { runner } = freshRunner();
    await runner.run({
      workflow: agentAction({
        name: "capped",
        llm,
        tools: toolSet([]),
        toolSearch: { always: [], maxResults: 1 },
      }),
      workflowId: "search-capped",
      input: { task: "go" },
    });

    expect(offeredAt(llm, 1)).toEqual(["acknowledge_exception", SEARCH_TOOL_NAME]);
  });

  it("offers the same loaded tools after a suspend, without searching again", async () => {
    const ran: string[] = [];
    const script = [
      call("c1", SEARCH_TOOL_NAME, { query: "exceptions" }),
      call("c2", "acknowledge_exception"),
      answer("done"),
    ];
    const first = scripted(script);
    const { runner, storage } = freshRunner();
    const workflowId = "search-replay";
    const build = (
      llm: ReturnType<typeof scripted>,
      bus?: ReturnType<typeof collectingBus>["bus"],
    ) =>
      agentAction({
        name: "replay",
        llm,
        tools: toolSet(ran, { gated: "acknowledge_exception" }),
        toolSearch: { always: ["find_jobs"] },
        ...(bus && { bus }),
      });

    const suspended = await runner.runSafe({
      workflow: build(first),
      workflowId,
      input: { task: "ack it" },
    });
    expect(suspended.error).toBeTruthy();
    const wf = await storage.loadWorkflow(workflowId);
    const waiting = Object.values(wf!.steps).find((s) => s.status === "waiting_for_signal")!;
    await completeSignal({
      storage,
      workflowId,
      stepName: waiting.stepName,
      signalName: "approve:c2",
      value: { approved: true },
    });

    const second = scripted(script);
    const resumed = collectingBus();
    const result = await runner.run({
      workflow: build(second, resumed.bus),
      workflowId,
      input: { task: "ack it" },
    });

    expect(result.answer).toBe("done");
    expect(ran).toEqual(["acknowledge_exception"]);
    // Only the answering step is new, and it still has the searched tools.
    expect(second.calls).toHaveLength(1);
    expect((second.calls[0]!.tools ?? []).map((t) => t.name)).toEqual([
      "find_jobs",
      "list_exceptions",
      "acknowledge_exception",
      SEARCH_TOOL_NAME,
    ]);
    const searches = resumed.events.filter(
      (e) => e.type === "tool.start" && e.name === SEARCH_TOOL_NAME,
    );
    expect(searches).toHaveLength(0);
  });

  it("changes nothing without toolSearch, or when every tool is always offered", async () => {
    const plain = scripted([answer("hi")]);
    const all = scripted([answer("hi")]);
    const { runner } = freshRunner();
    const tools = toolSet([]);
    await runner.run({
      workflow: agentAction({ name: "plain", llm: plain, tools }),
      workflowId: "search-off",
      input: { task: "hi" },
    });
    await runner.run({
      workflow: agentAction({
        name: "all",
        llm: all,
        tools,
        toolSearch: { always: Object.keys(tools) },
      }),
      workflowId: "search-all-always",
      input: { task: "hi" },
    });

    expect(offeredAt(plain, 0)).toEqual(Object.keys(tools));
    expect(offeredAt(all, 0)).toEqual(Object.keys(tools));
  });
});
