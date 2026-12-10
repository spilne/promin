// ---------------------------------------------------------------------------
// agentAction — `AgentTool.revalidate`, the check between "the call was
// decided" and "the call runs".
//
//   - A call whose revalidation reports stale is not executed; the model
//     gets the reason as an error result and `tool.stale` is emitted,
//     between a `tool.start` and a failed `tool.end`.
//   - A passing revalidation runs the tool as usual.
//   - Revalidation happens after the approval, so it sees the state at the
//     time the call would run, not at the time it was proposed.
//   - A throwing revalidation fails closed: the tool does not run.
//   - The verdict is journaled: a replay does not ask again.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { completeSignal } from "@promin/workflow";
import { agentAction } from "../agent-action.ts";
import { tool } from "../tool.ts";
import { collectingBus, freshRunner, lastMessage, reactiveLLM } from "./engine-harness.ts";

type Harness = ReturnType<typeof freshRunner>;

async function approveCall(params: {
  storage: Harness["storage"];
  workflowId: string;
  toolCallId: string;
}): Promise<void> {
  const wf = await params.storage.loadWorkflow(params.workflowId);
  const waiting = Object.values(wf!.steps).find((s) => s.status === "waiting_for_signal")!;
  await completeSignal({
    storage: params.storage,
    workflowId: params.workflowId,
    stepName: waiting.stepName,
    signalName: `approve:${params.toolCallId}`,
    value: { approved: true },
  });
}

function actThenAnswer(call: { name: string; input: unknown }) {
  return reactiveLLM((messages) => {
    const last = lastMessage(messages);
    return last?.role === "tool"
      ? { content: `saw: ${String(last.content)}`, finishReason: "stop" }
      : { content: null, finishReason: "tool_calls", toolCalls: [{ id: "call-1", ...call }] };
  });
}

function closeTicketTool(params: {
  state: { status: string };
  executed: string[];
  requireApproval?: boolean;
}) {
  return tool({
    name: "close_ticket",
    description: "Close a ticket.",
    parameters: z.object({ id: z.string(), expectedStatus: z.string() }),
    ...(params.requireApproval && { requireApproval: true }),
    revalidate: async ({ expectedStatus }) =>
      params.state.status === expectedStatus
        ? { ok: true }
        : { ok: false, reason: `the ticket is now ${params.state.status}` },
    execute: async ({ id }) => {
      params.executed.push(id);
      return "closed";
    },
  });
}

describe("agentAction — tool revalidation", () => {
  it("does not run a stale call and tells the model why", async () => {
    const executed: string[] = [];
    const { bus, events } = collectingBus();
    const { runner } = freshRunner();
    const result = await runner.run({
      workflow: agentAction({
        name: "stale",
        llm: actThenAnswer({ name: "close_ticket", input: { id: "T1", expectedStatus: "open" } }),
        tools: { close_ticket: closeTicketTool({ state: { status: "resolved" }, executed }) },
        bus,
      }),
      workflowId: "revalidate-stale",
      input: { task: "close T1" },
    });

    expect(executed).toEqual([]);
    const toolResult = result.turnMessages.find((m) => m.role === "tool");
    expect(toolResult).toMatchObject({ isError: true });
    expect(String(toolResult?.content)).toContain("the ticket is now resolved");
    expect(result.answer).toContain("the ticket is now resolved");
    const stale = events.find((e) => e.type === "tool.stale");
    expect(stale).toMatchObject({
      toolCallId: "call-1",
      name: "close_ticket",
      reason: "the ticket is now resolved",
    });
    // The call is closed like a failed one, so UIs pairing start with end see it finish.
    expect(events.filter((e) => e.type.startsWith("tool.")).map((e) => e.type)).toEqual([
      "tool.start",
      "tool.stale",
      "tool.end",
    ]);
    expect(events.find((e) => e.type === "tool.end")).toMatchObject({ failed: true });
    expect(result.trace?.spans.filter((s) => s.kind === "tool")).toMatchObject([
      { name: "close_ticket", failed: true },
    ]);
  });

  it("runs the tool when revalidation passes", async () => {
    const executed: string[] = [];
    const { runner } = freshRunner();
    const result = await runner.run({
      workflow: agentAction({
        name: "fresh",
        llm: actThenAnswer({ name: "close_ticket", input: { id: "T1", expectedStatus: "open" } }),
        tools: { close_ticket: closeTicketTool({ state: { status: "open" }, executed }) },
      }),
      workflowId: "revalidate-fresh",
      input: { task: "close T1" },
    });

    expect(executed).toEqual(["T1"]);
    expect(result.answer).toBe("saw: closed");
  });

  it("revalidates after the approval, against the state at that time", async () => {
    const executed: string[] = [];
    const state = { status: "open" };
    const { runner, storage } = freshRunner();
    const build = () =>
      agentAction({
        name: "approved-then-stale",
        llm: actThenAnswer({ name: "close_ticket", input: { id: "T1", expectedStatus: "open" } }),
        tools: {
          close_ticket: closeTicketTool({ state, executed, requireApproval: true }),
        },
      });
    const workflowId = "revalidate-after-approval";

    const suspended = await runner.runSafe({
      workflow: build(),
      workflowId,
      input: { task: "close T1" },
    });
    expect(suspended.error).toBeTruthy();
    // The record changes while the approval is pending.
    state.status = "resolved";
    await approveCall({ storage, workflowId, toolCallId: "call-1" });
    const result = await runner.run({ workflow: build(), workflowId, input: { task: "close T1" } });

    expect(executed).toEqual([]);
    expect(result.answer).toContain("the ticket is now resolved");
  });

  it("fails closed when revalidation throws", async () => {
    const executed: string[] = [];
    const { runner } = freshRunner();
    const result = await runner.run({
      workflow: agentAction({
        name: "throws",
        llm: actThenAnswer({ name: "act", input: {} }),
        tools: {
          act: tool({
            name: "act",
            description: "Act.",
            parameters: z.object({}),
            revalidate: async () => {
              throw new Error("lookup failed");
            },
            execute: async () => {
              executed.push("ran");
              return "ok";
            },
          }),
        },
      }),
      workflowId: "revalidate-throws",
      input: { task: "go" },
    });

    expect(executed).toEqual([]);
    const toolResult = result.turnMessages.find((m) => m.role === "tool");
    expect(toolResult).toMatchObject({ isError: true });
    expect(String(toolResult?.content)).toContain("lookup failed");
  });

  it("leaves invalid input to the tool's own validation", async () => {
    let revalidated = 0;
    const { runner } = freshRunner();
    const result = await runner.run({
      workflow: agentAction({
        name: "invalid-input",
        llm: actThenAnswer({ name: "act", input: { id: 7 } }),
        tools: {
          act: tool({
            name: "act",
            description: "Act.",
            parameters: z.object({ id: z.string() }),
            revalidate: async () => {
              revalidated++;
              return { ok: true };
            },
            execute: async () => "ok",
          }),
        },
      }),
      workflowId: "revalidate-invalid-input",
      input: { task: "go" },
    });

    expect(revalidated).toBe(0);
    expect(String(result.turnMessages.find((m) => m.role === "tool")?.content)).toContain(
      "Invalid input",
    );
  });

  it("journals the verdict: a replay does not revalidate again", async () => {
    let revalidated = 0;
    const build = () =>
      agentAction({
        name: "journaled",
        llm: reactiveLLM((messages) => {
          const tools = messages.filter((m) => m.role === "tool").length;
          if (tools === 0) {
            return {
              content: null,
              finishReason: "tool_calls",
              toolCalls: [{ id: "call-1", name: "checked", input: {} }],
            };
          }
          if (tools === 1) {
            return {
              content: null,
              finishReason: "tool_calls",
              toolCalls: [{ id: "call-2", name: "gated", input: {} }],
            };
          }
          return { content: "done", finishReason: "stop" };
        }),
        tools: {
          checked: tool({
            name: "checked",
            description: "Checked.",
            parameters: z.object({}),
            revalidate: async () => {
              revalidated++;
              return { ok: true };
            },
            execute: async () => "ok",
          }),
          gated: tool({
            name: "gated",
            description: "Gated.",
            parameters: z.object({}),
            requireApproval: true,
            execute: async () => "ok",
          }),
        },
      });
    const workflowId = "revalidate-journaled";
    const harness = freshRunner();
    const suspended = await harness.runner.runSafe({
      workflow: build(),
      workflowId,
      input: { task: "go" },
    });
    expect(suspended.error).toBeTruthy();
    expect(revalidated).toBe(1);
    await approveCall({ storage: harness.storage, workflowId, toolCallId: "call-2" });
    const result = await harness.runner.run({
      workflow: build(),
      workflowId,
      input: { task: "go" },
    });

    expect(result.answer).toBe("done");
    expect(revalidated).toBe(1);
  });
});
