// ---------------------------------------------------------------------------
// agentAction — `AgentTool.affects`, what a successful call changed.
//
//   - `tool.end` carries the tool's declared resources, so a client can
//     refresh what it shows.
//   - The function form derives them from the call's input and output.
//   - A failed call affected nothing; a tool without `affects` sends none.
//   - A throwing `affects` does not fail a call that already ran.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { agentAction } from "../agent-action.ts";
import type { SessionEvent } from "../session-logger.ts";
import { tool, type AgentTool } from "../tool.ts";
import { collectingBus, freshRunner, lastMessage, reactiveLLM } from "./engine-harness.ts";

async function toolEndOf(params: {
  tool: AgentTool<any, any>;
  input: unknown;
}): Promise<{ end: Extract<SessionEvent, { type: "tool.end" }>; answer: string }> {
  const { bus, events } = collectingBus();
  const { runner } = freshRunner();
  const result = await runner.run({
    workflow: agentAction({
      name: "affects",
      llm: reactiveLLM((messages) =>
        lastMessage(messages)?.role === "tool"
          ? { content: "done", finishReason: "stop" }
          : {
              content: null,
              finishReason: "tool_calls",
              toolCalls: [{ id: "call-1", name: params.tool.name, input: params.input }],
            },
      ),
      tools: { [params.tool.name]: params.tool },
      bus,
    }),
    workflowId: `affects-${Math.random().toString(36).slice(2)}`,
    input: { task: "go" },
  });
  const end = events.find(
    (e): e is Extract<SessionEvent, { type: "tool.end" }> => e.type === "tool.end",
  );
  if (!end) throw new Error("no tool.end event");
  return { end, answer: result.answer };
}

describe("agentAction — tool affects", () => {
  it("sends a tool's declared resources on tool.end", async () => {
    const { end } = await toolEndOf({
      tool: tool({
        name: "acknowledge",
        description: "Acknowledge an exception.",
        parameters: z.object({ id: z.string() }),
        affects: ["exceptions"],
        execute: async () => "ok",
      }),
      input: { id: "E1" },
    });

    expect(end.failed).toBe(false);
    expect(end.affects).toEqual(["exceptions"]);
  });

  it("derives resources from the call's input and output", async () => {
    const { end } = await toolEndOf({
      tool: tool({
        name: "assign",
        description: "Assign a job.",
        parameters: z.object({ jobId: z.string() }),
        affects: ({ input, output }) => [`job:${input.jobId}`, `user:${output.assignee}`],
        execute: async () => ({ assignee: "u7" }),
      }),
      input: { jobId: "J1" },
    });

    expect(end.affects).toEqual(["job:J1", "user:u7"]);
  });

  it("sends none for a failed call", async () => {
    const { end } = await toolEndOf({
      tool: tool({
        name: "acknowledge",
        description: "Acknowledge an exception.",
        parameters: z.object({ id: z.string() }),
        affects: ["exceptions"],
        execute: async (): Promise<string> => {
          throw new Error("nope");
        },
      }),
      input: { id: "E1" },
    });

    expect(end.failed).toBe(true);
    expect(end.affects).toBeUndefined();
  });

  it("sends none for a tool that declares nothing", async () => {
    const { end } = await toolEndOf({
      tool: tool({
        name: "read",
        description: "Read.",
        parameters: z.object({}),
        execute: async () => "ok",
      }),
      input: {},
    });

    expect(end.affects).toBeUndefined();
  });

  it("keeps the call's result when affects throws", async () => {
    const { end, answer } = await toolEndOf({
      tool: tool({
        name: "assign",
        description: "Assign a job.",
        parameters: z.object({}),
        affects: () => {
          throw new Error("bad affects");
        },
        execute: async () => "assigned",
      }),
      input: {},
    });

    expect(end.failed).toBe(false);
    expect(end.content).toBe("assigned");
    expect(end.affects).toBeUndefined();
    expect(answer).toBe("done");
  });
});
