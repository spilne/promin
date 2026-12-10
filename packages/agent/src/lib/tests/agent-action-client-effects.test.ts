// ---------------------------------------------------------------------------
// agentAction — `AgentTool.clientEffects`, what the caller's UI should do
// after a call, and the keep-the-view rule around writes.
//
//   - `tool.end` carries a screen tool's effects.
//   - A screen tool is not run in a step that also calls a writing tool
//     (one declaring `affects`, or needing approval), nor later in that turn.
//   - Before any write, and in a later turn, it runs.
//   - A tool declaring both runs, and its effects are not sent.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { agentAction } from "../agent-action.ts";
import type { LLMResponse } from "../llm-provider.ts";
import type { SessionEvent } from "../session-logger.ts";
import { tool } from "../tool.ts";
import { collectingBus, freshRunner, reactiveLLM } from "./engine-harness.ts";

function tools(ran: string[]) {
  return {
    open_job: tool({
      name: "open_job",
      description: "Open a job on the user's screen.",
      parameters: z.object({ id: z.string() }),
      clientEffects: ({ input }) => [{ type: "navigate", to: `/jobs/${input.id}` }],
      execute: async ({ id }) => {
        ran.push(`open_job:${id}`);
        return "opened";
      },
    }),
    assign_job: tool({
      name: "assign_job",
      description: "Assign a job.",
      parameters: z.object({ id: z.string() }),
      affects: ["jobs"],
      execute: async ({ id }) => {
        ran.push(`assign_job:${id}`);
        return "assigned";
      },
    }),
    cancel_job: tool({
      name: "cancel_job",
      description: "Cancel a job. Declares no affects.",
      parameters: z.object({ id: z.string() }),
      requireApproval: true,
      execute: async ({ id }) => {
        ran.push(`cancel_job:${id}`);
        return "cancelled";
      },
    }),
    create_and_open: tool({
      name: "create_and_open",
      description: "Create a job and open it.",
      parameters: z.object({}),
      affects: ["jobs"],
      clientEffects: [{ type: "navigate", to: "/jobs/new" }],
      execute: async () => {
        ran.push("create_and_open");
        return "created";
      },
    }),
  };
}

const calls = (...list: Array<[string, string, unknown]>): LLMResponse => ({
  content: null,
  finishReason: "tool_calls",
  toolCalls: list.map(([id, name, input]) => ({ id, name, input })),
});

async function run(script: ReadonlyArray<LLMResponse>) {
  const ran: string[] = [];
  const { bus, events } = collectingBus();
  const { runner } = freshRunner();
  const result = await runner.run({
    workflow: agentAction({
      name: "effects",
      llm: reactiveLLM((messages) => {
        const step = messages.filter((m) => m.role === "assistant").length;
        return script[step] ?? { content: "done", finishReason: "stop" };
      }),
      tools: tools(ran),
      autoApprove: true,
      bus,
    }),
    workflowId: `effects-${Math.random().toString(36).slice(2)}`,
    input: { task: "go" },
  });
  const ends = events.filter(
    (e): e is Extract<SessionEvent, { type: "tool.end" }> => e.type === "tool.end",
  );
  const results = result.turnMessages.filter((m) => m.role === "tool");
  return { ran, ends, results };
}

describe("agentAction — client effects", () => {
  it("sends a screen tool's effects on tool.end", async () => {
    const { ran, ends } = await run([calls(["c1", "open_job", { id: "J-1" }])]);

    expect(ran).toEqual(["open_job:J-1"]);
    expect(ends[0]?.effects).toEqual([{ type: "navigate", to: "/jobs/J-1" }]);
  });

  it("does not run a screen tool called in the same step as a write", async () => {
    const { ran, ends, results } = await run([
      calls(["c1", "open_job", { id: "J-1" }], ["c2", "assign_job", { id: "J-1" }]),
    ]);

    expect(ran).toEqual(["assign_job:J-1"]);
    expect(results[0]).toMatchObject({ isError: true });
    expect(String(results[0]?.content)).toContain("the user's screen is kept as it is");
    expect(ends.some((e) => e.effects !== undefined)).toBe(false);
  });

  it("does not run a screen tool after a write earlier in the turn", async () => {
    const { ran, results } = await run([
      calls(["c1", "assign_job", { id: "J-1" }]),
      calls(["c2", "open_job", { id: "J-1" }]),
    ]);

    expect(ran).toEqual(["assign_job:J-1"]);
    expect(results[1]).toMatchObject({ isError: true });
  });

  it("treats a tool that needs approval as a write, even without affects", async () => {
    const { ran, results } = await run([
      calls(["c1", "cancel_job", { id: "J-1" }]),
      calls(["c2", "open_job", { id: "J-1" }]),
    ]);

    expect(ran).toEqual(["cancel_job:J-1"]);
    expect(results[1]).toMatchObject({ isError: true });
    expect(String(results[1]?.content)).toContain("the user's screen is kept as it is");
  });

  it("runs a screen tool before a later write", async () => {
    const { ran, ends } = await run([
      calls(["c1", "open_job", { id: "J-1" }]),
      calls(["c2", "assign_job", { id: "J-1" }]),
    ]);

    expect(ran).toEqual(["open_job:J-1", "assign_job:J-1"]);
    expect(ends[0]?.effects).toEqual([{ type: "navigate", to: "/jobs/J-1" }]);
  });

  it("runs a tool that both writes and declares effects, without sending them", async () => {
    const { ran, ends } = await run([calls(["c1", "create_and_open", {}])]);

    expect(ran).toEqual(["create_and_open"]);
    expect(ends[0]?.affects).toEqual(["jobs"]);
    expect(ends[0]?.effects).toBeUndefined();
  });
});
