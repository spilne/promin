import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { completeSignal } from "@promin/workflow";
import { agentAction, type AgentEngineConfig } from "../agent-action.ts";
import { tool, type ApprovalRequirement, type ToolScope } from "../tool.ts";
import { freshRunner, lastMessage, reactiveLLM } from "./engine-harness.ts";

type Config = Partial<Omit<AgentEngineConfig<never>, "outputSchema">> & { scope?: ToolScope };
const input = { amount: 5 };

function setup(params: {
  requireApproval?: ApprovalRequirement<{ amount: number }>;
  config?: Config;
  call?: unknown;
}) {
  const paid: number[] = [];
  const pay = tool({
    name: "pay",
    description: "Pay.",
    parameters: z.object({ amount: z.number() }),
    ...(params.requireApproval !== undefined && { requireApproval: params.requireApproval }),
    execute: async ({ amount }) => {
      paid.push(amount);
      return "paid";
    },
  });
  const llm = reactiveLLM((messages) => {
    const last = lastMessage(messages);
    if (last?.role === "tool") return { content: String(last.content), finishReason: "stop" };
    const toolCalls = [{ id: "call-1", name: "pay", input: params.call ?? input }];
    return { content: null, finishReason: "tool_calls", toolCalls };
  });
  const asked: string[] = [];
  const { runner, storage } = freshRunner();
  const run = (config: Config = {}) =>
    runner.run({
      workflow: agentAction({ name: "payer", llm, tools: { pay }, ...params.config, ...config }),
      workflowId: "w",
      input: { task: "pay" },
    });
  const asking = {
    onApprovalRequired: async (call: { name: string }) => {
      asked.push(call.name);
      return { approved: true };
    },
  };
  return { run, asking, asked, paid, storage };
}

describe("agentAction — approval per call", () => {
  it.each([
    [10, []],
    [1, ["pay"]],
  ])("asks only for an input over the limit of %d", async (limit, expected) => {
    const { run, asking, asked, paid } = setup({ requireApproval: ({ amount }) => amount > limit });
    await run(asking);
    expect(asked).toEqual(expected);
    expect(paid).toEqual([5]);
  });

  it("asks when the check throws", async () => {
    const { run, asking, asked } = setup({
      requireApproval: () => {
        throw new Error("no price");
      },
    });
    await run(asking);
    expect(asked).toEqual(["pay"]);
  });

  it("does not ask about input the tool cannot take", async () => {
    const { run, asking, asked, paid } = setup({ requireApproval: true, call: { amount: "x" } });
    await run(asking);
    expect(asked).toEqual(["pay"]);
    const checked = setup({ requireApproval: () => true, call: { amount: "x" } });
    await checked.run(checked.asking);
    expect(checked.asked).toEqual([]);
    expect([...paid, ...checked.paid]).toEqual([]);
  });
});

describe("agentAction — tool policy", () => {
  it("refuses a call and tells the model why", async () => {
    const { run, paid } = setup({
      config: { toolPolicy: () => ({ deny: "not in this channel" }) },
    });
    expect((await run()).answer).toContain("Not allowed: not in this channel");
    expect(paid).toEqual([]);
  });

  it("sees the input and the scope", async () => {
    const seen: unknown[] = [];
    const scope = { namespaceId: "n", threadId: "t" };
    const { run } = setup({
      config: {
        scope,
        toolPolicy: (params) => {
          seen.push([params.call.input, params.tool?.name, params.scope]);
          return undefined;
        },
      },
    });
    await run();
    expect(seen).toEqual([[input, "pay", scope]]);
  });

  it("can ask for a tool that would not, also with autoApprove", async () => {
    const { run, asking, asked } = setup({
      config: { toolPolicy: () => "ask", autoApprove: true },
    });
    await run(asking);
    expect(asked).toEqual(["pay"]);
  });

  it("can run a tool that would ask", async () => {
    const { run, asking, asked, paid } = setup({
      requireApproval: true,
      config: { toolPolicy: () => "run" },
    });
    await run(asking);
    expect([asked, paid]).toEqual([[], [5]]);
  });

  it("refuses when the policy fails", async () => {
    const { run, paid } = setup({
      config: { toolPolicy: () => Promise.reject(new Error("directory is down")) },
    });
    expect((await run()).answer).toContain("directory is down");
    expect(paid).toEqual([]);
  });

  it("keeps the verdict of a suspended turn when the policy changes", async () => {
    const { run, paid, storage } = setup({});
    await run({ toolPolicy: () => "ask" }).catch(() => {});
    const waiting = Object.values((await storage.loadWorkflow("w"))!.steps).find(
      (step) => step.status === "waiting_for_signal",
    )!;
    await completeSignal({
      storage,
      workflowId: "w",
      stepName: waiting.stepName,
      signalName: "approve:call-1",
      value: { approved: true },
    });
    await run({ toolPolicy: () => ({ deny: "too late" }) });
    expect(paid).toEqual([5]);
  });
});
