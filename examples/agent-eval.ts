import { contentText, LocalAgent, tool, type LLMProvider } from "@promin/agent";
import {
  agentTarget,
  exactMatch,
  inlineDataset,
  runEval,
  toolTrajectory,
  type EvalRunSummary,
} from "@promin/evals";
import { createWorkflowRunner, InMemoryWorkflowStorage } from "@promin/workflow";
import { z } from "zod";

const add = tool({
  name: "add",
  description: "Add two numbers.",
  parameters: z.object({ a: z.number(), b: z.number() }),
  execute: async ({ a, b }) => String(a + b),
});

// A deterministic stand-in for a model, so the example runs offline: it calls
// `add` with the numbers in the question, then answers with the tool result.
// Swap in `openai(...)` or `anthropic(...)` to evaluate a real model.
const scriptedModel: LLMProvider = {
  async chat({ messages }) {
    const last = messages.at(-1);
    if (last?.role === "tool") return { content: last.content, finishReason: "stop" };
    const user = messages.findLast((m) => m.role === "user");
    const question = user ? contentText(user.content) : "";
    const [a = 0, b = 0] = (question.match(/-?\d+/g) ?? []).map(Number);
    return {
      content: null,
      finishReason: "tool_calls",
      toolCalls: [{ id: "call-1", name: "add", input: { a, b } }],
    };
  },
};

export async function evaluateCalculator(): Promise<EvalRunSummary> {
  // Every agent turn is a durable workflow run; this runner keeps them in memory.
  const runner = createWorkflowRunner({ storage: new InMemoryWorkflowStorage() });
  return runEval({
    dataset: inlineDataset({
      id: "sums",
      cases: [
        { id: "small", input: "What is 2 + 2?", expected: "4" },
        { id: "negative", input: "What is -7 + 10?", expected: "3" },
      ],
    }),
    target: agentTarget({
      id: "calculator",
      // A fresh agent per case, so no state leaks between cases.
      agent: () =>
        new LocalAgent({
          agent: { name: "calculator", llm: scriptedModel, tools: { add } },
          runner,
          namespaceId: "evals",
        }),
    }),
    // The answer must match, and the agent must have called `add` to get it.
    scorers: [exactMatch, toolTrajectory({ expected: ["add"] })],
  });
}

if (import.meta.main) {
  const summary = await evaluateCalculator();
  console.log(`pass rate: ${summary.passRate}`); // pass rate: 1
}
