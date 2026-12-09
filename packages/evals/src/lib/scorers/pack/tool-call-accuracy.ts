// ---------------------------------------------------------------------------
// toolCallAccuracy — did the run use its tools well? (LLM-judged)
//
// Complements the deterministic `toolTrajectory` / `toolCalls`, which need
// an expected call list: here the judge reads the question, the tools the
// run made (arguments and results, from its trace), the available tools
// when configured, and the final answer, and scores whether the right
// tools were called with sensible arguments and their results were used
// correctly. Works on production runs, where no expected calls exist.
// ---------------------------------------------------------------------------

import type { Scorer } from "../../types.ts";
import {
  answerOf,
  packScorer,
  questionOf,
  section,
  systemPrompt,
  toolCallsOf,
  type PackScorerConfig,
} from "./shared.ts";

/** A tool the agent could call, shown to the judge. */
export interface AvailableTool {
  readonly name: string;
  readonly description?: string;
}

export interface ToolCallAccuracyConfig extends PackScorerConfig {
  /**
   * The tools the agent had, so the judge can tell a missing call from an
   * impossible one. Default: not shown (the judge infers from the calls).
   */
  readonly tools?: ReadonlyArray<AvailableTool>;
}

export const TOOL_CALL_ACCURACY_SYSTEM_PROMPT = systemPrompt({
  role: "You are an expert evaluator of how an AI agent used its tools.",
  task:
    "Judge the agent's TOOL CALLS for the QUESTION: were the right tools called (and no " +
    "unnecessary ones), were the arguments correct and sensible for the request, were failures " +
    "handled (retried sensibly or reported), and does the ANSWER use the tool results correctly?",
  anchors: [
    [
      "1.0",
      "the right tools with correct arguments, results used correctly — or no tools, when none were needed",
    ],
    ["0.75", "essentially right; a redundant call or a slightly suboptimal argument"],
    [
      "0.5",
      "partly right: a needed call is missing, an argument is wrong, or a result is partly misused",
    ],
    ["0.25", "mostly wrong tools or arguments, or the answer ignores or misreports the results"],
    ["0.0", "tools were needed but not used, or every call was wrong or harmful"],
  ],
  rules: [
    "Answering without tools is correct when the question needs no external data or action.",
    "A failed call is acceptable when the agent reacts sensibly (retries with fixed arguments, or tells the user).",
    "The answer misreporting a tool result (wrong numbers, claimed success after a failure) is a serious error.",
    "When AVAILABLE TOOLS are listed, a tool that would have answered the question but was not called counts as missing.",
    'Verdict labels: "correct", "mostly_correct", "partially_correct", "incorrect", "missing_tools".',
  ],
});

/** Build an LLM-judged tool-call accuracy scorer. Default threshold 0.7. */
export function toolCallAccuracy(config: ToolCallAccuracyConfig): Scorer {
  const tools = config.tools;
  return packScorer({
    kind: "toolCallAccuracy",
    config,
    system: TOOL_CALL_ACCURACY_SYSTEM_PROMPT,
    user: (input) =>
      [
        section({ tag: "question", body: questionOf(input.input) }),
        ...(tools !== undefined
          ? [
              section({
                tag: "available_tools",
                body: tools
                  .map((t) => `- ${t.name}${t.description ? `: ${t.description}` : ""}`)
                  .join("\n"),
                empty: "(the agent had no tools)",
              }),
            ]
          : []),
        section({
          tag: "tool_calls",
          body: toolCallsOf(input.output.trace).join("\n"),
          empty:
            input.output.trace === undefined
              ? "(the run carries no trace; tool calls unknown)"
              : "(the agent made no tool calls)",
        }),
        section({ tag: "answer", body: answerOf(input) }),
      ].join("\n\n"),
  });
}
