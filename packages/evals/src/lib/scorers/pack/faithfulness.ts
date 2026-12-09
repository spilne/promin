// ---------------------------------------------------------------------------
// faithfulness — is the answer supported by the context the run had?
//
// The judge breaks the answer into its factual claims and checks each one
// against the context (by default the run's tool results, plus
// `metadata.context` / `expected.context`). The score is roughly the share
// of claims the context supports. Claims the context does not mention
// count against the answer even when they happen to be true: faithfulness
// measures grounding, not truth.
// ---------------------------------------------------------------------------

import type { Scorer } from "../../types.ts";
import {
  answerOf,
  defaultContext,
  numberedPassages,
  packScorer,
  questionOf,
  section,
  systemPrompt,
  type ContextScorerConfig,
} from "./shared.ts";

export type FaithfulnessConfig = ContextScorerConfig;

export const FAITHFULNESS_SYSTEM_PROMPT = systemPrompt({
  role: "You are a strict evaluator of answer faithfulness (groundedness).",
  task:
    "Decide how well the ANSWER is supported by the CONTEXT. List the answer's factual claims " +
    "(names, numbers, dates, policies, steps, causal statements) and check each against the " +
    "context. A claim is supported only if the context states it or it follows directly from " +
    "what the context states.",
  anchors: [
    [
      "1.0",
      "every factual claim is supported by the context (or the answer makes no factual claims)",
    ],
    ["0.75", "nearly all claims are supported; one minor detail is unsupported"],
    ["0.5", "the core claim is supported, but several details are unsupported"],
    ["0.25", "most claims are unsupported, or one central claim is unsupported"],
    ["0.0", "the answer contradicts the context, or none of its claims are supported"],
  ],
  rules: [
    "Judge grounding, not truth: a correct claim the context does not support is still unsupported.",
    "A contradiction of the context is worse than an omission.",
    'Hedged statements ("I could not find…", "the context does not say…") are faithful when accurate.',
    "When there is no context, only answers without factual claims (greetings, clarifying questions, refusals) score 1.",
    'Verdict labels: "faithful", "mostly_faithful", "partially_faithful", "unfaithful", "contradicts_context".',
  ],
});

/** Build an LLM-judged faithfulness scorer. Default threshold 0.7. */
export function faithfulness(config: FaithfulnessConfig): Scorer {
  const contextOf = config.context ?? defaultContext;
  return packScorer({
    kind: "faithfulness",
    config,
    system: FAITHFULNESS_SYSTEM_PROMPT,
    user: (input) =>
      [
        section({ tag: "question", body: questionOf(input.input) }),
        section({
          tag: "context",
          body: numberedPassages(contextOf(input)),
          empty: "(no context was provided)",
        }),
        section({ tag: "answer", body: answerOf(input) }),
      ].join("\n\n"),
  });
}
