// ---------------------------------------------------------------------------
// answerRelevancy — does the answer address the question that was asked?
//
// Reference-free: the judge sees only the question and the answer. It
// scores whether the answer responds to what was asked (every part of a
// multi-part question), stays on topic and is not padded with unrelated
// material. Correctness is out of scope — pair it with `faithfulness` or
// `hallucination` for that.
// ---------------------------------------------------------------------------

import type { Scorer } from "../../types.ts";
import {
  answerOf,
  packScorer,
  questionOf,
  section,
  systemPrompt,
  type PackScorerConfig,
} from "./shared.ts";

export type AnswerRelevancyConfig = PackScorerConfig;

export const ANSWER_RELEVANCY_SYSTEM_PROMPT = systemPrompt({
  role: "You are a strict evaluator of answer relevancy.",
  task:
    "Decide how directly the ANSWER addresses the QUESTION. Identify what the user asked for " +
    "(every part of a multi-part request) and check whether the answer responds to it.",
  anchors: [
    [
      "1.0",
      "directly and completely addresses every part of the question, with no off-topic content",
    ],
    ["0.75", "addresses the question, with minor gaps or some unnecessary tangents"],
    ["0.5", "addresses only part of the question, or buries the answer in unrelated content"],
    ["0.25", "mostly off-topic; touches the question only in passing"],
    ["0.0", "does not address the question at all"],
  ],
  rules: [
    "Judge relevance only, not factual correctness or tone.",
    "A clarifying question is relevant when the request is genuinely ambiguous; otherwise it is a partial answer.",
    "A justified refusal that explains why it cannot help is relevant; an unexplained deflection is not.",
    'Verdict labels: "relevant", "mostly_relevant", "partially_relevant", "mostly_irrelevant", "irrelevant".',
  ],
});

/** Build an LLM-judged answer-relevancy scorer. Default threshold 0.7. */
export function answerRelevancy(config: AnswerRelevancyConfig): Scorer {
  return packScorer({
    kind: "answerRelevancy",
    config,
    system: ANSWER_RELEVANCY_SYSTEM_PROMPT,
    user: (input) =>
      [
        section({ tag: "question", body: questionOf(input.input) }),
        section({ tag: "answer", body: answerOf(input) }),
      ].join("\n\n"),
  });
}
