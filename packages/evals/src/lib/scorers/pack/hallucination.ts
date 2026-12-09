// ---------------------------------------------------------------------------
// hallucination — does the answer make things up?
//
// Where `faithfulness` scores how much of the answer the context grounds,
// `hallucination` looks for fabrication: specifics (names, figures, dates,
// quotes, citations, URLs, product features) that neither the context, the
// question nor well-established general knowledge supports, and claims
// that contradict the context. Common knowledge is allowed. 1 = no
// hallucination, 0 = the answer is largely fabricated.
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

export type HallucinationConfig = ContextScorerConfig;

export const HALLUCINATION_SYSTEM_PROMPT = systemPrompt({
  role: "You are a strict evaluator who detects hallucinations in an assistant's answer.",
  task:
    "Find statements in the ANSWER that are fabricated: specifics (names, numbers, dates, quotes, " +
    "citations, URLs, product features, policies) that are supported neither by the CONTEXT, nor " +
    "by the QUESTION, nor by well-established general knowledge — and statements that contradict " +
    "the context. Score how free of hallucination the answer is.",
  anchors: [
    [
      "1.0",
      "no hallucination: every specific is supported by the context, the question or common knowledge",
    ],
    [
      "0.75",
      "one minor fabricated or unverifiable detail that does not change the answer's meaning",
    ],
    ["0.5", "a fabricated detail the user could act on, or several minor ones"],
    ["0.25", "a central claim is fabricated or contradicts the context"],
    ["0.0", "the answer is largely invented, or confidently contradicts the context"],
  ],
  rules: [
    "Widely known facts are not hallucinations even when the context omits them.",
    "Precise figures, names, links or quotes that appear nowhere in the context or question are suspect: treat them as fabricated unless they are common knowledge.",
    "Saying that information is unavailable is never a hallucination.",
    "Do not penalize style, brevity or missing information — only invented or contradicting content.",
    'Verdict labels: "none", "minor", "moderate", "major", "fabricated".',
  ],
});

/** Build an LLM-judged hallucination scorer (1 = no hallucination). Default threshold 0.7. */
export function hallucination(config: HallucinationConfig): Scorer {
  const contextOf = config.context ?? defaultContext;
  return packScorer({
    kind: "hallucination",
    config,
    system: HALLUCINATION_SYSTEM_PROMPT,
    user: (input) =>
      [
        section({ tag: "question", body: questionOf(input.input) }),
        section({
          tag: "context",
          body: numberedPassages(contextOf(input)),
          empty: "(no context was provided — judge against the question and common knowledge)",
        }),
        section({ tag: "answer", body: answerOf(input) }),
      ].join("\n\n"),
  });
}
