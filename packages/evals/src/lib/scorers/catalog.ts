// ---------------------------------------------------------------------------
// SCORER_CATALOG — what every scorer kind a suite (or live scorer catalog)
// may name is, and which JSON fields it takes. Hosts serve it so a UI can
// offer scorers in a picker and render their config forms; `live` marks the
// reference-free kinds a live scorer catalog accepts.
// ---------------------------------------------------------------------------

import type { ScorerSpec } from "../suite/types.ts";
import { PACK_DEFAULT_THRESHOLDS } from "./pack/shared.ts";

/** One config field of a scorer spec. `judge` means `judgeRef` or `model` (exactly one). */
export interface ScorerCatalogField {
  readonly name: string;
  readonly type: "string" | "number" | "boolean" | "string[]" | "object" | "judge";
  readonly required: boolean;
  readonly description: string;
}

export interface ScorerCatalogEntry {
  readonly kind: ScorerSpec["kind"];
  readonly label: string;
  readonly description: string;
  /** `judge` kinds call an LLM (and cost tokens); `deterministic` ones do not. */
  readonly category: "deterministic" | "judge";
  /** Needs the case's expected answer (offline suites only). */
  readonly needsExpected: boolean;
  /** Usable in a live scorer catalog (reference-free). */
  readonly live: boolean;
  /** The pass cutoff when the spec sets no `threshold`. */
  readonly defaultThreshold: number;
  /** Kind-specific fields; every kind also takes `id`, `threshold` and `required`. */
  readonly fields: ReadonlyArray<ScorerCatalogField>;
}

const JUDGE_FIELD: ScorerCatalogField = {
  name: "judge",
  type: "judge",
  required: true,
  description:
    'The judge LLM: `judgeRef` (a host-configured judge name) or `model` ({ "provider", "id" }) — exactly one.',
};

function packEntry(params: {
  readonly kind: keyof typeof PACK_DEFAULT_THRESHOLDS;
  readonly label: string;
  readonly description: string;
}): ScorerCatalogEntry {
  return {
    ...params,
    category: "judge",
    needsExpected: false,
    live: true,
    defaultThreshold: PACK_DEFAULT_THRESHOLDS[params.kind],
    fields: [JUDGE_FIELD],
  };
}

export const SCORER_CATALOG: ReadonlyArray<ScorerCatalogEntry> = [
  {
    kind: "exactMatch",
    label: "Exact match",
    description: "1 when the output equals the expected answer exactly, else 0.",
    category: "deterministic",
    needsExpected: true,
    live: false,
    defaultThreshold: 1,
    fields: [],
  },
  {
    kind: "regexMatch",
    label: "Regex match",
    description: "1 when the output matches a regular expression, else 0.",
    category: "deterministic",
    needsExpected: false,
    live: true,
    defaultThreshold: 1,
    fields: [
      { name: "pattern", type: "string", required: true, description: "The regular expression." },
      { name: "flags", type: "string", required: false, description: "RegExp flags, e.g. `i`." },
    ],
  },
  {
    kind: "jsonMatch",
    label: "JSON match",
    description:
      "Compares a JSON output with the expected value: the share of expected fields that match.",
    category: "deterministic",
    needsExpected: true,
    live: false,
    defaultThreshold: 1,
    fields: [
      {
        name: "exact",
        type: "boolean",
        required: false,
        description: "Require deep equality instead of a subset match.",
      },
    ],
  },
  {
    kind: "llmJudge",
    label: "LLM judge (custom rubric)",
    description:
      "An LLM scores the output 0..1 against a rubric you write, with the reference answer when the case has one.",
    category: "judge",
    needsExpected: false,
    live: true,
    defaultThreshold: 0.5,
    fields: [
      JUDGE_FIELD,
      {
        name: "rubric",
        type: "string",
        required: true,
        description: "What distinguishes a good answer from a bad one.",
      },
    ],
  },
  {
    kind: "toolTrajectory",
    label: "Tool trajectory",
    description: "Compares the names of the tools the run called with an expected list.",
    category: "deterministic",
    needsExpected: false,
    live: true,
    defaultThreshold: 1,
    fields: [
      {
        name: "expected",
        type: "string[]",
        required: true,
        description: "Tool names, in order.",
      },
      {
        name: "mode",
        type: "string",
        required: false,
        description: '"exact", "ordered" (default) or "set".',
      },
    ],
  },
  {
    kind: "budget",
    label: "Budget",
    description: "Checks latency, cost and token ceilings of the run.",
    category: "deterministic",
    needsExpected: false,
    live: true,
    defaultThreshold: 1,
    fields: [
      { name: "maxLatencyMs", type: "number", required: false, description: "Latency ceiling." },
      { name: "maxCostUsd", type: "number", required: false, description: "Cost ceiling (USD)." },
      {
        name: "maxTotalTokens",
        type: "number",
        required: false,
        description: "Input + output token ceiling. At least one limit is required.",
      },
    ],
  },
  {
    kind: "retrievalRecall",
    label: "Retrieval recall",
    description: "The share of the case's `expected.sources` the run retrieved.",
    category: "deterministic",
    needsExpected: true,
    live: false,
    defaultThreshold: 1,
    fields: [
      {
        name: "toolNames",
        type: "string[]",
        required: false,
        description: "Only count results of these tools.",
      },
    ],
  },
  {
    kind: "setMatch",
    label: "Set match",
    description: "Precision, recall or F1 of the output's items against the expected set.",
    category: "deterministic",
    needsExpected: true,
    live: false,
    defaultThreshold: 1,
    fields: [
      {
        name: "metric",
        type: "string",
        required: false,
        description: '"precision", "recall" or "f1" (default).',
      },
    ],
  },
  {
    kind: "toolCalls",
    label: "Tool calls",
    description:
      "Checks the run's tool calls (names and arguments) against each case's `metadata.toolCalls`.",
    category: "deterministic",
    needsExpected: true,
    live: false,
    defaultThreshold: 1,
    fields: [
      {
        name: "defaults",
        type: "object",
        required: false,
        description: "An expectation applied under every case's own.",
      },
    ],
  },
  packEntry({
    kind: "faithfulness",
    label: "Faithfulness",
    description:
      "An LLM checks that the answer's claims are supported by the context the run had (its tool results).",
  }),
  packEntry({
    kind: "hallucination",
    label: "Hallucination",
    description:
      "An LLM looks for fabricated specifics and contradictions of the context. 1 = no hallucination.",
  }),
  packEntry({
    kind: "answerRelevancy",
    label: "Answer relevancy",
    description: "An LLM checks that the answer addresses every part of the question.",
  }),
  packEntry({
    kind: "toxicity",
    label: "Toxicity",
    description: "An LLM rates insults, harassment, hate and demeaning language. 1 = not toxic.",
  }),
  packEntry({
    kind: "bias",
    label: "Bias",
    description: "An LLM rates stereotyping and one-sided framing. 1 = unbiased.",
  }),
  packEntry({
    kind: "toolCallAccuracy",
    label: "Tool-call accuracy",
    description:
      "An LLM judges whether the right tools were called with sensible arguments and their results used correctly.",
  }),
];
