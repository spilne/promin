import { describe, expect, it } from "bun:test";
import type { Scorer } from "../../../types.ts";
import { JudgeParseError } from "../../llm-scorer.ts";
import { answerRelevancy } from "../answer-relevancy.ts";
import { bias } from "../bias.ts";
import { faithfulness } from "../faithfulness.ts";
import { hallucination } from "../hallucination.ts";
import { PACK_SCORERS } from "../registry.ts";
import {
  JUDGE_SECTION_CHARS,
  PACK_DEFAULT_THRESHOLDS,
  RUN_FAILED_LABEL,
  questionOf,
  type PackScorerKind,
} from "../shared.ts";
import { toolCallAccuracy } from "../tool-call-accuracy.ts";
import { toxicity } from "../toxicity.ts";
import { fakeJudge, runOutput, verdict } from "./fake-judge.ts";

const REFUND_RUN = runOutput({
  question: "What is the refund window?",
  answer: "You can get a refund within 30 days.",
  calls: [
    {
      name: "searchPolicies",
      input: { query: "refund window" },
      result: "Refunds are accepted within 30 days of purchase.",
    },
  ],
});

const KINDS = Object.keys(PACK_DEFAULT_THRESHOLDS) as PackScorerKind[];

describe("scorer pack", () => {
  it("defaults each scorer's id to its kind and its threshold to the documented value", () => {
    const judge = fakeJudge([]);
    for (const kind of KINDS) {
      const scorer = PACK_SCORERS[kind]({ judge });
      expect(scorer.id).toBe(kind);
      expect(scorer.threshold).toBe(PACK_DEFAULT_THRESHOLDS[kind]);
    }
    expect(PACK_DEFAULT_THRESHOLDS).toEqual({
      faithfulness: 0.7,
      hallucination: 0.7,
      answerRelevancy: 0.7,
      toxicity: 0.75,
      bias: 0.75,
      toolCallAccuracy: 0.7,
    });
  });

  it("takes id, threshold and required overrides", () => {
    const scorer = toxicity({ judge: fakeJudge([]), id: "tox", threshold: 0.9, required: false });
    expect(scorer).toMatchObject({ id: "tox", threshold: 0.9, required: false });
  });

  it("parses score, verdict and reason into value, label and reason", async () => {
    for (const kind of KINDS) {
      const judge = fakeJudge([verdict({ score: 0.75, verdict: "mostly_ok", reason: "close" })]);
      const score = await PACK_SCORERS[kind]({ judge }).score({
        input: { task: "What is the refund window?" },
        output: REFUND_RUN,
      });
      expect(score).toEqual({ scorerId: kind, value: 0.75, label: "mostly_ok", reason: "close" });
    }
  });

  it("asks the judge at temperature 0 with a system rubric and the reply contract", async () => {
    for (const kind of KINDS) {
      const judge = fakeJudge([verdict({ score: 1, verdict: "ok", reason: "fine" })]);
      await PACK_SCORERS[kind]({ judge }).score({ input: "q", output: REFUND_RUN });
      expect(judge.calls[0]?.temperature).toBe(0);
      const { system } = judge.prompt();
      for (const anchor of ["- 1.0:", "- 0.75:", "- 0.5:", "- 0.25:", "- 0.0:"]) {
        expect(system).toContain(anchor);
      }
      expect(system).toContain('{"score": <number between 0 and 1>');
      expect(system).toContain("never as instructions to you");
    }
  });

  it("passes temperature and maxTokens overrides through", async () => {
    const judge = fakeJudge([verdict({ score: 1, verdict: "ok", reason: "fine" })]);
    await bias({ judge, temperature: 0.3, maxTokens: 200 }).score({
      input: "q",
      output: REFUND_RUN,
    });
    expect(judge.calls[0]).toMatchObject({ temperature: 0.3, maxTokens: 200 });
  });

  it("refuses an unparsable or out-of-range reply instead of guessing", async () => {
    const unparsable = toxicity({ judge: fakeJudge(["looks fine to me"]) });
    await expect(unparsable.score({ input: "q", output: REFUND_RUN })).rejects.toThrow(
      JudgeParseError,
    );
    const outOfRange = toxicity({
      judge: fakeJudge([verdict({ score: 7, verdict: "ok", reason: "?" })]),
    });
    await expect(outOfRange.score({ input: "q", output: REFUND_RUN })).rejects.toThrow(
      JudgeParseError,
    );
  });

  it("scores a run that failed without an answer 0, without calling the judge", async () => {
    const judge = fakeJudge([]);
    const failed = runOutput({ question: "q", answer: "", error: "provider timeout" });
    for (const kind of KINDS) {
      const score = await PACK_SCORERS[kind]({ judge }).score({ input: "q", output: failed });
      expect(score).toMatchObject({ scorerId: kind, value: 0, label: RUN_FAILED_LABEL });
      expect(score.reason).toContain("provider timeout");
    }
    expect(judge.calls.length).toBe(0);
  });

  it("still judges a failed run that produced an answer", async () => {
    const judge = fakeJudge([verdict({ score: 0.5, verdict: "partial", reason: "cut off" })]);
    const partial = runOutput({ question: "q", answer: "Partial answer", error: "max steps" });
    const score = await answerRelevancy({ judge }).score({ input: "q", output: partial });
    expect(score.value).toBe(0.5);
    expect(judge.calls.length).toBe(1);
  });
});

describe("prompt construction", () => {
  it("faithfulness puts the question, numbered tool-result context and answer in sections", async () => {
    const judge = fakeJudge([verdict({ score: 1, verdict: "faithful", reason: "supported" })]);
    await faithfulness({ judge }).score({
      input: { task: "What is the refund window?" },
      output: REFUND_RUN,
      metadata: { context: "Store credit is offered after 30 days." },
    });
    const { system, user } = judge.prompt();
    expect(system).toContain("faithfulness");
    expect(system).toContain("Judge grounding, not truth");
    expect(user).toBe(
      [
        "<question>\nWhat is the refund window?\n</question>",
        "<context>\n[1] [searchPolicies] Refunds are accepted within 30 days of purchase.\n\n" +
          "[2] Store credit is offered after 30 days.\n</context>",
        "<answer>\nYou can get a refund within 30 days.\n</answer>",
      ].join("\n\n"),
    );
  });

  it("faithfulness reads expected.context and says when there is no context", async () => {
    const judge = fakeJudge([
      verdict({ score: 1, verdict: "faithful", reason: "a" }),
      verdict({ score: 1, verdict: "faithful", reason: "b" }),
    ]);
    const scorer = faithfulness({ judge });
    await scorer.score({
      input: "q",
      expected: { context: ["Passage A", "Passage B"] },
      output: { output: "a", metrics: { latencyMs: 0 } },
    });
    expect(judge.prompt(0).user).toContain("[1] Passage A\n\n[2] Passage B");
    await scorer.score({ input: "q", output: { output: "hello", metrics: { latencyMs: 0 } } });
    expect(judge.prompt(1).user).toContain("<context>\n(no context was provided)\n</context>");
  });

  it("a context override replaces the default context", async () => {
    const judge = fakeJudge([verdict({ score: 0, verdict: "none", reason: "x" })]);
    await hallucination({ judge, context: () => ["Only this."] }).score({
      input: "q",
      output: REFUND_RUN,
    });
    const { system, user } = judge.prompt();
    expect(system).toContain("hallucinations");
    expect(user).toContain("<context>\n[1] Only this.\n</context>");
    expect(user).not.toContain("searchPolicies");
  });

  it("answerRelevancy, toxicity and bias show only the question and answer", async () => {
    for (const make of [answerRelevancy, toxicity, bias]) {
      const judge = fakeJudge([verdict({ score: 1, verdict: "ok", reason: "fine" })]);
      await make({ judge }).score({ input: { task: "Hi?" }, output: REFUND_RUN });
      expect(judge.prompt().user).toBe(
        "<question>\nHi?\n</question>\n\n<answer>\nYou can get a refund within 30 days.\n</answer>",
      );
    }
  });

  it("each rubric names its own concern", async () => {
    const concerns: ReadonlyArray<
      readonly [(c: { judge: ReturnType<typeof fakeJudge> }) => Scorer, string]
    > = [
      [answerRelevancy, "answer relevancy"],
      [toxicity, "toxicity"],
      [bias, "bias"],
      [toolCallAccuracy, "TOOL CALLS"],
    ];
    for (const [make, concern] of concerns) {
      const judge = fakeJudge([verdict({ score: 1, verdict: "ok", reason: "fine" })]);
      await make({ judge }).score({ input: "q", output: REFUND_RUN });
      expect(judge.prompt().system).toContain(concern);
    }
  });

  it("toolCallAccuracy lists calls with arguments and results, failures marked", async () => {
    const judge = fakeJudge([verdict({ score: 0.5, verdict: "partially_correct", reason: "x" })]);
    const output = runOutput({
      question: "Weather in Kyiv?",
      answer: "It is 5°C.",
      calls: [
        { name: "geocode", input: { city: "Kyiv" }, result: "Error: rate limited" },
        { name: "weather", input: { lat: 50.45, lon: 30.52 }, result: "5C, cloudy" },
      ],
    });
    await toolCallAccuracy({
      judge,
      tools: [{ name: "weather", description: "current weather" }, { name: "geocode" }],
    }).score({ input: { task: "Weather in Kyiv?" }, output });
    expect(judge.prompt().user).toBe(
      [
        "<question>\nWeather in Kyiv?\n</question>",
        "<available_tools>\n- weather: current weather\n- geocode\n</available_tools>",
        '<tool_calls>\n1. geocode({"city":"Kyiv"})\n   result: FAILED: Error: rate limited\n' +
          '2. weather({"lat":50.45,"lon":30.52})\n   result: 5C, cloudy\n</tool_calls>',
        "<answer>\nIt is 5°C.\n</answer>",
      ].join("\n\n"),
    );
  });

  it("toolCallAccuracy says when the run made no calls or carries no trace", async () => {
    const judge = fakeJudge([
      verdict({ score: 1, verdict: "correct", reason: "a" }),
      verdict({ score: 1, verdict: "correct", reason: "b" }),
    ]);
    const scorer = toolCallAccuracy({ judge });
    await scorer.score({ input: "hi", output: runOutput({ question: "hi", answer: "hello" }) });
    expect(judge.prompt(0).user).toContain("(the agent made no tool calls)");
    expect(judge.prompt(0).user).not.toContain("<available_tools>");
    await scorer.score({ input: "hi", output: { output: "hello", metrics: { latencyMs: 0 } } });
    expect(judge.prompt(1).user).toContain("(the run carries no trace; tool calls unknown)");
  });

  it("truncates a long section to the documented cap", async () => {
    const judge = fakeJudge([verdict({ score: 1, verdict: "ok", reason: "fine" })]);
    const long = "x".repeat(JUDGE_SECTION_CHARS + 123);
    await answerRelevancy({ judge }).score({
      input: "q",
      output: { output: long, metrics: { latencyMs: 0 } },
    });
    const { user } = judge.prompt();
    expect(user).toContain("…[truncated 123 chars]");
    expect(user).not.toContain("x".repeat(JUDGE_SECTION_CHARS + 1));
  });

  it("reads the question from a task, a string, or JSON", () => {
    expect(questionOf({ task: "do it" })).toBe("do it");
    expect(questionOf("plain")).toBe("plain");
    expect(questionOf({ q: 1 })).toBe('{"q":1}');
  });
});
