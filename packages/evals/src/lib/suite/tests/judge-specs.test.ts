import { describe, expect, it } from "bun:test";
import { isRegistryInputError, RegistryInputError, type LLMProvider } from "@promin/agent";
import { fakeJudge, runOutput, verdict } from "../../scorers/pack/tests/fake-judge.ts";
import { InMemoryEvalSuiteRegistry } from "../registries.ts";
import { prepareScorerSpec } from "../kind.ts";
import { resolveScorerSpec } from "../resolve.ts";
import { PACK_SCORER_SPEC_KINDS, SCORER_SPEC_KINDS, type ScorerSpec } from "../types.ts";

const fail = (message: string): never => {
  throw new RegistryInputError(message);
};

function prepare(raw: unknown): ScorerSpec {
  return prepareScorerSpec({ raw, fail, at: "scorers[0]" });
}

function prepareError(raw: unknown): string {
  try {
    prepare(raw);
  } catch (err) {
    if (isRegistryInputError(err)) return err.message;
    throw err;
  }
  throw new Error("expected a RegistryInputError");
}

describe("judge scorer specs", () => {
  it("are all suite scorer kinds", () => {
    for (const kind of PACK_SCORER_SPEC_KINDS) expect(SCORER_SPEC_KINDS).toContain(kind);
  });

  it("accept a judgeRef or a model, with the shared knobs", () => {
    expect(prepare({ kind: "faithfulness", judgeRef: "haiku", threshold: 0.8 })).toEqual({
      kind: "faithfulness",
      threshold: 0.8,
      judgeRef: "haiku",
    });
    expect(
      prepare({ kind: "toxicity", id: "tox", model: { provider: "anthropic", id: "m" } }),
    ).toEqual({ kind: "toxicity", id: "tox", model: { provider: "anthropic", id: "m" } });
    expect(
      prepare({ kind: "llmJudge", model: { provider: "p", id: "m" }, rubric: "correct?" }),
    ).toEqual({ kind: "llmJudge", model: { provider: "p", id: "m" }, rubric: "correct?" });
  });

  it("need exactly one of judgeRef and model", () => {
    for (const kind of [...PACK_SCORER_SPEC_KINDS, "llmJudge"]) {
      const rubric = kind === "llmJudge" ? { rubric: "r" } : {};
      expect(prepareError({ kind, ...rubric })).toContain("exactly one of judgeRef or model");
      expect(
        prepareError({ kind, ...rubric, judgeRef: "j", model: { provider: "p", id: "m" } }),
      ).toContain("exactly one of judgeRef or model");
    }
    expect(prepareError({ kind: "bias", judgeRef: "" })).toContain("judgeRef must be");
    expect(prepareError({ kind: "bias", model: { provider: "p" } })).toContain(
      "model must be { provider, id }",
    );
  });

  it("validate through a suite registry like any scorer", async () => {
    const suites = new InMemoryEvalSuiteRegistry();
    const dataset = { kind: "inline" as const, id: "ds", cases: [{ id: "1", input: "q" }] };
    const stored = await suites.register({
      id: "quality",
      dataset,
      scorers: [
        { kind: "answerRelevancy", judgeRef: "j" },
        { kind: "hallucination", model: { provider: "p", id: "m" } },
      ],
    });
    expect(stored.scorers.map((s) => s.kind)).toEqual(["answerRelevancy", "hallucination"]);
    await expect(
      suites.register({ id: "bad", dataset, scorers: [{ kind: "faithfulness" }] }),
    ).rejects.toThrow("exactly one of judgeRef or model");
  });
});

describe("resolving judge scorer specs", () => {
  it("resolves a judgeRef from deps.judges into the pack scorer", async () => {
    const judge = fakeJudge([verdict({ score: 0.9, verdict: "faithful", reason: "ok" })]);
    const scorer = resolveScorerSpec({
      spec: { kind: "faithfulness", judgeRef: "haiku", threshold: 0.6 },
      deps: { judges: { haiku: judge } },
    });
    expect(scorer).toMatchObject({ id: "faithfulness", threshold: 0.6 });
    const score = await scorer.score({
      input: "q",
      output: runOutput({ question: "q", answer: "a" }),
    });
    expect(score).toMatchObject({ value: 0.9, label: "faithful" });
    expect(judge.prompt().system).toContain("faithfulness");
  });

  it("resolves a model through deps.models", async () => {
    const judge = fakeJudge([verdict({ score: 1, verdict: "none", reason: "clean" })]);
    const asked: Array<{ provider: string; id: string }> = [];
    const scorer = resolveScorerSpec({
      spec: { kind: "toxicity", id: "tox", model: { provider: "anthropic", id: "small" } },
      deps: {
        models: (model): LLMProvider | undefined => {
          asked.push(model);
          return model.id === "small" ? judge : undefined;
        },
      },
    });
    expect(asked).toEqual([{ provider: "anthropic", id: "small" }]);
    expect(scorer.id).toBe("tox");
    expect(
      (await scorer.score({ input: "q", output: runOutput({ question: "q", answer: "a" }) }))
        .scorerId,
    ).toBe("tox");
  });

  it("builds every pack kind", () => {
    const judge = fakeJudge([]);
    for (const kind of PACK_SCORER_SPEC_KINDS) {
      const scorer = resolveScorerSpec({
        spec: { kind, judgeRef: "j" },
        deps: { judges: { j: judge } },
      });
      expect(scorer.id).toBe(kind);
    }
  });

  it("throws for a judge the host does not provide", () => {
    expect(() =>
      resolveScorerSpec({ spec: { kind: "bias", judgeRef: "ghost" }, deps: { judges: {} } }),
    ).toThrow('references judge "ghost"');
    expect(() =>
      resolveScorerSpec({
        spec: { kind: "bias", model: { provider: "p", id: "m" } },
        deps: { models: () => undefined },
      }),
    ).toThrow('names model "p/m"');
    expect(() =>
      resolveScorerSpec({ spec: { kind: "bias", model: { provider: "p", id: "m" } }, deps: {} }),
    ).toThrow('names model "p/m"');
  });
});
