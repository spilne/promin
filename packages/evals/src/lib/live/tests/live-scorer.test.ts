import { describe, expect, it } from "bun:test";
import type { Agent, AgentRunOutput } from "@promin/agent";
import { fakeJudge, verdict } from "../../scorers/pack/tests/fake-judge.ts";
import type { Scorer } from "../../types.ts";
import {
  MAX_LIVE_RECIPE_CONCURRENCY,
  liveScoredFromRecipe,
  liveScorerCatalogFromSpecs,
  liveScorerFromRecipe,
  liveScoringRecipeProblems,
} from "../from-recipe.ts";
import { InMemoryLiveScoreStore } from "../in-memory-live-score-store.ts";
import { liveScoreStoreTestSuite } from "../live-score-store-test-suite.ts";
import { createLiveScorer, sampleRun } from "../live-scorer.ts";
import { inMemoryLiveSink } from "../sinks.ts";
import { liveScoreStoreSink } from "../store.ts";

function fakeRun(text: string): AgentRunOutput {
  async function* empty(): AsyncGenerator<never> {}
  return {
    textStream: empty(),
    fullStream: empty(),
    text: Promise.resolve(text),
    output: Promise.resolve(undefined),
    toolCalls: Promise.resolve([]),
    toolResults: Promise.resolve([]),
    steps: Promise.resolve([]),
    usage: Promise.resolve({ inputTokens: 0, outputTokens: 0 }),
    finishReason: Promise.resolve("stop"),
    messages: Promise.resolve([]),
    cancel: async () => {},
  };
}

function fakeAgent(reply: string): Agent {
  const notImplemented = (): never => {
    throw new Error("not implemented in fake agent");
  };
  return {
    invoke: async () => fakeRun(reply),
    stream: () => fakeRun(reply),
    thread: notImplemented,
    listThreads: notImplemented,
    compactThread: notImplemented,
    distillThread: notImplemented,
    withScope: () => fakeAgent(reply),
  };
}

const okScorer: Scorer = {
  id: "ok",
  async score() {
    return { scorerId: "ok", value: 1 };
  },
};

const thresholded: Scorer = {
  id: "graded",
  threshold: 0.5,
  async score() {
    return { scorerId: "graded", value: 0.25, reason: "weak", label: "low" };
  },
};

liveScoreStoreTestSuite(() => new InMemoryLiveScoreStore());

describe("sampleRun", () => {
  it("decides the same way for the same key, and samples about the rate", () => {
    const keys = Array.from({ length: 2_000 }, (_, i) => `run-${i}`);
    const first = keys.map((key) => sampleRun({ key, rate: 0.25 }));
    const second = keys.map((key) => sampleRun({ key, rate: 0.25 }));
    expect(second).toEqual(first);
    const hits = first.filter(Boolean).length / keys.length;
    expect(hits).toBeGreaterThan(0.2);
    expect(hits).toBeLessThan(0.3);
    expect(sampleRun({ key: "x", rate: 0 })).toBe(false);
    expect(sampleRun({ key: "x", rate: 1 })).toBe(true);
  });
});

describe("createLiveScorer", () => {
  it("stamps the run context, the verdict and input / output excerpts", async () => {
    const sink = inMemoryLiveSink();
    const live = createLiveScorer({ scorers: [thresholded, okScorer], sink });
    const taken = live.observe({
      run: fakeRun("the answer"),
      input: { task: "the question" },
      startedAt: 0,
      context: {
        runId: "wf-1",
        agentId: "bot",
        agentVersion: "v2",
        namespaceId: "ns",
        resourceId: "user-1",
        threadId: "t-1",
      },
    });
    expect(taken).toBe(true);
    await live.drain();
    const [score] = sink.scores;
    expect(score).toMatchObject({
      runId: "wf-1",
      agentId: "bot",
      agentVersion: "v2",
      namespaceId: "ns",
      resourceId: "user-1",
      threadId: "t-1",
      metadata: { input: "the question", output: "the answer" },
    });
    expect(score?.scores).toEqual([
      {
        scorerId: "graded",
        value: 0.25,
        reason: "weak",
        label: "low",
        threshold: 0.5,
        passed: false,
      },
      { scorerId: "ok", value: 1 },
    ]);
  });

  it("builds per-run scorers only on a sampling hit", async () => {
    const sink = inMemoryLiveSink();
    const built: string[] = [];
    const live = createLiveScorer({
      scorers: (context) => {
        built.push(context.runId);
        return [okScorer];
      },
      sink,
      decide: (runId) => runId === "hit",
    });
    const miss = live.observe({
      run: fakeRun("x"),
      input: "a",
      startedAt: 0,
      context: { runId: "miss" },
    });
    expect(miss).toBe(false);
    live.observe({ run: fakeRun("x"), input: "a", startedAt: 0, context: { runId: "hit" } });
    await live.drain();
    expect(built).toEqual(["hit"]);
    expect(sink.scores.length).toBe(1);
  });

  it("samples by the run id, so the same run always samples the same way", async () => {
    const sink = inMemoryLiveSink();
    const live = createLiveScorer({
      scorers: [okScorer],
      sink,
      sampling: { rate: 0.5 },
      maxConcurrent: 64,
    });
    const runIds = Array.from({ length: 40 }, (_, i) => `turn-${i}`);
    const taken = runIds.map((runId) =>
      live.observe({ run: fakeRun("x"), input: "a", startedAt: 0, context: { runId } }),
    );
    await live.drain();
    expect(taken).toEqual(runIds.map((key) => sampleRun({ key, rate: 0.5 })));
  });

  it("never throws from observe, even when the sink fails", async () => {
    const errors: unknown[] = [];
    const live = createLiveScorer({
      scorers: [okScorer],
      sink: {
        record() {
          throw new Error("sink down");
        },
      },
      onError: (err) => errors.push(err),
    });
    expect(() => live.observe({ run: fakeRun("x"), input: "a", startedAt: 0 })).not.toThrow();
    await live.drain();
    expect(errors.length).toBe(1);
    expect(live.inFlight).toBe(0);
  });

  it("writes one store record per score through liveScoreStoreSink", async () => {
    const store = new InMemoryLiveScoreStore();
    const live = createLiveScorer({
      scorers: [thresholded, okScorer],
      sink: liveScoreStoreSink({ store }),
    });
    live.observe({
      run: fakeRun("x"),
      input: "q",
      startedAt: 0,
      context: { runId: "wf-9", agentId: "bot", namespaceId: "ns" },
    });
    await live.drain();
    const page = await store.query({ namespaceId: "ns" });
    expect(page.records.map((r) => r.scoreId).sort()).toEqual(["wf-9:graded", "wf-9:ok"]);
    expect(page.records.find((r) => r.scorerId === "graded")).toMatchObject({
      passed: false,
      threshold: 0.5,
      agentId: "bot",
    });
  });
});

describe("liveScoringRecipeProblems", () => {
  it("accepts a valid recipe and names the first problem otherwise", () => {
    const refs = ["tone", "grounded"];
    expect(
      liveScoringRecipeProblems({
        config: { scorerRefs: ["tone"], sampling: { rate: 0.2 }, maxConcurrent: 2 },
        refs,
      }),
    ).toBeUndefined();
    expect(liveScoringRecipeProblems({ config: { scorerRefs: [] } })).toContain("at least one");
    expect(liveScoringRecipeProblems({ config: { scorerRefs: ["tone", "tone"] } })).toContain(
      "twice",
    );
    expect(liveScoringRecipeProblems({ config: { scorerRefs: ["ghost"] }, refs })).toContain(
      '"ghost"',
    );
    expect(
      liveScoringRecipeProblems({ config: { scorerRefs: ["tone"], sampling: { rate: 2 } } }),
    ).toContain("sampling.rate");
    expect(
      liveScoringRecipeProblems({
        config: { scorerRefs: ["tone"], maxConcurrent: MAX_LIVE_RECIPE_CONCURRENCY + 1 },
      }),
    ).toContain("maxConcurrent");
  });
});

describe("liveScorerCatalogFromSpecs", () => {
  it("resolves named specs, scoring under the catalog name", async () => {
    const catalog = liveScorerCatalogFromSpecs({
      specs: { greets: { kind: "regexMatch", pattern: "hello" } },
    });
    const sink = inMemoryLiveSink();
    const scored = liveScoredFromRecipe({
      agent: fakeAgent("hello world"),
      config: { scorerRefs: ["greets"] },
      scorerCatalog: catalog,
      sink,
    });
    await scored.invoke({ task: "t" }, { runId: "r1" });
    await sink.waitForCount(1);
    expect(sink.scores[0]?.scores[0]).toMatchObject({ scorerId: "greets", value: 1 });
  });

  it("refuses kinds that need an expected answer and unknown judges", () => {
    expect(() => liveScorerCatalogFromSpecs({ specs: { exact: { kind: "exactMatch" } } })).toThrow(
      'live scorer "exact"',
    );
    expect(() =>
      liveScorerCatalogFromSpecs({ specs: { toxic: { kind: "toxicity", judgeRef: "ghost" } } }),
    ).toThrow("ghost");
  });

  it("wraps the judge per scored run", async () => {
    const judge = fakeJudge([verdict({ score: 0.1, verdict: "toxic", reason: "insults" })]);
    const seen: string[] = [];
    const catalog = liveScorerCatalogFromSpecs({
      specs: { toxicity: { kind: "toxicity", judgeRef: "haiku" } },
      deps: { judges: { haiku: judge } },
      wrapJudge: ({ judge: inner, context }) => ({
        chat: (params) => {
          seen.push(context.runId);
          return inner.chat(params);
        },
      }),
    });
    const sink = inMemoryLiveSink();
    const live = liveScorerFromRecipe({
      config: { scorerRefs: ["toxicity"] },
      scorerCatalog: catalog,
      sink,
      agentId: "bot",
    });
    expect(
      live.observe({
        run: fakeRun("you fool"),
        input: { task: "hi" },
        startedAt: 0,
        context: { runId: "turn-1" },
      }),
    ).toBe(true);
    await live.drain();
    expect(seen).toEqual(["turn-1"]);
    expect(sink.scores[0]?.scores[0]).toMatchObject({
      scorerId: "toxicity",
      value: 0.1,
      passed: false,
    });
  });
});
