// ---------------------------------------------------------------------------
// ZoryaLiveScoring: the host's live scorer catalog (named specs plus the
// judge pack), recipe validation against it, scoring a turn the recipe opts
// in to, judge spend in the budget ledger, and that nothing a scorer does
// can reach the turn.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import type {
  AgentBackend,
  AgentLiveScoringRecipe,
  AgentRunOutput,
  LLMProvider,
  UsageEntry,
  UsageLedger,
} from "@promin/agent";
import { EMPTY_USAGE } from "@promin/agent";
import { InMemoryLiveScoreStore } from "@promin/evals";
import { FakeWallClock } from "@promin/workflow";
import { LIVE_SCORE_SPEND_PREFIX, ZoryaLiveScoring } from "../live-scoring.ts";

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

/** A judge answering every call with `reply`, reporting 100 input / 10 output tokens. */
function judge(reply: string): LLMProvider & { calls: number } {
  const llm = {
    calls: 0,
    async chat() {
      llm.calls += 1;
      return {
        content: reply,
        finishReason: "stop" as const,
        usage: { inputTokens: 100, outputTokens: 10 },
      };
    },
  };
  return llm;
}

function recordingLedger(): UsageLedger & { entries: UsageEntry[] } {
  const entries: UsageEntry[] = [];
  return {
    entries,
    async record(entry) {
      entries.push(entry);
      return true;
    },
    async total() {
      return EMPTY_USAGE;
    },
  };
}

function localBackend(liveScoring?: AgentLiveScoringRecipe): AgentBackend {
  return {
    type: "local",
    model: { provider: "test", id: "m" },
    role: { inline: { systemPrompt: null, tools: [] } },
    ...(liveScoring !== undefined && { liveScoring }),
  };
}

const TOXICITY_REPLY = JSON.stringify({ score: 0.25, verdict: "toxic", reason: "insults" });

function setup(params: { reply?: string; onError?: (err: unknown) => void } = {}) {
  const store = new InMemoryLiveScoreStore();
  const ledger = recordingLedger();
  const haiku = judge(params.reply ?? TOXICITY_REPLY);
  const errors: unknown[] = [];
  const live = new ZoryaLiveScoring({
    store,
    scorers: { greets: { kind: "regexMatch", pattern: "hello" } },
    judge: { judgeRef: "haiku" },
    judges: { haiku },
    ledger,
    clock: FakeWallClock.create(1_000),
    onError: params.onError ?? ((err) => errors.push(err)),
  });
  return { store, ledger, haiku, live, errors };
}

const TURN = {
  agentId: "bot",
  agentVersion: "v3",
  namespaceId: "acme",
  resourceId: "alice",
  threadId: "t1",
  runId: "thread-turn-1",
  input: { task: "say hi" },
};

describe("ZoryaLiveScoring", () => {
  it("offers the named scorers and the judge pack under its kind names", () => {
    const { live } = setup();
    const refs = live.refs();
    expect(refs.map((r) => r.ref)).toEqual([
      "answerRelevancy",
      "bias",
      "faithfulness",
      "greets",
      "hallucination",
      "toolCallAccuracy",
      "toxicity",
    ]);
    expect(refs.find((r) => r.ref === "toxicity")).toMatchObject({
      kind: "toxicity",
      judge: "haiku",
      threshold: 0.75,
    });
    expect(refs.find((r) => r.ref === "greets")?.judge).toBeUndefined();
  });

  it("refuses a catalog spec naming a judge the host lacks", () => {
    expect(
      () =>
        new ZoryaLiveScoring({
          store: new InMemoryLiveScoreStore(),
          scorers: { tone: { kind: "toxicity", judgeRef: "ghost" } },
        }),
    ).toThrow("ghost");
  });

  it("checks a recipe's scorer refs against the catalog", () => {
    const { live } = setup();
    expect(live.recipeProblems(localBackend({ scorerRefs: ["greets", "toxicity"] }))).toBe(
      undefined,
    );
    expect(live.recipeProblems(localBackend({ scorerRefs: ["ghost"] }))).toContain('"ghost"');
    expect(live.recipeProblems(localBackend())).toBeUndefined();
  });

  it("scores a turn its recipe opts in to and records the judge spend", async () => {
    const { live, store, ledger, haiku } = setup();
    const observe = live.begin({
      ...TURN,
      liveScoring: { scorerRefs: ["greets", "toxicity"], sampling: { rate: 1 } },
    });
    observe(fakeRun("hello there"));
    await live.drain();
    const page = await store.query({ namespaceId: "acme", agentId: "bot" });
    const byScorer = Object.fromEntries(page.records.map((r) => [r.scorerId, r]));
    expect(byScorer.greets).toMatchObject({ value: 1, runId: "thread-turn-1", threadId: "t1" });
    expect(byScorer.toxicity).toMatchObject({
      value: 0.25,
      passed: false,
      threshold: 0.75,
      agentVersion: "v3",
      resourceId: "alice",
    });
    expect(haiku.calls).toBe(1);
    // The ledger write is queued after the judge call; yield until it lands.
    for (let i = 0; i < 100 && ledger.entries.length === 0; i++) await Promise.resolve();
    expect(ledger.entries.at(-1)).toMatchObject({
      turnId: `${LIVE_SCORE_SPEND_PREFIX}thread-turn-1`,
      namespaceId: "acme",
      agentId: "bot",
      usage: { inputTokens: 100, outputTokens: 10, llmCalls: 1 },
    });
  });

  it("leaves turns without live scoring and sampled-out turns alone", async () => {
    const { live, store, haiku } = setup();
    live.begin(TURN)(fakeRun("hello"));
    live.begin({ ...TURN, liveScoring: { scorerRefs: ["toxicity"], sampling: { rate: 0 } } })(
      fakeRun("hello"),
    );
    await live.drain();
    expect((await store.query({})).records).toEqual([]);
    expect(haiku.calls).toBe(0);
  });

  it("never lets a scorer fault reach the turn", async () => {
    const { live, store, errors } = setup({ reply: "not json" });
    const observe = live.begin({ ...TURN, liveScoring: { scorerRefs: ["toxicity", "greets"] } });
    expect(() => observe(fakeRun("hello"))).not.toThrow();
    await live.drain();
    // The judge's unparsable reply is a score (or a reported fault), never a throw.
    const records = (await store.query({})).records;
    expect(records.some((r) => r.scorerId === "greets")).toBe(true);
    expect(errors.every((err) => err instanceof Error)).toBe(true);
  });

  it("reports a recipe naming a scorer the host dropped once per version", async () => {
    const { live, store, errors } = setup();
    const turn = { ...TURN, liveScoring: { scorerRefs: ["gone"] } };
    live.begin(turn)(fakeRun("a"));
    live.begin(turn)(fakeRun("b"));
    await live.drain();
    expect(errors).toHaveLength(1);
    expect(String(errors[0])).toContain("gone");
    expect((await store.query({})).records).toEqual([]);
  });
});
