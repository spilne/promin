import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";

import { LLMTimeoutError } from "../../adapters/llm-http.ts";
import { fakeFetch, hangingResponse, jsonResponse } from "../../adapters/tests/fake-fetch.ts";
import { decideWithRetry, DecisionFailedError } from "../decide-with-retry.ts";
import { createSystemOneDecisionProvider, type SystemOneOptions } from "../system-one-provider.ts";
import { DecisionAnswerError, type DecisionProvider, type DecisionRequest } from "../types.ts";

const questions = {
  team: {
    type: "choice",
    instructions: "Which team?",
    options: [{ name: "billing" }, { name: "tech" }],
  },
  urgency: {
    type: "score",
    instructions: "How urgent?",
    levels: ["low", "mid", "high"],
  },
  refund: { type: "yesno", instructions: "Refund?" },
} as const;

const request: DecisionRequest = {
  state: { ticket: "charged twice" },
  questions,
};

const wireResponse = {
  model: "tev1-0.3",
  answers: {
    team: {
      type: "choice",
      choice: "billing",
      confidence: 0.9,
      probabilities: { billing: 0.9, tech: 0.1 },
    },
    urgency: {
      type: "score",
      score: 1.5,
      confidence: 0.6,
      legend: { "0": "low", "1": "mid", "2": "high" },
      probabilities: { "0": 0.1, "1": 0.3, "2": 0.6 },
    },
    refund: { type: "noul", noul: 0.97 },
  },
  usage: { input_tokens: 42, output_tokens: 0 },
};

function providerOptions(fetch: NonNullable<SystemOneOptions["fetch"]>): SystemOneOptions {
  return { baseUrl: "http://localhost:11434/", model: "tev1", apiKey: "k", fetch };
}

async function waitUntil(condition: () => boolean): Promise<void> {
  for (let attempt = 0; attempt < 1_000 && !condition(); attempt++) {
    await Promise.resolve();
  }
  if (!condition()) throw new Error("condition was not observed");
}

describe("System One decision provider", () => {
  it("maps a request to the wire format", async () => {
    const { fetch, requests } = fakeFetch(() => jsonResponse(wireResponse));

    await createSystemOneDecisionProvider(providerOptions(fetch)).decide(request);

    expect(requests[0]!.url).toBe("http://localhost:11434/v1/systemone");
    expect(requests[0]!.body).toEqual({
      model: "tev1",
      state: { ticket: "charged twice" },
      questions: {
        team: {
          type: "choice",
          instructions: "Which team?",
          criteria: { billing: null, tech: null },
        },
        urgency: {
          type: "score",
          instructions: "How urgent?",
          criteria: ["low", "mid", "high"],
        },
        refund: { type: "noul", instructions: "Refund?" },
      },
    });
  });

  it("maps the response to checked answers", async () => {
    const { fetch } = fakeFetch(() => jsonResponse(wireResponse));

    await expect(
      createSystemOneDecisionProvider(providerOptions(fetch)).decide(request),
    ).resolves.toEqual({
      answers: {
        team: {
          choice: "billing",
          probability: 0.9,
          probabilities: { billing: 0.9, tech: 0.1 },
          confidence: 0.9,
          probabilitySource: "model",
        },
        urgency: {
          score: 1.5,
          normalized: 0.75,
          probabilities: [0.1, 0.3, 0.6],
          confidence: 0.6,
          probabilitySource: "model",
        },
        refund: { yes: 0.97, probabilitySource: "model" },
      },
      model: "tev1-0.3",
      usage: { inputTokens: 42, outputTokens: 0 },
    });
  });

  it("sends authorization only when a key is configured", async () => {
    const authorizations: Array<string | null> = [];
    const fetch: NonNullable<SystemOneOptions["fetch"]> = async (_url, init) => {
      authorizations.push(new Headers(init.headers).get("authorization"));
      return jsonResponse(wireResponse);
    };

    await createSystemOneDecisionProvider(providerOptions(fetch)).decide(request);
    await createSystemOneDecisionProvider({
      baseUrl: "http://localhost:11434",
      model: "tev1",
      fetch,
    }).decide(request);

    expect(authorizations).toEqual(["Bearer k", null]);
  });

  it("rejects a malformed response", async () => {
    const malformed = {
      ...wireResponse,
      answers: {
        ...wireResponse.answers,
        team: { ...wireResponse.answers.team, choice: "sales" },
      },
    };
    const { fetch } = fakeFetch(() => jsonResponse(malformed));

    await expect(
      createSystemOneDecisionProvider(providerOptions(fetch)).decide(request),
    ).rejects.toBeInstanceOf(DecisionAnswerError);
  });

  it("rejects usage that is not a token count instead of spending NaN", async () => {
    for (const usage of [{}, { prompt_tokens: 42 }, { input_tokens: "42" }, { input_tokens: -1 }]) {
      const { fetch } = fakeFetch(() => jsonResponse({ ...wireResponse, usage }));

      await expect(
        createSystemOneDecisionProvider(providerOptions(fetch)).decide(request),
      ).rejects.toBeInstanceOf(DecisionAnswerError);
    }
  });

  it("names a missing answer as an invalid answer", async () => {
    const { urgency: _omitted, ...answers } = wireResponse.answers;
    const { fetch } = fakeFetch(() => jsonResponse({ ...wireResponse, answers }));

    const error = await createSystemOneDecisionProvider(providerOptions(fetch))
      .decide(request)
      .catch((caught: unknown) => caught);

    expect(error).toBeInstanceOf(DecisionAnswerError);
    expect(String(error)).toContain('"urgency"');
    expect((error as DecisionAnswerError).usage).toEqual({ inputTokens: 42, outputTokens: 0 });
  });

  it("rejects an answer of the wrong type for its question", async () => {
    const answers = { ...wireResponse.answers, refund: { type: "score", score: 1 } };
    const { fetch } = fakeFetch(() => jsonResponse({ ...wireResponse, answers }));

    await expect(
      createSystemOneDecisionProvider(providerOptions(fetch)).decide(request),
    ).rejects.toThrow('question "refund": expected a noul answer, got score');
  });

  it("keeps credentials in the server URL out of error messages", async () => {
    const { fetch } = fakeFetch(() => {
      throw new TypeError("fetch failed");
    });

    const error = await createSystemOneDecisionProvider({
      baseUrl: "http://user:secret@decisions.example?token=t0ken",
      model: "tev1",
      fetch,
    })
      .decide(request)
      .catch((caught: unknown) => caught);

    expect(String(error)).toContain("decisions.example");
    expect(String(error)).not.toContain("secret");
    expect(String(error)).not.toContain("t0ken");
  });

  it("times out a server that never answers", async () => {
    const clock = FakeWallClock.create(0);
    const { fetch } = fakeFetch(hangingResponse);
    const pending = createSystemOneDecisionProvider({
      ...providerOptions(fetch),
      clock,
      timeoutMs: 1_000,
    })
      .decide(request)
      .catch((error: unknown) => error);

    await waitUntil(() => clock.pendingCount() > 0);
    clock.advance(1_000);

    expect(await pending).toBeInstanceOf(LLMTimeoutError);
  });
});

/** A valid result for `request`, as System One would map it. */
async function scriptedAnswer() {
  const { fetch } = fakeFetch(() => jsonResponse(wireResponse));
  return createSystemOneDecisionProvider(providerOptions(fetch)).decide(request);
}

describe("decideWithRetry", () => {
  it("retries a transient failure, then gives up naming the server", async () => {
    const clock = FakeWallClock.create(0);
    let calls = 0;
    const { fetch } = fakeFetch(() => {
      calls += 1;
      throw new TypeError("fetch failed");
    });
    const inner = createSystemOneDecisionProvider({
      baseUrl: "http://127.0.0.1:1",
      model: "tev1",
      fetch,
      clock,
    });
    let failures = 0;
    const provider: DecisionProvider = {
      async decide(nextRequest) {
        try {
          return await inner.decide(nextRequest);
        } catch (error) {
          failures += 1;
          throw error;
        }
      },
    };
    const pending = decideWithRetry({ provider, request, clock }).catch((error: unknown) => error);

    await waitUntil(() => failures === 1 && clock.pendingCount() > 0);
    clock.advance(250);
    await waitUntil(() => failures === 2 && clock.pendingCount() > 0);
    clock.advance(500);
    const error = await pending;

    expect(calls).toBe(3);
    expect(String(error)).toContain("http://127.0.0.1:1");
  });

  it("does not retry a 400", async () => {
    const clock = FakeWallClock.create(0);
    let calls = 0;
    const { fetch } = fakeFetch(() => {
      calls += 1;
      return jsonResponse({ detail: "bad request" }, { status: 400 });
    });
    const provider = createSystemOneDecisionProvider({
      baseUrl: "http://localhost:11434",
      model: "tev1",
      fetch,
      clock,
    });

    await expect(decideWithRetry({ provider, request, clock })).rejects.toThrow("400");
    expect(calls).toBe(1);
  });

  it("stops waiting when the request is aborted", async () => {
    const clock = FakeWallClock.create(0);
    const abort = new AbortController();
    let calls = 0;
    const { fetch } = fakeFetch(() => {
      calls += 1;
      throw new TypeError("fetch failed");
    });
    const inner = createSystemOneDecisionProvider({
      baseUrl: "http://localhost:11434",
      model: "tev1",
      fetch,
      clock,
    });
    let failures = 0;
    const provider: DecisionProvider = {
      async decide(nextRequest) {
        try {
          return await inner.decide(nextRequest);
        } catch (error) {
          failures += 1;
          throw error;
        }
      },
    };
    const pending = decideWithRetry({
      provider,
      request: { ...request, signal: abort.signal },
      clock,
    });

    // Parked in the backoff wait after the first failure.
    await waitUntil(() => failures === 1 && clock.pendingCount() === 1);
    abort.abort(new Error("cancelled"));

    await expect(pending).rejects.toThrow("cancelled");
    expect(calls).toBe(1);
    expect(clock.pendingCount()).toBe(0);
  });

  it("makes no call when the request is already aborted", async () => {
    const clock = FakeWallClock.create(0);
    const abort = new AbortController();
    abort.abort(new Error("cancelled"));
    let calls = 0;
    const provider: DecisionProvider = {
      async decide() {
        calls += 1;
        throw new Error("unreachable");
      },
    };

    await expect(
      decideWithRetry({ provider, request: { ...request, signal: abort.signal }, clock }),
    ).rejects.toThrow("cancelled");
    expect(calls).toBe(0);
  });

  it("calls once when no retries are allowed", async () => {
    const clock = FakeWallClock.create(0);
    let calls = 0;
    const provider: DecisionProvider = {
      async decide() {
        calls += 1;
        throw new TypeError("fetch failed");
      },
    };

    await expect(decideWithRetry({ provider, request, clock, attempts: 0 })).rejects.toThrow(
      "fetch failed",
    );
    expect(calls).toBe(1);
  });

  it("never retries an invalid answer, whatever its question is named", async () => {
    const clock = FakeWallClock.create(0);
    let calls = 0;
    const provider: DecisionProvider = {
      async decide() {
        calls += 1;
        throw new DecisionAnswerError('Invalid answer for question "quota_ok": is_overloaded');
      },
    };

    await expect(decideWithRetry({ provider, request, clock })).rejects.toBeInstanceOf(
      DecisionFailedError,
    );
    expect(calls).toBe(1);
  });

  it("waits as long as a rate limit's Retry-After asks", async () => {
    const clock = FakeWallClock.create(0);
    let calls = 0;
    const { fetch } = fakeFetch(() => {
      calls += 1;
      return calls === 1
        ? jsonResponse({ detail: "slow down" }, { status: 429, headers: { "retry-after": "30" } })
        : jsonResponse(wireResponse);
    });
    const inner = createSystemOneDecisionProvider({
      baseUrl: "http://localhost:11434",
      model: "tev1",
      fetch,
      clock,
    });
    let failures = 0;
    const provider: DecisionProvider = {
      async decide(nextRequest) {
        try {
          return await inner.decide(nextRequest);
        } catch (error) {
          failures += 1;
          throw error;
        }
      },
    };
    const pending = decideWithRetry({ provider, request, clock });

    await waitUntil(() => failures === 1 && clock.pendingCount() === 1);
    clock.advance(29_999);
    expect(calls).toBe(1);
    clock.advance(1);
    const result = await pending;

    expect(calls).toBe(2);
    expect(result.calls).toBe(2);
  });

  it("reports every call and the tokens rejected answers spent", async () => {
    const clock = FakeWallClock.create(0);
    let calls = 0;
    const provider: DecisionProvider = {
      async decide() {
        calls += 1;
        if (calls === 1) throw new TypeError("fetch failed");
        return { ...(await scriptedAnswer()), usage: { inputTokens: 10, outputTokens: 2 } };
      },
    };
    const pending = decideWithRetry({ provider, request, clock });
    await waitUntil(() => calls === 1 && clock.pendingCount() === 1);
    clock.advance(250);
    const result = await pending;
    expect(result.calls).toBe(2);
    expect(result.usage).toEqual({ inputTokens: 10, outputTokens: 2 });

    const rejecting: DecisionProvider = {
      async decide() {
        throw new DecisionAnswerError("bad", { usage: { inputTokens: 1200, outputTokens: 30 } });
      },
    };
    const error = await decideWithRetry({ provider: rejecting, request, clock }).catch(
      (caught: unknown) => caught,
    );
    expect(error).toBeInstanceOf(DecisionFailedError);
    expect((error as DecisionFailedError).calls).toBe(1);
    expect((error as DecisionFailedError).usage).toEqual({ inputTokens: 1200, outputTokens: 30 });
  });
});
