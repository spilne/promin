import { describe, expect, it } from "bun:test";
import type { AgentTrace } from "@promin/agent";
import type { EvalOutput } from "../../types.ts";
import { checkToolCalls, toolCalls, type ObservedToolCall } from "../tool-calls.ts";

const calls = (...pairs: Array<[string, unknown?]>): ObservedToolCall[] =>
  pairs.map(([tool, args]) => ({ tool, args: args ?? {} }));

describe("checkToolCalls", () => {
  it("passes ordered calls with partial args and type placeholders", () => {
    const result = checkToolCalls({
      expectation: {
        calls: [
          { tool: "search", args: { query: "string" } },
          { tool: "book", args: { seats: 2 } },
        ],
      },
      actual: calls(
        ["search", { query: "rome", limit: 5 }],
        ["noop"],
        ["book", { seats: 2, note: "x" }],
      ),
    });
    expect(result).toEqual({ value: 1, failures: [] });
  });

  it("reports missing, arg mismatch and out of order", () => {
    const missing = checkToolCalls({
      expectation: { calls: [{ tool: "book" }] },
      actual: calls(["search"]),
    });
    expect(missing.failures).toEqual(["missing: book"]);

    const mismatch = checkToolCalls({
      expectation: { calls: [{ tool: "book", args: { seats: 2, city: "string" } }] },
      actual: calls(["book", { seats: 3 }]),
    });
    expect(mismatch.value).toBe(0);
    expect(mismatch.failures[0]).toBe(
      "arg mismatch: book (seats: expected 2, got 3, city: missing)",
    );

    const unordered = checkToolCalls({
      expectation: { calls: [{ tool: "a" }, { tool: "b" }] },
      actual: calls(["b"], ["a"]),
    });
    expect(unordered.failures[0]).toContain("out of order");
    expect(unordered.value).toBeCloseTo(2 / 3);
    expect(
      checkToolCalls({
        expectation: { calls: [{ tool: "a" }, { tool: "b" }], order: "any" },
        actual: calls(["b"], ["a"]),
      }).value,
    ).toBe(1);
  });

  it("exact order rejects extra calls; exact args reject extra keys", () => {
    const extra = checkToolCalls({
      expectation: { calls: [{ tool: "a" }], order: "exact" },
      actual: calls(["a"], ["b"]),
    });
    expect(extra.failures).toEqual(["extra: [b]"]);
    const exactArgs = checkToolCalls({
      expectation: { calls: [{ tool: "a", args: { x: 1 } }], args: "exact" },
      actual: calls(["a", { x: 1, y: 2 }]),
    });
    expect(exactArgs.failures[0]).toBe("arg mismatch: a (unexpected y)");
    const ignored = checkToolCalls({
      expectation: { calls: [{ tool: "a", args: { x: 1 } }], args: "ignore" },
      actual: calls(["a", { x: 9 }]),
    });
    expect(ignored.value).toBe(1);
  });

  it("checks none, forbidden and first", () => {
    expect(checkToolCalls({ expectation: { none: true }, actual: [] }).value).toBe(1);
    expect(checkToolCalls({ expectation: { none: true }, actual: calls(["a"]) }).failures).toEqual([
      "extra: expected no tool calls, got [a]",
    ]);
    expect(
      checkToolCalls({ expectation: { forbidden: ["drop"] }, actual: calls(["drop"], ["drop"]) })
        .failures,
    ).toEqual(["forbidden: drop was called 2×"]);
    expect(
      checkToolCalls({ expectation: { first: "auth" }, actual: calls(["read"]) }).failures,
    ).toEqual(["first: expected auth, got read"]);
  });
});

describe("toolCalls scorer", () => {
  function output(names: Array<[string, unknown]>): EvalOutput {
    const trace = {
      summary: { turns: 1 },
      turns: [
        {
          kind: "turn",
          children: [
            {
              kind: "assistant",
              seq: 1,
              content: null,
              toolCalls: names.map(([name, input], i) => ({
                kind: "tool-call",
                id: `c${i}`,
                name,
                input,
                callSeq: 1,
              })),
            },
          ],
        },
      ],
    } as unknown as AgentTrace;
    return { output: "ok", trace, metrics: { latencyMs: 1 } };
  }

  it("reads the case's expectation over the defaults", async () => {
    const scorer = toolCalls({ defaults: { forbidden: ["drop"] } });
    const score = await scorer.score({
      input: "q",
      output: output([["search", { q: "x" }]]),
      metadata: { toolCalls: { calls: [{ tool: "search", args: { q: "x" } }] } },
    });
    expect(score).toEqual({ scorerId: "toolCalls", value: 1 });
  });

  it("scores 0 without an expectation or a trace", async () => {
    const scorer = toolCalls();
    expect((await scorer.score({ input: "q", output: output([]) })).value).toBe(0);
    const noTrace = await toolCalls({ defaults: { none: true } }).score({
      input: "q",
      output: { output: "x", metrics: { latencyMs: 1 } },
    });
    expect(noTrace.reason).toContain("no trace");
  });
});
