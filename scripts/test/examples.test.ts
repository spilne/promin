import { expect, test } from "bun:test";
import { evaluateCalculator } from "../../examples/agent-eval.ts";
import { double } from "../../examples/docs-workflow.ts";

test("the embedded in-memory workflow executes its documented result", async () => {
  expect(await double(21)).toBe(42);
  expect(await double(0)).toBe(0);
});

test("the embedded offline agent eval passes every case on both scorers", async () => {
  const summary = await evaluateCalculator();
  expect(summary.totalCases).toBe(2);
  expect(summary.passRate).toBe(1);
  expect(Object.keys(summary.perScorer).sort()).toEqual(["exactMatch", "toolTrajectory"]);
});
