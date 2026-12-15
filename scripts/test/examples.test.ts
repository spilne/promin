import { triageTicket } from "../../examples/app-support.ts";
import { reviewDraft } from "../../examples/app-approval.ts";
import { replayOrder } from "../../examples/app-sqlite.ts";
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

test("support routes the ticket and an agent confirms it", async () => {
  expect(await triageTicket()).toEqual({
    team: "billing",
    answer: "I sent your invoice question to billing.",
  });
});

test("the simulated publisher only writes after approval", async () => {
  expect((await reviewDraft(false)).outbox).toEqual([]);
  expect(await reviewDraft(true)).toEqual({
    answer: "Published.",
    outbox: ["Office hours start Monday."],
    events: ["stop"],
  });
});

test("reopening SQLite replays both steps with independent runs of the example", async () => {
  for (const value of await Promise.all([replayOrder(), replayOrder()]))
    expect(value).toEqual({ result: "shipped reservation-1042", executions: 2 });
});
