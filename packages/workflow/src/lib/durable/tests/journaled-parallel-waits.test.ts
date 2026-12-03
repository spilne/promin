// ---------------------------------------------------------------------------
// A journaled step whose `ctx.parallel` branches park on different waits
// records every wait: the row's own fields hold the earliest deadline, so
// the sleep scanner wakes the step on time, and `waits` lists every wait,
// so the signal scanner wakes it on any of its signals. A branch that does
// not park runs to completion before the step suspends.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { workflow } from "../workflow-builder.ts";
import { InMemoryWorkflowStorage } from "../in-memory-storage.ts";
import { createWorkflowRunner, type WorkflowRunner } from "../workflow-runner.ts";
import { FakeWallClock } from "../../shared/wall-clock.ts";
import { createSignalScanner } from "../../distributed/signal-scanner.ts";
import { createSleepScanner } from "../../distributed/sleep-scanner.ts";
import type { Workflow } from "../workflow-types.ts";
import type { TaggedError } from "../../shared/tagged-error.ts";
import type { ApprovalDecision } from "../../signals/define-signal.ts";

async function waitFor(predicate: () => boolean | Promise<boolean>): Promise<void> {
  for (let i = 0; i < 2_000; i++) {
    if (await predicate()) return;
    await new Promise<void>((r) => setImmediate(r));
  }
  expect(await predicate()).toBe(true);
}

function scanners<I, O, E extends TaggedError>(params: {
  readonly storage: InMemoryWorkflowStorage;
  readonly runner: WorkflowRunner;
  readonly clock: FakeWallClock;
  readonly definition: Workflow<I, O, E>;
}): { stop: () => Promise<void> } {
  const resolveWorkflow = () => params.definition as unknown as Workflow<unknown, unknown>;
  const sleep = createSleepScanner({
    storage: params.storage,
    runner: params.runner,
    clock: params.clock,
    scanIntervalMs: 1_000,
    resolveWorkflow,
  });
  const signal = createSignalScanner({
    storage: params.storage,
    runner: params.runner,
    clock: params.clock,
    scanIntervalMs: 1_000,
    resolveWorkflow,
  });
  void sleep.start();
  void signal.start();
  return {
    stop: async () => {
      await sleep.stop();
      await signal.stop();
    },
  };
}

type Timed = { readonly ok: true; readonly value: ApprovalDecision } | { readonly ok: false };
type Gate = ApprovalDecision | Timed;

function describeGate(params: {
  readonly name: string;
  readonly outcome: Gate | undefined;
}): string {
  const { name, outcome } = params;
  if (outcome === undefined) return `${name} missing`;
  if ("approved" in outcome) return `${name} ${outcome.approved ? "approved" : "rejected"}`;
  return outcome.ok ? `${name} decided` : `${name} timed out`;
}

function twoGates(params: { readonly firstTimeoutMs?: number }) {
  return workflow<Record<string, never>>({ name: "two-gates" })
    .journaled("gates", function* (ctx) {
      const first =
        params.firstTimeoutMs === undefined
          ? ctx.approval("g1")
          : ctx.approval("g1", { timeout: params.firstTimeoutMs });
      const [g1, g2] = yield* ctx.parallel<Gate>([first, ctx.approval("g2")]);
      return {
        first: describeGate({ name: "g1", outcome: g1 }),
        second: describeGate({ name: "g2", outcome: g2 }),
      };
    })
    .build();
}

describe("ctx.parallel — branches parked on different waits", () => {
  it("records every wait, with the earliest deadline in the row's own fields", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const runner = createWorkflowRunner({ storage, clock });
    const wf = twoGates({ firstTimeoutMs: 60_000 });

    await runner.runSafe({ workflow: wf, workflowId: "rows", input: {} });

    const step = (await storage.loadWorkflow("rows"))?.steps.gates;
    expect(step?.status).toBe("waiting_for_signal");
    expect(step?.signalName).toBe("approve:g1");
    expect(step?.signalTimeoutAt?.getTime()).toBe(60_000);
    expect(step?.waits?.map((w) => w.signalName)).toEqual(["approve:g1", "approve:g2"]);
  });

  it("wakes the step on a signal that is not the row's own wait", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const runner = createWorkflowRunner({ storage, clock });
    const wf = twoGates({ firstTimeoutMs: 60_000 });
    await runner.runSafe({ workflow: wf, workflowId: "second", input: {} });
    const running = scanners({ storage, runner, clock, definition: wf });

    await storage.deliverSignal({
      workflowId: "second",
      signalName: "approve:g2",
      payload: { approved: true },
    });
    await waitFor(async () => {
      if (clock.pendingCount() > 0) clock.advance(1_000);
      const step = (await storage.loadWorkflow("second"))?.steps.gates;
      return step?.waits?.length === 1;
    });
    await running.stop();

    const step = (await storage.loadWorkflow("second"))?.steps.gates;
    expect(step?.signalName).toBe("approve:g1");
    expect(step?.waits?.map((w) => w.signalName)).toEqual(["approve:g1"]);
  });

  it("times out a gate while another gate without a deadline is still pending", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const runner = createWorkflowRunner({ storage, clock });
    const wf = twoGates({ firstTimeoutMs: 60_000 });
    await runner.runSafe({ workflow: wf, workflowId: "timeout", input: {} });
    const running = scanners({ storage, runner, clock, definition: wf });

    await waitFor(async () => {
      if (clock.pendingCount() > 0) clock.advance(1_000);
      const step = (await storage.loadWorkflow("timeout"))?.steps.gates;
      return step?.signalName === "approve:g2";
    });
    await storage.deliverSignal({
      workflowId: "timeout",
      signalName: "approve:g2",
      payload: { approved: true },
    });
    await waitFor(async () => {
      if (clock.pendingCount() > 0) clock.advance(1_000);
      return (await storage.loadWorkflow("timeout"))?.status === "completed";
    });
    await running.stop();

    expect((await storage.loadWorkflow("timeout"))?.result).toEqual({
      first: "g1 timed out",
      second: "g2 approved",
    });
  });

  it("finishes a branch that does not park before the step suspends", async () => {
    const storage = new InMemoryWorkflowStorage();
    const runner = createWorkflowRunner({ storage });
    let release!: () => void;
    const slow = new Promise<void>((r) => {
      release = r;
    });
    let finished = false;
    const wf = workflow<Record<string, never>>({ name: "park-and-work" })
      .journaled("both", function* (ctx) {
        return yield* ctx.parallel<ApprovalDecision | string>([
          ctx.approval("gate"),
          ctx.activity("work", async () => {
            await slow;
            finished = true;
            return "worked";
          }),
        ]);
      })
      .build();

    const run = runner.runSafe({ workflow: wf, workflowId: "both", input: {} });
    await new Promise((r) => setImmediate(r));
    expect((await storage.loadWorkflow("both"))?.status).not.toBe("suspended");
    release();
    await run;

    expect(finished).toBe(true);
    expect((await storage.loadWorkflow("both"))?.status).toBe("suspended");
  });
});
