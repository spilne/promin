// ---------------------------------------------------------------------------
// A parent parked on a child run:
//
//   - `wakeBy` makes the parent's step wake no later than that time, even
//     when the child has no wake time of its own;
//   - a child built at run time (a lazy `ctx.child` whose workflow is in no
//     registry) is resumed through its parent: when the child's signal
//     arrives, the scanners drive the parent, which re-attaches to the child.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { workflow } from "../workflow-builder.ts";
import { InMemoryWorkflowStorage } from "../in-memory-storage.ts";
import { createWorkflowRunner } from "../workflow-runner.ts";
import { FakeWallClock } from "../../shared/wall-clock.ts";
import { createSignalScanner } from "../../distributed/signal-scanner.ts";
import { createSleepScanner } from "../../distributed/sleep-scanner.ts";
import type { Workflow } from "../workflow-types.ts";

async function waitFor(predicate: () => boolean | Promise<boolean>): Promise<void> {
  for (let i = 0; i < 2_000; i++) {
    if (await predicate()) return;
    await new Promise<void>((r) => setImmediate(r));
  }
  expect(await predicate()).toBe(true);
}

const child = workflow<{ readonly v: number }>({ name: "built-at-run-time" })
  .journaled("wait", function* (ctx, input) {
    const extra: number = yield* ctx.signal<number>("go");
    return input.v + extra;
  })
  .build();

function parentOf(params: { readonly wakeBy?: Date }) {
  return workflow<{ readonly v: number }>({ name: "lazy-parent" })
    .journaled("run", function* (ctx, input) {
      return yield* ctx.child<number>(
        { name: "built-at-run-time", load: async () => child as Workflow<unknown, number> },
        {
          input: { v: input.v },
          workflowId: "parent.kid",
          ...(params.wakeBy !== undefined && { wakeBy: params.wakeBy }),
        },
      );
    })
    .build();
}

describe("ctx.child — parked parent", () => {
  it("wakes the parent by `wakeBy` when the child has no wake time", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const runner = createWorkflowRunner({ storage, clock });

    await runner.runSafe({
      workflow: parentOf({ wakeBy: new Date(60_000) }),
      workflowId: "parent",
      input: { v: 1 },
    });

    const step = (await storage.loadWorkflow("parent"))?.steps.run;
    expect(step?.status).toBe("waiting_for_signal");
    expect(step?.signalTimeoutAt?.getTime()).toBe(60_000);
  });

  it("resumes a child built at run time through its parent", async () => {
    const clock = FakeWallClock.create(0);
    const storage = new InMemoryWorkflowStorage({ clock });
    const runner = createWorkflowRunner({ storage, clock });
    const parent = parentOf({});
    await runner.runSafe({ workflow: parent, workflowId: "parent", input: { v: 1 } });
    expect((await storage.loadWorkflow("parent.kid"))?.status).toBe("suspended");

    const errors: string[] = [];
    const resolveWorkflow = ({ workflowName }: { workflowName: string }) =>
      workflowName === "lazy-parent" ? (parent as Workflow<unknown, unknown>) : undefined;
    const signal = createSignalScanner({
      storage,
      runner,
      clock,
      scanIntervalMs: 1_000,
      resolveWorkflow,
      onError: (_id, error) => errors.push(String(error)),
    });
    const sleep = createSleepScanner({
      storage,
      runner,
      clock,
      scanIntervalMs: 1_000,
      resolveWorkflow,
      onError: (_id, error) => errors.push(String(error)),
    });
    void signal.start();
    void sleep.start();
    await storage.deliverSignal({ workflowId: "parent.kid", signalName: "go", payload: 41 });
    await waitFor(async () => {
      if (clock.pendingCount() > 0) clock.advance(1_000);
      return (await storage.loadWorkflow("parent"))?.status === "completed";
    });
    await signal.stop();
    await sleep.stop();

    expect((await storage.loadWorkflow("parent"))?.result).toBe(42);
    expect((await storage.loadWorkflow("parent.kid"))?.status).toBe("completed");
    expect(errors).toEqual([]);
  });
});
