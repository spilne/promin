// ---------------------------------------------------------------------------
// Portable StepQueue test suite
//
// Usage:
//   import { stepQueueTestSuite } from "@promin/workflow/testing";
//   stepQueueTestSuite(
//     ({ maxDeliveries, clock }) => new InMemoryStepQueue({ maxDeliveries, clock }),
//     { fakeClock: true },
//   );
//
// The factory receives the queue options a case needs (`maxDeliveries`)
// and the case's clock; a factory that ignores `maxDeliveries` only fails
// the dead-letter cases. With `fakeClock`, the queue must take every time
// it compares from `clock` (claim, heartbeat and stale cutoffs), and the
// suite advances it instead of waiting; without it the suite waits real
// time and the queue may ignore `clock`.
//
// Lease fencing of `requeueStuck` is opt-in: pass `leaseFenced`, a factory
// for a queue wired to a lease store, plus that store:
//   stepQueueTestSuite(factory, {
//     leaseFenced: () => {
//       const leases = new InMemoryLeaderLeases();
//       return { queue: new InMemoryStepQueue({ leaderLeases: leases }), leases };
//     },
//   });
//
// Routing model: tasks declare `needs: string[]`; workers claim via
// `capabilities: string[]`. A task is claimable when `needs ⊆ capabilities`.
// Empty needs = unrestricted; empty capabilities = generalist (can only
// claim unrestricted tasks).
// ---------------------------------------------------------------------------

import { describe, it, expect } from "bun:test";
import { deadLetterError, type StepQueue, type StepQueueEnqueueParams } from "./step-queue.ts";
import { isStaleLeaseError, type LeaderLeaseStore } from "../scheduler/leader-lease.ts";
import { FakeWallClock } from "../shared/wall-clock.ts";

/** Queue options a conformance case asks the factory for. */
export interface StepQueueTestOptions {
  /** Deliveries before `requeueStuck` dead-letters a task. */
  maxDeliveries?: number;
  /**
   * The case's clock. Pass it to the queue when the suite runs with
   * `fakeClock`; the suite then moves time with `clock.advance()`.
   */
  clock: FakeWallClock;
}

/** A queue that fences `requeueStuck({ lease })` against `leases`. */
export interface LeaseFencedStepQueue {
  queue: StepQueue;
  leases: LeaderLeaseStore;
}

/** Opt-in conformance groups. */
export interface StepQueueTestSuiteOptions {
  /**
   * Run the `requeueStuck` lease-fencing cases against queues from this
   * factory. Each call should return an empty queue; lease keys are unique
   * per case, so the lease store may be shared.
   */
  leaseFenced?: () => LeaseFencedStepQueue | Promise<LeaseFencedStepQueue>;
  /**
   * The factory's queue takes all its time math from `options.clock`, so
   * cases that need time to pass advance that clock instead of waiting
   * real time. Leave unset for a queue that compares times with another
   * clock (e.g. a database's `NOW()`). Default: false.
   */
  fakeClock?: boolean;
}

export function stepQueueTestSuite(
  factory: (options: StepQueueTestOptions) => StepQueue | Promise<StepQueue>,
  suiteOptions: StepQueueTestSuiteOptions = {},
) {
  let queue: StepQueue;
  let clock = FakeWallClock.create(Date.now());

  async function getQueue(options: Omit<StepQueueTestOptions, "clock"> = {}): Promise<StepQueue> {
    clock = FakeWallClock.create(Date.now());
    queue = await factory({ ...options, clock });
    return queue;
  }

  /** Let `ms` pass for the current queue: on its clock, or in real time. */
  async function elapse(ms: number): Promise<void> {
    if (suiteOptions.fakeClock) clock.advance(ms);
    else await new Promise((r) => setTimeout(r, ms));
  }

  const task = (
    workflowId: string,
    stepName: string,
    extra: Partial<StepQueueEnqueueParams> = {},
  ): StepQueueEnqueueParams => ({ workflowId, stepName, input: {}, ...extra });

  describe("StepQueue conformance", () => {
    // -------------------------------------------------------------------
    // settled outcome — what the coordinator reads back with get()
    // -------------------------------------------------------------------

    describe("settled outcome", () => {
      it("complete records the result, step metadata and the claimer", async () => {
        const q = await getQueue();
        const id = await q.enqueue(task("wf-out-ok", "s"));
        const [claimed] = await q.claim({ workerId: "w-ok", limit: 1 });
        const settled = await q.complete({
          taskId: id,
          claimToken: claimed!.claimToken!,
          result: { v: 1 },
          durationMs: 12,
          stepMetadata: { matchCase: "a" },
        });
        expect(settled).toBe(true);
        const record = await q.get(id);
        expect(record!.status).toBe("completed");
        expect(record!.result).toEqual({ v: 1 });
        expect(record!.stepMetadata).toEqual({ matchCase: "a" });
        expect(record!.claimedBy).toBe("w-ok");
        expect(record!.durationMs).toBe(12);
      });

      it("fail records the error, its tag and step metadata", async () => {
        const q = await getQueue();
        const id = await q.enqueue(task("wf-out-fail", "s"));
        const [claimed] = await q.claim({ workerId: "w-fail", limit: 1 });
        const settled = await q.fail({
          taskId: id,
          claimToken: claimed!.claimToken!,
          error: "declined",
          errorTag: "PaymentDeclined",
          durationMs: 3,
          stepMetadata: { matchCase: "b" },
        });
        expect(settled).toBe(true);
        const record = await q.get(id);
        expect(record!.status).toBe("failed");
        expect(record!.error).toBe("declined");
        expect(record!.errorTag).toBe("PaymentDeclined");
        expect(record!.stepMetadata).toEqual({ matchCase: "b" });
      });

      it("a stale claim cannot settle the task, and the current claim's outcome stands", async () => {
        const q = await getQueue();
        const id = await q.enqueue(task("wf-out-stale", "s"));
        const [first] = await q.claim({ workerId: "w-a", limit: 1 });
        await elapse(60);
        await q.requeueStuck({ mode: "stale", olderThanMs: 50 });
        const [second] = await q.claim({ workerId: "w-b", limit: 1 });
        expect(second!.claimToken).not.toBe(first!.claimToken);

        expect(
          await q.complete({
            taskId: id,
            claimToken: second!.claimToken!,
            result: "b",
            durationMs: 1,
          }),
        ).toBe(true);
        // The zombie's late outcome, either way, is rejected.
        expect(
          await q.complete({
            taskId: id,
            claimToken: first!.claimToken!,
            result: "a",
            durationMs: 1,
          }),
        ).toBe(false);
        expect(
          await q.fail({ taskId: id, claimToken: first!.claimToken!, error: "a", durationMs: 1 }),
        ).toBe(false);
        const record = await q.get(id);
        expect(record!.status).toBe("completed");
        expect(record!.result).toBe("b");
        expect(record!.claimedBy).toBe("w-b");
      });
    });

    // -------------------------------------------------------------------
    // enqueue
    // -------------------------------------------------------------------

    describe("enqueue", () => {
      it("returns a task ID", async () => {
        const q = await getQueue();
        const id = await q.enqueue({
          workflowId: "wf-1",
          stepName: "step-a",
          input: { x: 1 },
        });
        expect(typeof id).toBe("string");
        expect(id.length).toBeGreaterThan(0);
      });

      it("carries deps, their declared order and the attempt timeout to the claim", async () => {
        const q = await getQueue();
        const id = await q.enqueue(
          task("wf-deps", "join", {
            deps: { zeta: { n: 1 }, alpha: "a" },
            dependsOn: ["zeta", "alpha"],
            timeoutMs: 2500,
          }),
        );
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(claimed!.deps).toEqual({ zeta: { n: 1 }, alpha: "a" });
        expect(claimed!.dependsOn).toEqual(["zeta", "alpha"]);
        expect(claimed!.timeoutMs).toBe(2500);
        const record = await q.get(id);
        expect(record!.dependsOn).toEqual(["zeta", "alpha"]);
      });

      it("defaults to no deps, no dependsOn and no timeout", async () => {
        const q = await getQueue();
        await q.enqueue(task("wf-nodeps", "root"));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(claimed!.deps).toEqual({});
        expect(claimed!.dependsOn).toEqual([]);
        expect(claimed!.timeoutMs).toBeUndefined();
      });

      it("is idempotent on (workflowId, stepName) while a prior task is pending", async () => {
        const q = await getQueue();
        const first = await q.enqueue({
          workflowId: "wf-idempo",
          stepName: "charge",
          input: { amount: 100 },
        });
        const second = await q.enqueue({
          workflowId: "wf-idempo",
          stepName: "charge",
          input: { amount: 999 },
        });
        expect(second).toBe(first);

        const m = await q.metrics({ since: new Date(Date.now() - 60_000) });
        expect(m.pending).toBe(1);
      });

      it("is idempotent while a prior task is claimed (running)", async () => {
        const q = await getQueue();
        const first = await q.enqueue({
          workflowId: "wf-idempo-running",
          stepName: "charge",
          input: {},
        });
        await q.claim({ workerId: "w-1", limit: 10 });

        const second = await q.enqueue({
          workflowId: "wf-idempo-running",
          stepName: "charge",
          input: {},
        });
        expect(second).toBe(first);
      });

      it("hands back a settled task until its outcome is consumed", async () => {
        const q = await getQueue();
        const first = await q.enqueue(task("wf-settled", "charge", { attempt: 1, run: 1 }));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.complete({
          taskId: claimed!.id,
          claimToken: claimed!.claimToken!,
          result: "ok",
          durationMs: 10,
        });

        // Unconsumed: a coordinator that adopts the run gets the same task,
        // and its outcome, back instead of dispatching again.
        expect(await q.enqueue(task("wf-settled", "charge", { attempt: 1 }))).toBe(first);
        const record = await q.get(first);
        expect(record).toMatchObject({ status: "completed", result: "ok", attempt: 1, run: 1 });
        expect(record!.consumedAt).toBeUndefined();
        expect(await q.claim({ workerId: "w-1", limit: 10 })).toHaveLength(0);
      });

      it("consume releases the slot once, and only for a settled task", async () => {
        const q = await getQueue();
        const id = await q.enqueue(task("wf-consume", "s"));
        // Pending and running tasks can't be consumed.
        expect(await q.consume({ taskId: id })).toBe(false);
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(await q.consume({ taskId: id })).toBe(false);
        await q.fail({ taskId: id, claimToken: claimed!.claimToken!, error: "x", durationMs: 1 });

        expect(await q.consume({ taskId: id })).toBe(true);
        expect(await q.consume({ taskId: id })).toBe(false);
        expect((await q.get(id))!.consumedAt).toBeInstanceOf(Date);
        expect(await q.consume({ taskId: "no-such-task" })).toBe(false);
        expect(await q.enqueue(task("wf-consume", "s"))).not.toBe(id);
      });

      it("snapshots only active settled task ids and cannot consume their replacements", async () => {
        const q = await getQueue();
        if (!q.settledTaskIds) return;
        const params = { workflowId: "wf-snapshot", stepNames: ["a", "c"] };
        const a = await q.enqueue(task(params.workflowId, "a"));
        await q.enqueue(task(params.workflowId, "b"));
        await q.enqueue(task(params.workflowId, "c"));
        const settle = async () => {
          for (const t of await q.claim({ workerId: "w", limit: 2, stepNames: ["a", "b"] })) {
            await q.complete({ taskId: t.id, claimToken: t.claimToken!, result: 1, durationMs: 1 });
          }
        };
        await settle();
        const ids = await q.settledTaskIds(params);
        expect(ids).toEqual([a]);
        expect(await q.consume({ taskId: a })).toBe(true);
        const replacement = await q.enqueue(task(params.workflowId, "a"));
        await settle();
        for (const taskId of ids) expect(await q.consume({ taskId })).toBe(false);
        expect(await q.settledTaskIds(params)).toEqual([replacement]);
      });

      it("consumeSettled consumes the settled tasks of the named steps only", async () => {
        const q = await getQueue();
        const a = await q.enqueue(task("wf-cs", "a"));
        const b = await q.enqueue(task("wf-cs", "b"));
        const c = await q.enqueue(task("wf-cs", "c"));
        for (const t of await q.claim({ workerId: "w-1", limit: 2, stepNames: ["a", "b"] })) {
          await q.complete({ taskId: t.id, claimToken: t.claimToken!, result: 1, durationMs: 1 });
        }

        expect(await q.consumeSettled({ workflowId: "wf-cs", stepNames: ["a", "c"] })).toBe(1);
        expect((await q.get(a))!.consumedAt).toBeInstanceOf(Date);
        expect((await q.get(b))!.consumedAt).toBeUndefined();
        // "c" is still pending: untouched.
        expect((await q.get(c))!.status).toBe("pending");
        expect(await q.enqueue(task("wf-cs", "a"))).not.toBe(a);
        expect(await q.enqueue(task("wf-cs", "b"))).toBe(b);
      });

      it("allows a fresh enqueue after the prior task completes and is consumed", async () => {
        const q = await getQueue();
        const first = await q.enqueue({
          workflowId: "wf-after-complete",
          stepName: "charge",
          input: {},
        });
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.complete({ taskId: claimed!.id, result: "ok", durationMs: 10 });
        await q.consume({ taskId: first });

        const second = await q.enqueue({
          workflowId: "wf-after-complete",
          stepName: "charge",
          input: {},
        });
        expect(second).not.toBe(first);

        const all = await q.claim({ workerId: "w-1", limit: 10 });
        expect(all).toHaveLength(1);
        expect(all[0]!.id).toBe(second);
      });

      it("allows a fresh enqueue after the prior task fails and is consumed", async () => {
        const q = await getQueue();
        const first = await q.enqueue({
          workflowId: "wf-after-fail",
          stepName: "charge",
          input: {},
        });
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.fail({ taskId: claimed!.id, error: "boom", durationMs: 5 });
        await q.consume({ taskId: first });

        const second = await q.enqueue({
          workflowId: "wf-after-fail",
          stepName: "charge",
          input: {},
        });
        expect(second).not.toBe(first);
      });

      it("dedupe is per (workflowId, stepName) — different steps don't collide", async () => {
        const q = await getQueue();
        const a = await q.enqueue({
          workflowId: "wf-scope",
          stepName: "charge",
          input: {},
        });
        const b = await q.enqueue({
          workflowId: "wf-scope",
          stepName: "ship",
          input: {},
        });
        const c = await q.enqueue({
          workflowId: "wf-other",
          stepName: "charge",
          input: {},
        });
        expect(new Set([a, b, c]).size).toBe(3);
      });
    });

    // -------------------------------------------------------------------
    // claim — subset semantics
    // -------------------------------------------------------------------

    describe("claim", () => {
      it("returns pending tasks and marks them running", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        await q.enqueue({ workflowId: "wf-1", stepName: "s2", input: {} });

        const tasks = await q.claim({ workerId: "w-1", limit: 10 });
        expect(tasks).toHaveLength(2);
        expect(tasks[0]!.status).toBe("running");
        expect(tasks[1]!.status).toBe("running");
      });

      it("respects limit", async () => {
        const q = await getQueue();
        for (let i = 0; i < 5; i++) {
          await q.enqueue({
            workflowId: "wf-1",
            stepName: `s${i}`,
            input: {},
          });
        }
        const tasks = await q.claim({ workerId: "w-1", limit: 2 });
        expect(tasks).toHaveLength(2);
      });

      it("returns empty when no pending tasks", async () => {
        const q = await getQueue();
        const tasks = await q.claim({ workerId: "w-1", limit: 10 });
        expect(tasks).toHaveLength(0);
      });

      it("worker with capabilities ⊇ needs claims the task", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "wf-1",
          stepName: "transcode",
          input: {},
          needs: ["gpu"],
        });
        const tasks = await q.claim({ workerId: "w-1", capabilities: ["gpu"], limit: 10 });
        expect(tasks).toHaveLength(1);
        expect(tasks[0]!.needs).toEqual(["gpu"]);
      });

      it("worker missing a required capability leaves the task pending", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "wf-1",
          stepName: "transcode",
          input: {},
          needs: ["gpu"],
        });
        const tasks = await q.claim({ workerId: "w-1", capabilities: ["cpu"], limit: 10 });
        expect(tasks).toHaveLength(0);

        // A later worker with the right capability can still claim it.
        const gpuClaim = await q.claim({ workerId: "w-1", capabilities: ["gpu"], limit: 10 });
        expect(gpuClaim).toHaveLength(1);
      });

      it("worker with superset of needs can still claim (extra caps don't block)", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "wf-1",
          stepName: "transcode",
          input: {},
          needs: ["gpu"],
        });
        const tasks = await q.claim({
          workerId: "w-1",
          capabilities: ["gpu", "h265", "large-ram"],
          limit: 10,
        });
        expect(tasks).toHaveLength(1);
      });

      it("tasks with no needs are claimable by any worker (including one with no caps)", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "wf-1",
          stepName: "decode",
          input: {},
        });
        const tasks = await q.claim({ workerId: "w-1", limit: 10 }); // no capabilities passed
        expect(tasks).toHaveLength(1);
      });

      it("worker with no capabilities cannot claim a task that has needs", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "wf-1",
          stepName: "transcode",
          input: {},
          needs: ["gpu"],
        });
        const tasks = await q.claim({ workerId: "w-1", limit: 10 }); // no capabilities passed
        expect(tasks).toHaveLength(0);
      });

      it("multi-need task requires ALL capabilities", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "wf-1",
          stepName: "composite",
          input: {},
          needs: ["gpu", "nvme"],
        });
        // Only one of two → no claim.
        const halfMatch = await q.claim({ workerId: "w-1", capabilities: ["gpu"], limit: 10 });
        expect(halfMatch).toHaveLength(0);
        // Both → claim succeeds.
        const fullMatch = await q.claim({
          workerId: "w-1",
          capabilities: ["gpu", "nvme"],
          limit: 10,
        });
        expect(fullMatch).toHaveLength(1);
      });
    });

    // -------------------------------------------------------------------
    // complete / fail
    // -------------------------------------------------------------------

    describe("complete / fail", () => {
      it("marks task as completed", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        const [task] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.complete({ taskId: task!.id, result: "done", durationMs: 100 });

        const more = await q.claim({ workerId: "w-1", limit: 10 });
        expect(more).toHaveLength(0);
      });

      it("marks task as failed", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        const [task] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.fail({ taskId: task!.id, error: "boom", durationMs: 50 });

        const more = await q.claim({ workerId: "w-1", limit: 10 });
        expect(more).toHaveLength(0);
      });
    });

    // -------------------------------------------------------------------
    // priority ordering
    // -------------------------------------------------------------------

    describe("priority ordering", () => {
      it("higher priority first", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "wf-1",
          stepName: "low",
          input: {},
          priority: 1,
        });
        await q.enqueue({
          workflowId: "wf-1",
          stepName: "high",
          input: {},
          priority: 10,
        });
        await q.enqueue({
          workflowId: "wf-1",
          stepName: "mid",
          input: {},
          priority: 5,
        });

        const tasks = await q.claim({ workerId: "w-1", limit: 3 });
        expect(tasks[0]!.stepName).toBe("high");
        expect(tasks[1]!.stepName).toBe("mid");
        expect(tasks[2]!.stepName).toBe("low");
      });

      it("FIFO within same priority", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-1", stepName: "first", input: {} });
        await q.enqueue({ workflowId: "wf-1", stepName: "second", input: {} });

        const tasks = await q.claim({ workerId: "w-1", limit: 2 });
        expect(tasks[0]!.stepName).toBe("first");
        expect(tasks[1]!.stepName).toBe("second");
      });
    });

    // -------------------------------------------------------------------
    // requeueStuck
    // -------------------------------------------------------------------

    describe("requeueStuck", () => {
      it("requeues stale tasks by staleTimeoutMs", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        await q.claim({ workerId: "w-1", limit: 1 });

        await elapse(10);
        const { requeued } = await q.requeueStuck({ mode: "stale", olderThanMs: 1 });
        expect(requeued).toBe(1);

        const tasks = await q.claim({ workerId: "w-1", limit: 1 });
        expect(tasks).toHaveLength(1);
        expect(tasks[0]!.status).toBe("running");
      });

      it("does not requeue tasks within timeout", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        await q.claim({ workerId: "w-1", limit: 1 });

        const { requeued } = await q.requeueStuck({ mode: "stale", olderThanMs: 600_000 });
        expect(requeued).toBe(0);
      });

      it("heartbeat prevents premature requeue", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        const [task] = await q.claim({ workerId: "w-1", limit: 1 });

        // Wait so claimedAt is in the past, then heartbeat to reset last-activity
        await elapse(20);
        await q.heartbeat({ taskId: task!.id });

        // staleTimeoutMs: 500 — heartbeat was < 500ms ago, so should not requeue
        const { requeued } = await q.requeueStuck({ mode: "stale", olderThanMs: 500 });
        expect(requeued).toBe(0);
      });

      it("a re-claimed task starts a fresh lease (an earlier claim's heartbeat doesn't count)", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        const [first] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.heartbeat({ taskId: first!.id, claimToken: first!.claimToken });

        // The first claimant goes silent until its heartbeat is stale.
        await elapse(300);
        expect((await q.requeueStuck({ mode: "stale", olderThanMs: 250 })).requeued).toBe(1);

        const [second] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(second?.id).toBe(first!.id);

        // An immediate sweep must not see the fresh claim as stale.
        expect((await q.requeueStuck({ mode: "stale", olderThanMs: 250 })).requeued).toBe(0);
      });

      it("rejects stale claim completion after requeue", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        const [first] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(first?.claimToken).toBeDefined();

        await elapse(10);
        expect((await q.requeueStuck({ mode: "stale", olderThanMs: 1 })).requeued).toBe(1);

        const [second] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(second?.claimToken).toBeDefined();
        expect(second!.claimToken).not.toBe(first!.claimToken);

        await expect(
          q.complete({
            taskId: first!.id,
            claimToken: first!.claimToken,
            result: "stale",
            durationMs: 1,
          }),
        ).resolves.toBe(false);

        await expect(
          q.complete({
            taskId: second!.id,
            claimToken: second!.claimToken,
            result: "fresh",
            durationMs: 1,
          }),
        ).resolves.toBe(true);
      });

      it("does not requeue completed or failed tasks", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        await q.enqueue({ workflowId: "wf-1", stepName: "s2", input: {} });

        const tasks = await q.claim({ workerId: "w-1", limit: 2 });
        await q.complete({ taskId: tasks[0]!.id, result: "ok", durationMs: 10 });
        await q.fail({ taskId: tasks[1]!.id, error: "err", durationMs: 10 });

        await elapse(10);
        const { requeued } = await q.requeueStuck({ mode: "stale", olderThanMs: 0 });
        expect(requeued).toBe(0);
      });
    });

    // -------------------------------------------------------------------
    // metrics
    // -------------------------------------------------------------------

    // -------------------------------------------------------------------
    // heartbeat details — progress kept with the lease
    // -------------------------------------------------------------------
    describe("heartbeat details", () => {
      const details = { cursor: 42, page: ["a", { b: null }], done: false };

      it("a task has no details until a heartbeat sends some", async () => {
        const q = await getQueue();
        await q.enqueue(task("wf-hb", "s"));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(claimed!.lastHeartbeatDetails).toBeUndefined();
        await q.heartbeat({ taskId: claimed!.id, claimToken: claimed!.claimToken });
        expect((await q.get(claimed!.id))?.lastHeartbeatDetails).toBeUndefined();
      });

      it("stores details with the lease, replaces them, and keeps them across a heartbeat without any", async () => {
        const q = await getQueue();
        await q.enqueue(task("wf-hb", "s"));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        const claim = { taskId: claimed!.id, claimToken: claimed!.claimToken };

        expect(await q.heartbeat({ ...claim, details })).toBe(true);
        expect((await q.get(claimed!.id))?.lastHeartbeatDetails).toEqual(details);

        expect(await q.heartbeat(claim)).toBe(true);
        expect((await q.get(claimed!.id))?.lastHeartbeatDetails).toEqual(details);

        expect(await q.heartbeat({ ...claim, details: { cursor: 43 } })).toBe(true);
        expect((await q.get(claimed!.id))?.lastHeartbeatDetails).toEqual({ cursor: 43 });

        // `null` clears them.
        expect(await q.heartbeat({ ...claim, details: null })).toBe(true);
        expect((await q.get(claimed!.id))?.lastHeartbeatDetails).toBeUndefined();
      });

      it("the next delivery after a lost lease reads the last details", async () => {
        const q = await getQueue();
        await q.enqueue(task("wf-hb", "s"));
        const [first] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.heartbeat({ taskId: first!.id, claimToken: first!.claimToken, details });

        await elapse(300);
        expect((await q.requeueStuck({ mode: "stale", olderThanMs: 250 })).requeued).toBe(1);
        const [second] = await q.claim({ workerId: "w-2", limit: 1 });
        expect(second!.id).toBe(first!.id);
        expect(second!.lastHeartbeatDetails).toEqual(details);

        // A worker taken over by a crashed one's sweep ("worker" mode) too.
        await q.heartbeat({
          taskId: second!.id,
          claimToken: second!.claimToken,
          details: { cursor: 99 },
        });
        expect((await q.requeueStuck({ mode: "worker", workerId: "w-2" })).requeued).toBe(1);
        const [third] = await q.claim({ workerId: "w-3", limit: 1 });
        expect(third!.lastHeartbeatDetails).toEqual({ cursor: 99 });
      });

      it("a heartbeat that lost its claim stores nothing", async () => {
        const q = await getQueue();
        await q.enqueue(task("wf-hb", "s"));
        const [first] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.heartbeat({ taskId: first!.id, claimToken: first!.claimToken, details });
        await elapse(300);
        await q.requeueStuck({ mode: "stale", olderThanMs: 250 });
        const [second] = await q.claim({ workerId: "w-2", limit: 1 });

        // The stalled first worker wakes up and heartbeats with stale progress.
        expect(
          await q.heartbeat({
            taskId: first!.id,
            claimToken: first!.claimToken,
            details: { cursor: -1 },
          }),
        ).toBe(false);
        expect((await q.get(second!.id))?.lastHeartbeatDetails).toEqual(details);
      });

      it("details survive release and are gone with a fresh task for the step", async () => {
        const q = await getQueue();
        const id = await q.enqueue(task("wf-hb", "s"));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.heartbeat({ taskId: id, claimToken: claimed!.claimToken, details });
        await q.release({ taskId: id, claimToken: claimed!.claimToken! });
        const [again] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(again!.lastHeartbeatDetails).toEqual(details);

        // A settled and consumed task's retry is a new task: no carried progress.
        await q.fail({ taskId: id, claimToken: again!.claimToken, error: "x", durationMs: 1 });
        await q.consume({ taskId: id });
        await q.enqueue(task("wf-hb", "s", { attempt: 2 }));
        const [retry] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(retry!.lastHeartbeatDetails).toBeUndefined();
      });
    });

    describe("metrics", () => {
      it("returns counts scoped to the requested time window", async () => {
        const q = await getQueue();
        const windowStart = new Date(Date.now() - 60_000);
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        await q.enqueue({ workflowId: "wf-1", stepName: "s2", input: {} });
        await q.enqueue({ workflowId: "wf-1", stepName: "s3", input: {} });
        await q.claim({ workerId: "w-1", limit: 1 });

        const m = await q.metrics({ since: windowStart });
        expect(m.pending).toBe(2);
        expect(m.running).toBe(1);
      });

      it("tracks completed and failed counts in the window", async () => {
        const q = await getQueue();
        const windowStart = new Date(Date.now() - 60_000);
        await q.enqueue({ workflowId: "wf-1", stepName: "s1", input: {} });
        await q.enqueue({ workflowId: "wf-1", stepName: "s2", input: {} });

        const tasks = await q.claim({ workerId: "w-1", limit: 2 });
        await q.complete({ taskId: tasks[0]!.id, result: "ok", durationMs: 10 });
        await q.fail({ taskId: tasks[1]!.id, error: "err", durationMs: 10 });

        const m = await q.metrics({ since: windowStart });
        expect(m.completed).toBe(1);
        expect(m.failed).toBe(1);
        expect(m.pending).toBe(0);
        expect(m.running).toBe(0);
      });

      it("reports latency stats derived from terminal tasks", async () => {
        const q = await getQueue();
        const windowStart = new Date(Date.now() - 60_000);

        // Enqueue three tasks with known wait/exec characteristics.
        const ids: string[] = [];
        for (let i = 0; i < 3; i++) {
          ids.push(
            await q.enqueue({
              workflowId: `wf-lat-${i}`,
              stepName: "s",
              input: {},
            }),
          );
        }
        // Let time pass so claimed_at - created_at > 0 (also at Postgres resolution).
        await elapse(10);
        const claimed = await q.claim({ workerId: "w-1", limit: 3 });
        expect(claimed).toHaveLength(3);

        // Durations 100, 200, 300 → avg 200, p95 ≈ 290.
        await q.complete({ taskId: claimed[0]!.id, result: "a", durationMs: 100 });
        await q.complete({ taskId: claimed[1]!.id, result: "b", durationMs: 200 });
        await q.complete({ taskId: claimed[2]!.id, result: "c", durationMs: 300 });

        const m = await q.metrics({ since: windowStart });
        expect(m.completed).toBe(3);
        expect(m.avgExecMs).toBeCloseTo(200, 0);
        // p95 on [100, 200, 300] with linear interpolation = 290.
        expect(m.p95ExecMs).toBeCloseTo(290, 0);
        // Wait time was small but non-negative; just assert it's finite + >= 0.
        expect(m.avgWaitMs).toBeGreaterThanOrEqual(0);
      });

      it("excludes events outside the window", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "wf-old", stepName: "s", input: {} });
        const claimed = await q.claim({ workerId: "w-1", limit: 1 });
        await q.complete({ taskId: claimed[0]!.id, result: "ok", durationMs: 50 });

        // Window entirely in the future — nothing should match.
        const future = new Date(Date.now() + 60_000);
        const m = await q.metrics({ since: future });
        expect(m.pending).toBe(0);
        expect(m.running).toBe(0);
        expect(m.completed).toBe(0);
        expect(m.failed).toBe(0);
        expect(m.avgExecMs).toBe(0);
        expect(m.p95ExecMs).toBe(0);
      });
    });

    // -------------------------------------------------------------------
    // Versioned dispatch
    // -------------------------------------------------------------------

    describe("versioned dispatch", () => {
      it("persists version on enqueue and returns it on claim", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "wf-v",
          stepName: "s",
          input: {},
          version: "2",
        });

        const [task] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(task).toBeDefined();
        expect(task!.version).toBe("2");
      });

      it("claim filter skips tasks the worker can't handle", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "f-1",
          stepName: "s",
          input: {},
          version: "1",
        });
        await q.enqueue({
          workflowId: "f-2",
          stepName: "s",
          input: {},
          version: "2",
        });
        await q.enqueue({
          workflowId: "f-3",
          stepName: "s",
          input: {},
          version: "3",
        });

        const claimed = await q.claim({
          workerId: "w-1",
          limit: 10,
          versions: ["1", "2"],
        });

        expect(claimed).toHaveLength(2);
        expect(claimed.map((t) => t.version).sort()).toEqual(["1", "2"]);
      });

      it("rejected tasks stay claimable by another worker on the next claim", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "r-1",
          stepName: "s",
          input: {},
          version: "5",
        });

        const firstPass = await q.claim({
          workerId: "w-1",
          limit: 10,
          versions: ["1"],
        });
        expect(firstPass).toHaveLength(0);

        const secondPass = await q.claim({
          workerId: "w-1",
          limit: 10,
          versions: ["5"],
        });
        expect(secondPass).toHaveLength(1);
        expect(secondPass[0]!.version).toBe("5");
      });

      it("unversioned tasks have undefined version", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "u-1", stepName: "s", input: {} });

        const [task] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(task).toBeDefined();
        expect(task!.version).toBeUndefined();
      });
    });

    describe("metadata search attributes", () => {
      it("round-trips arbitrary metadata through enqueue → claim", async () => {
        const q = await getQueue();
        const meta = {
          userId: "user-42",
          tags: ["urgent", "experiment-A"],
          experiment: "ramp-7",
          customField: { nested: { value: 1 } },
        };
        await q.enqueue({
          workflowId: "m-1",
          stepName: "s",
          input: {},
          metadata: meta,
        });

        const [task] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(task).toBeDefined();
        expect(task!.metadata).toEqual(meta);
      });

      it("tasks without metadata have undefined metadata", async () => {
        const q = await getQueue();
        await q.enqueue({ workflowId: "no-meta", stepName: "s", input: {} });

        const [task] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(task).toBeDefined();
        expect(task!.metadata).toBeUndefined();
      });

      it("metadata coexists with namespace + version + needs (no field collision)", async () => {
        const q = await getQueue();
        await q.enqueue({
          workflowId: "all-fields",
          stepName: "s",
          input: { x: 1 },
          namespace: "tenant-a",
          version: "2",
          needs: ["gpu"],
          priority: 7,
          metadata: { userId: "u-9" },
        });

        const [task] = await q.claim({ workerId: "w-1", limit: 1, capabilities: ["gpu"] });
        expect(task).toBeDefined();
        expect(task!.version).toBe("2");
        expect(task!.priority).toBe(7);
        expect([...task!.needs]).toEqual(["gpu"]);
        expect(task!.metadata).toEqual({ userId: "u-9" });
      });
    });

    describe("concurrency keys", () => {
      it("caps concurrent running tasks per (scope, key)", async () => {
        const q = await getQueue();
        // Enqueue 4 tasks for tenant A (limit 2) and 3 for tenant B (limit 1).
        for (let i = 0; i < 4; i++) {
          await q.enqueue({
            workflowId: `wf-A-${i}`,
            stepName: "send",
            input: {},
            concurrencyKey: "tenant-A",
            concurrencyScope: "send-email",
            concurrencyLimit: 2,
          });
        }
        for (let i = 0; i < 3; i++) {
          await q.enqueue({
            workflowId: `wf-B-${i}`,
            stepName: "send",
            input: {},
            concurrencyKey: "tenant-B",
            concurrencyScope: "send-email",
            concurrencyLimit: 1,
          });
        }

        // Claim everything claimable. A: 2 max running, B: 1 max running.
        const claimed = await q.claim({ workerId: "w-1", limit: 100 });
        const byKey = new Map<string, number>();
        for (const t of claimed) {
          const k = t.concurrencyKey ?? "(none)";
          byKey.set(k, (byKey.get(k) ?? 0) + 1);
        }
        expect(byKey.get("tenant-A")).toBe(2);
        expect(byKey.get("tenant-B")).toBe(1);
        // Total claimed = sum of caps.
        expect(claimed).toHaveLength(3);
      });

      it("releases capacity when a task completes — next claim picks up the queued one", async () => {
        const q = await getQueue();
        for (let i = 0; i < 3; i++) {
          await q.enqueue({
            workflowId: `wf-${i}`,
            stepName: "send",
            input: {},
            concurrencyKey: "shared",
            concurrencyScope: "send",
            concurrencyLimit: 1,
          });
        }

        const first = await q.claim({ workerId: "w-1", limit: 100 });
        expect(first).toHaveLength(1);

        // Completing the running task frees the (scope, key) slot.
        await q.complete({ taskId: first[0]!.id, result: { ok: true }, durationMs: 1 });

        const second = await q.claim({ workerId: "w-1", limit: 100 });
        expect(second).toHaveLength(1);
        expect(second[0]!.id).not.toBe(first[0]!.id);
      });

      it("does not cap tasks without concurrency config", async () => {
        const q = await getQueue();
        for (let i = 0; i < 5; i++) {
          await q.enqueue({
            workflowId: `wf-${i}`,
            stepName: "s",
            input: {},
          });
        }
        const claimed = await q.claim({ workerId: "w-1", limit: 100 });
        expect(claimed).toHaveLength(5);
      });

      it("scopes are independent — same key in different scopes don't share the limit", async () => {
        const q = await getQueue();
        // Both tasks use key "X" but different scopes; each scope has limit 1.
        await q.enqueue({
          workflowId: "wf-1",
          stepName: "send-email",
          input: {},
          concurrencyKey: "X",
          concurrencyScope: "send-email",
          concurrencyLimit: 1,
        });
        await q.enqueue({
          workflowId: "wf-2",
          stepName: "send-sms",
          input: {},
          concurrencyKey: "X",
          concurrencyScope: "send-sms",
          concurrencyLimit: 1,
        });

        const claimed = await q.claim({ workerId: "w-1", limit: 100 });
        expect(claimed).toHaveLength(2);
      });

      it("a single claim() call doesn't itself violate the limit", async () => {
        const q = await getQueue();
        // 5 pending tasks, limit 2 — claim(limit=10) shouldn't return more
        // than 2 even though SKIP LOCKED would otherwise grab all 5.
        for (let i = 0; i < 5; i++) {
          await q.enqueue({
            workflowId: `wf-${i}`,
            stepName: "s",
            input: {},
            concurrencyKey: "single",
            concurrencyScope: "s",
            concurrencyLimit: 2,
          });
        }
        const claimed = await q.claim({ workerId: "w-1", limit: 10 });
        expect(claimed.length).toBeLessThanOrEqual(2);
      });
    });

    // -------------------------------------------------------------------
    // step groups — named rate-limit / concurrency groups with fairness
    // -------------------------------------------------------------------

    describe("step groups", () => {
      const grouped = (
        workflowId: string,
        stepName: string,
        group: Partial<StepQueueEnqueueParams> & { groupName: string },
      ) => task(workflowId, stepName, group);

      it("caps running tasks of a group across workers, steps and workflows", async () => {
        const q = await getQueue();
        // Two workflows, two steps: one group, so they share the cap.
        await q.enqueue(grouped("g1-a", "s1", { groupName: "g1", groupMaxConcurrent: 2 }));
        await q.enqueue(grouped("g1-b", "s2", { groupName: "g1", groupMaxConcurrent: 2 }));
        await q.enqueue(grouped("g1-c", "s1", { groupName: "g1", groupMaxConcurrent: 2 }));

        const [a, b] = await Promise.all([
          q.claim({ workerId: "w-1", limit: 1 }),
          q.claim({ workerId: "w-2", limit: 1 }),
        ]);
        expect([...a, ...b]).toHaveLength(2);
        expect(await q.claim({ workerId: "w-3", limit: 5 })).toHaveLength(0);

        // The held task was deferred, not failed, and no delivery was spent.
        const held = (await q.get(await q.enqueue(grouped("g1-c", "s1", { groupName: "g1" }))))!;
        expect(held.status).toBe("pending");
        expect(held.deliveries).toBe(0);

        // A settled task frees a slot.
        const first = [...a, ...b][0]!;
        await q.complete({
          taskId: first.id,
          claimToken: first.claimToken!,
          result: 1,
          durationMs: 1,
        });
        const [third] = await q.claim({ workerId: "w-3", limit: 5 });
        expect(third!.workflowId).toBe("g1-c");
        expect(third!.deliveries).toBe(1);
        expect(third!.groupName).toBe("g1");
        expect(third!.groupMaxConcurrent).toBe(2);
      });

      it("groups are independent, and ungrouped tasks are never held back by a full group", async () => {
        const q = await getQueue();
        await q.enqueue(
          grouped("ind-a1", "s", { groupName: "ind-a", groupMaxConcurrent: 1, priority: 9 }),
        );
        await q.enqueue(
          grouped("ind-a2", "s", { groupName: "ind-a", groupMaxConcurrent: 1, priority: 9 }),
        );
        await q.enqueue(grouped("ind-b1", "s", { groupName: "ind-b", groupMaxConcurrent: 1 }));
        await q.enqueue(task("ind-free", "s", { priority: 1 }));

        // limit 2 would be filled by the two held-back priority-9 tasks of
        // a claim-then-filter backend.
        const claimed = await q.claim({ workerId: "w-1", limit: 2 });
        expect(claimed.map((t) => t.workflowId).sort()).toEqual(["ind-a1", "ind-b1"]);
        const rest = await q.claim({ workerId: "w-2", limit: 5 });
        expect(rest.map((t) => t.workflowId)).toEqual(["ind-free"]);
      });

      it("limits starts per window across claimers; the window slides and release gives a start back", async () => {
        const q = await getQueue();
        const windowMs = suiteOptions.fakeClock ? 60_000 : 600;
        const limits = { groupName: "rate", groupMaxStarts: 2, groupWindowMs: windowMs };
        for (let i = 0; i < 4; i++) await q.enqueue(grouped(`rate-${i}`, "s", limits));

        const [a, b] = await Promise.all([
          q.claim({ workerId: "w-1", limit: 2 }),
          q.claim({ workerId: "w-2", limit: 2 }),
        ]);
        const started = [...a, ...b];
        expect(started).toHaveLength(2);

        // Finished tasks still count against the window.
        for (const t of started) {
          await q.complete({ taskId: t.id, claimToken: t.claimToken!, result: 1, durationMs: 1 });
        }
        expect(await q.claim({ workerId: "w-3", limit: 5 })).toHaveLength(0);

        await elapse(windowMs + 100);
        const next = await q.claim({ workerId: "w-3", limit: 5 });
        expect(next).toHaveLength(2);

        // Giving a claim back returns its start: the freed slot is usable now.
        await q.release({ taskId: next[0]!.id, claimToken: next[0]!.claimToken! });
        const again = await q.claim({ workerId: "w-4", limit: 5 });
        expect(again.map((t) => t.id)).toEqual([next[0]!.id]);
      });

      it("a rate- and concurrency-limited group honours both", async () => {
        const q = await getQueue();
        const limits = {
          groupName: "both",
          groupMaxConcurrent: 1,
          groupMaxStarts: 5,
          groupWindowMs: 60_000,
        };
        await q.enqueue(grouped("both-1", "s", limits));
        await q.enqueue(grouped("both-2", "s", limits));
        const [first] = await q.claim({ workerId: "w-1", limit: 5 });
        expect(first).toBeDefined();
        expect(await q.claim({ workerId: "w-2", limit: 5 })).toHaveLength(0);
      });

      it("claims a group fairly across fairness keys, however many a key has queued", async () => {
        const q = await getQueue();
        const g = { groupName: "fair", groupMaxConcurrent: 100 };
        for (let i = 0; i < 6; i++) {
          await q.enqueue(grouped(`noisy-${i}`, "s", { ...g, fairnessKey: "noisy" }));
        }
        for (let i = 0; i < 2; i++) {
          await q.enqueue(grouped(`quiet-${i}`, "s", { ...g, fairnessKey: "quiet" }));
        }

        const claimed = await q.claim({ workerId: "w-1", limit: 4 });
        const byKey = (key: string) => claimed.filter((t) => t.fairnessKey === key).length;
        // Plain FIFO would give noisy all four; round-robin gives each key two.
        expect(byKey("quiet")).toBe(2);
        expect(byKey("noisy")).toBe(2);
        // Within a key, FIFO still holds.
        expect(claimed.filter((t) => t.fairnessKey === "noisy").map((t) => t.workflowId)).toEqual([
          "noisy-0",
          "noisy-1",
        ]);
      });

      it("a key already running in the group yields to one that is not", async () => {
        const q = await getQueue();
        const g = { groupName: "share", groupMaxConcurrent: 100 };
        for (let i = 0; i < 3; i++) {
          await q.enqueue(grouped(`hog-${i}`, "s", { ...g, fairnessKey: "hog" }));
        }
        expect(await q.claim({ workerId: "w-1", limit: 2 })).toHaveLength(2);
        // hog has two running and one queued; a newcomer arrives behind it.
        await q.enqueue(grouped("new-0", "s", { ...g, fairnessKey: "new" }));
        const [next] = await q.claim({ workerId: "w-2", limit: 1 });
        expect(next!.workflowId).toBe("new-0");
      });

      it("priority still outranks fairness", async () => {
        const q = await getQueue();
        const g = { groupName: "prio", groupMaxConcurrent: 100 };
        await q.enqueue(grouped("p-lo", "s", { ...g, fairnessKey: "a", priority: 1 }));
        await q.enqueue(grouped("p-hi-0", "s", { ...g, fairnessKey: "b", priority: 9 }));
        await q.enqueue(grouped("p-hi-1", "s", { ...g, fairnessKey: "b", priority: 9 }));
        const claimed = await q.claim({ workerId: "w-1", limit: 2 });
        expect(claimed.map((t) => t.workflowId)).toEqual(["p-hi-0", "p-hi-1"]);
      });

      it("throttled reports a workflow's held-back tasks with the reason, and nothing once they run", async () => {
        const q = await getQueue();
        const windowMs = 60_000;
        // Concurrency-held.
        await q.enqueue(grouped("th-c1", "s", { groupName: "th-c", groupMaxConcurrent: 1 }));
        await q.enqueue(grouped("th-c2", "s", { groupName: "th-c", groupMaxConcurrent: 1 }));
        // Rate-held.
        await q.enqueue(
          grouped("th-r1", "s", { groupName: "th-r", groupMaxStarts: 1, groupWindowMs: windowMs }),
        );
        await q.enqueue(
          grouped("th-r2", "s", { groupName: "th-r", groupMaxStarts: 1, groupWindowMs: windowMs }),
        );
        // Not in a group.
        await q.enqueue(task("th-free", "s"));
        expect(await q.throttled!({ workflowId: "th-c2" })).toHaveLength(0);

        const first = await q.claim({ workerId: "w-1", limit: 1, stepNames: ["s"] });
        expect(first).toHaveLength(1);
        await q.claim({ workerId: "w-1", limit: 10 });

        const conc = await q.throttled!({ workflowId: "th-c2" });
        const rate = await q.throttled!({ workflowId: "th-r2" });
        expect(conc.map((t) => [t.stepName, t.groupName, t.reason])).toEqual([
          ["s", "th-c", "concurrency"],
        ]);
        expect(conc[0]!.retryAt).toBeUndefined();
        expect(rate.map((t) => [t.groupName, t.reason])).toEqual([["th-r", "rate"]]);
        expect(rate[0]!.retryAt!.getTime()).toBeGreaterThan(Date.now() - 5 * 60_000);
        expect(rate[0]!.attempt).toBe(1);
        expect(rate[0]!.run).toBe(1);
        // Workflows that have nothing held, and the claimed ones, report nothing.
        expect(await q.throttled!({ workflowId: "th-c1" })).toHaveLength(0);
        expect(await q.throttled!({ workflowId: "th-free" })).toHaveLength(0);
      });

      it("throttled drains as the group frees up", async () => {
        const q = await getQueue();
        await q.enqueue(grouped("dr-1", "s", { groupName: "dr", groupMaxConcurrent: 1 }));
        await q.enqueue(grouped("dr-2", "s", { groupName: "dr", groupMaxConcurrent: 1 }));
        const [running] = await q.claim({ workerId: "w-1", limit: 5 });
        expect(await q.throttled!({ workflowId: "dr-2" })).toHaveLength(1);
        await q.complete({
          taskId: running!.id,
          claimToken: running!.claimToken!,
          result: 1,
          durationMs: 1,
        });
        expect(await q.throttled!({ workflowId: "dr-2" })).toHaveLength(0);
      });

      it("a group without a fairness key and without limits claims in plain order", async () => {
        const q = await getQueue();
        await q.enqueue(grouped("pl-0", "s", { groupName: "plain" }));
        await q.enqueue(grouped("pl-1", "s", { groupName: "plain" }));
        const claimed = await q.claim({ workerId: "w-1", limit: 5 });
        expect(claimed.map((t) => t.workflowId)).toEqual(["pl-0", "pl-1"]);
      });
    });

    // -------------------------------------------------------------------
    // claim routing — stepNames / versions run inside the claim
    // -------------------------------------------------------------------

    describe("claim routing", () => {
      it("a head task for a step the worker doesn't host doesn't block the task behind it", async () => {
        const q = await getQueue();
        await q.enqueue(task("a", "foreign", { priority: 9 }));
        await q.enqueue(task("b", "mine", { priority: 5 }));

        // limit 1: a claim-then-filter backend would take "foreign" every poll.
        const claimed = await q.claim({ workerId: "w-1", limit: 1, stepNames: ["mine"] });
        expect(claimed.map((t) => t.stepName)).toEqual(["mine"]);
        expect(await q.claim({ workerId: "w-1", limit: 1, stepNames: ["mine"] })).toHaveLength(0);

        // The foreign task was never taken.
        const [foreign] = await q.claim({ workerId: "w-2", limit: 1, stepNames: ["foreign"] });
        expect(foreign?.workflowId).toBe("a");
        expect(foreign?.deliveries).toBe(1);
      });

      it("a head task with an unsupported version doesn't block a supported one", async () => {
        const q = await getQueue();
        await q.enqueue(task("new", "s", { priority: 9, version: "3" }));
        await q.enqueue(task("old", "s", { priority: 5, version: "1" }));

        const claimed = await q.claim({ workerId: "w-1", limit: 1, versions: ["1"] });
        expect(claimed.map((t) => t.workflowId)).toEqual(["old"]);
      });

      it("a head task needing a capability the worker lacks doesn't block the task behind it", async () => {
        const q = await getQueue();
        await q.enqueue(task("gpu", "s", { priority: 9, needs: ["gpu"] }));
        await q.enqueue(task("cpu", "s", { priority: 5 }));

        const claimed = await q.claim({ workerId: "w-1", limit: 1 });
        expect(claimed.map((t) => t.workflowId)).toEqual(["cpu"]);
      });

      it("unversioned tasks pass any versions filter", async () => {
        const q = await getQueue();
        await q.enqueue(task("u", "s"));
        const claimed = await q.claim({ workerId: "w-1", limit: 1, versions: ["9"] });
        expect(claimed).toHaveLength(1);
      });

      it("an empty stepNames list claims nothing", async () => {
        const q = await getQueue();
        await q.enqueue(task("x", "s"));
        expect(await q.claim({ workerId: "w-1", limit: 10, stepNames: [] })).toHaveLength(0);
        expect(await q.claim({ workerId: "w-1", limit: 10 })).toHaveLength(1);
      });

      it("records the claiming workerId on the task", async () => {
        const q = await getQueue();
        const id = await q.enqueue(task("x", "s"));
        await q.claim({ workerId: "worker-7", limit: 1 });
        expect((await q.get(id))?.claimedBy).toBe("worker-7");
      });
    });

    // -------------------------------------------------------------------
    // requeueStuck — worker mode
    // -------------------------------------------------------------------

    describe("requeueStuck by worker", () => {
      it("requeues only the dead worker's tasks, whoever built the queue", async () => {
        const q = await getQueue();
        await q.enqueue(task("a", "s"));
        await q.enqueue(task("b", "s"));
        const [dead] = await q.claim({ workerId: "w-dead", limit: 1 });
        const [alive] = await q.claim({ workerId: "w-alive", limit: 1 });

        const res = await q.requeueStuck({ mode: "worker", workerId: "w-dead" });
        expect(res).toEqual({ requeued: 1, deadLettered: 0 });
        expect((await q.get(dead!.id))?.status).toBe("pending");
        expect((await q.get(alive!.id))?.status).toBe("running");
      });

      it("a task reclaimed from a dead worker isn't swept again by the next stale sweep", async () => {
        const q = await getQueue();
        await q.enqueue(task("a", "s"));
        const [first] = await q.claim({ workerId: "w-dead", limit: 1 });
        await q.heartbeat({ taskId: first!.id, claimToken: first!.claimToken });
        await elapse(300);

        expect((await q.requeueStuck({ mode: "worker", workerId: "w-dead" })).requeued).toBe(1);
        const [second] = await q.claim({ workerId: "w-new", limit: 1 });
        expect(second?.id).toBe(first!.id);

        expect((await q.requeueStuck({ mode: "stale", olderThanMs: 250 })).requeued).toBe(0);
        expect(await q.claim({ workerId: "w-other", limit: 1 })).toHaveLength(0);
      });

      it("returns zeros when the worker holds nothing", async () => {
        const q = await getQueue();
        await q.enqueue(task("a", "s"));
        await q.claim({ workerId: "w-1", limit: 1 });
        expect(await q.requeueStuck({ mode: "worker", workerId: "w-none" })).toEqual({
          requeued: 0,
          deadLettered: 0,
        });
      });
    });

    // -------------------------------------------------------------------
    // requeueStuck — leader-lease fencing (opt-in)
    // -------------------------------------------------------------------

    const leaseFenced = suiteOptions.leaseFenced;
    if (leaseFenced) {
      describe("requeueStuck lease fencing", () => {
        let keySeq = 0;
        const leaseKey = () =>
          `step-queue-sweep/${Date.now().toString(36)}-${Math.random().toString(36).slice(2)}-${++keySeq}`;

        async function acquire(params: {
          leases: LeaderLeaseStore;
          key: string;
          instanceId: string;
        }) {
          const lease = await params.leases.tryAcquireLeader({ ...params, ttlMs: 60_000 });
          expect(lease).not.toBeNull();
          return lease!;
        }

        /** The old leader's lease, after another instance took the key over. */
        async function takenOver(leases: LeaderLeaseStore) {
          const key = leaseKey();
          const old = await acquire({ leases, key, instanceId: "coord-a" });
          await leases.releaseLeader({ lease: old });
          const current = await acquire({ leases, key, instanceId: "coord-b" });
          expect(current.epoch).not.toBe(old.epoch);
          return { old, current };
        }

        it("sweeps under the current lease", async () => {
          const { queue: q, leases } = await leaseFenced();
          const lease = await acquire({ leases, key: leaseKey(), instanceId: "coord-a" });
          await q.enqueue(task("a", "s"));
          const [claimed] = await q.claim({ workerId: "w-dead", limit: 1 });

          const res = await q.requeueStuck({ mode: "worker", workerId: "w-dead", lease });
          expect(res).toEqual({ requeued: 1, deadLettered: 0 });
          expect((await q.get(claimed!.id))?.status).toBe("pending");
        });

        it("rejects a stale lease and leaves the stuck task running", async () => {
          const { queue: q, leases } = await leaseFenced();
          await q.enqueue(task("a", "s"));
          const [claimed] = await q.claim({ workerId: "w-dead", limit: 1 });
          const { old, current } = await takenOver(leases);

          const err = await q.requeueStuck({ mode: "worker", workerId: "w-dead", lease: old }).then(
            () => undefined,
            (e: unknown) => e,
          );
          expect(isStaleLeaseError(err)).toBe(true);

          const after = await q.get(claimed!.id);
          expect(after?.status).toBe("running");
          expect(after?.claimedBy).toBe("w-dead");
          expect(after?.claimToken).toBe(claimed!.claimToken);
          expect(after?.deliveries).toBe(1);

          // The new leader's sweep goes through.
          expect(
            await q.requeueStuck({ mode: "worker", workerId: "w-dead", lease: current }),
          ).toEqual({ requeued: 1, deadLettered: 0 });
        });

        it("rejects a stale lease in stale mode", async () => {
          const { queue: q, leases } = await leaseFenced();
          await q.enqueue(task("a", "s"));
          const [claimed] = await q.claim({ workerId: "w-dead", limit: 1 });
          const { old } = await takenOver(leases);
          await new Promise((r) => setTimeout(r, 10));

          const err = await q.requeueStuck({ mode: "stale", olderThanMs: 1, lease: old }).then(
            () => undefined,
            (e: unknown) => e,
          );
          expect(isStaleLeaseError(err)).toBe(true);
          expect((await q.get(claimed!.id))?.status).toBe("running");
        });
      });
    }

    // -------------------------------------------------------------------
    // attempt / deliveries / maxDeliveries
    // -------------------------------------------------------------------

    describe("attempt and deliveries", () => {
      it("forwards the runner's attempt from enqueue to claim", async () => {
        const q = await getQueue();
        await q.enqueue(task("a", "s", { attempt: 3 }));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(claimed?.attempt).toBe(3);
      });

      it("defaults attempt to 1", async () => {
        const q = await getQueue();
        await q.enqueue(task("a", "s"));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(claimed?.attempt).toBe(1);
      });

      it("counts deliveries across redeliveries while attempt stays put", async () => {
        const q = await getQueue({ maxDeliveries: 10 });
        await q.enqueue(task("a", "s", { attempt: 2 }));
        const seen: Array<[number, number]> = [];
        for (let i = 0; i < 3; i++) {
          const [t] = await q.claim({ workerId: "w-1", limit: 1 });
          seen.push([t!.attempt, t!.deliveries]);
          await q.requeueStuck({ mode: "worker", workerId: "w-1" });
        }
        expect(seen).toEqual([
          [2, 1],
          [2, 2],
          [2, 3],
        ]);
      });

      it("dead-letters a task that used up maxDeliveries instead of redelivering it", async () => {
        const q = await getQueue({ maxDeliveries: 2 });
        const id = await q.enqueue(task("poison", "s"));

        await q.claim({ workerId: "w-1", limit: 1 });
        expect(await q.requeueStuck({ mode: "worker", workerId: "w-1" })).toEqual({
          requeued: 1,
          deadLettered: 0,
        });
        await q.claim({ workerId: "w-2", limit: 1 });
        expect(await q.requeueStuck({ mode: "worker", workerId: "w-2" })).toEqual({
          requeued: 0,
          deadLettered: 1,
        });

        const record = await q.get(id);
        expect(record?.status).toBe("failed");
        expect(record?.error).toBe(deadLetterError(2));
        expect(await q.claim({ workerId: "w-3", limit: 1 })).toHaveLength(0);

        // Terminal: once consumed, a fresh enqueue for the step makes a new task.
        expect(await q.enqueue(task("poison", "s"))).toBe(id);
        expect(await q.consume({ taskId: id })).toBe(true);
        const again = await q.enqueue(task("poison", "s"));
        expect(again).not.toBe(id);
      });

      it("dead-letters in stale mode too", async () => {
        const q = await getQueue({ maxDeliveries: 1 });
        const id = await q.enqueue(task("poison", "s"));
        await q.claim({ workerId: "w-1", limit: 1 });
        await elapse(10);
        expect(await q.requeueStuck({ mode: "stale", olderThanMs: 1 })).toEqual({
          requeued: 0,
          deadLettered: 1,
        });
        expect((await q.get(id))?.status).toBe("failed");
      });
    });

    // -------------------------------------------------------------------
    // release
    // -------------------------------------------------------------------

    describe("release", () => {
      it("returns a claimed task to pending without counting a delivery", async () => {
        const q = await getQueue({ maxDeliveries: 1 });
        const id = await q.enqueue(task("a", "s"));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });

        expect(await q.release({ taskId: id, claimToken: claimed!.claimToken! })).toBe(true);
        const record = await q.get(id);
        expect(record?.status).toBe("pending");
        expect(record?.deliveries).toBe(0);
        expect(record?.claimedBy).toBeUndefined();

        const [again] = await q.claim({ workerId: "w-2", limit: 1 });
        expect(again?.id).toBe(id);
        expect(again?.deliveries).toBe(1);
        expect(again?.claimToken).not.toBe(claimed!.claimToken);
        // The released claim never counted, so with maxDeliveries 1 it is
        // this delivery that the sweep dead-letters.
        expect((await q.requeueStuck({ mode: "worker", workerId: "w-2" })).deadLettered).toBe(1);
      });

      it("keeps the task's place in priority order", async () => {
        const q = await getQueue();
        const high = await q.enqueue(task("high", "s", { priority: 9 }));
        await q.enqueue(task("low", "s", { priority: 1 }));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        expect(claimed?.id).toBe(high);
        await q.release({ taskId: high, claimToken: claimed!.claimToken! });

        const [next] = await q.claim({ workerId: "w-2", limit: 1 });
        expect(next?.id).toBe(high);
      });

      it("is fenced by the claim token", async () => {
        const q = await getQueue();
        const id = await q.enqueue(task("a", "s"));
        const [first] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.requeueStuck({ mode: "worker", workerId: "w-1" });
        const [second] = await q.claim({ workerId: "w-2", limit: 1 });

        expect(await q.release({ taskId: id, claimToken: first!.claimToken! })).toBe(false);
        expect((await q.get(id))?.claimedBy).toBe("w-2");
        expect(await q.release({ taskId: id, claimToken: second!.claimToken! })).toBe(true);
      });

      it("does nothing to a completed task", async () => {
        const q = await getQueue();
        const id = await q.enqueue(task("a", "s"));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 1 });
        await q.complete({
          taskId: id,
          claimToken: claimed!.claimToken,
          result: 1,
          durationMs: 1,
        });
        expect(await q.release({ taskId: id, claimToken: claimed!.claimToken! })).toBe(false);
        expect((await q.get(id))?.status).toBe("completed");
      });

      it("frees the task's concurrency slot", async () => {
        const q = await getQueue();
        const conc = { concurrencyKey: "k", concurrencyScope: "rel", concurrencyLimit: 1 };
        const a = await q.enqueue(task("a", "s", conc));
        await q.enqueue(task("b", "s", conc));
        const [claimed] = await q.claim({ workerId: "w-1", limit: 10 });
        expect(claimed?.id).toBe(a);
        expect(await q.claim({ workerId: "w-1", limit: 10 })).toHaveLength(0);

        await q.release({ taskId: a, claimToken: claimed!.claimToken! });
        expect(await q.claim({ workerId: "w-2", limit: 10 })).toHaveLength(1);
      });
    });

    // -------------------------------------------------------------------
    // get
    // -------------------------------------------------------------------

    describe("get", () => {
      it("returns undefined for an unknown task", async () => {
        const q = await getQueue();
        expect(await q.get("999999")).toBeUndefined();
      });

      it("reports a pending task", async () => {
        const q = await getQueue();
        const id = await q.enqueue(
          task("a", "s", { attempt: 2, priority: 7, version: "3", metadata: { k: "v" } }),
        );
        const record = await q.get(id);
        expect(record).toMatchObject({
          id,
          workflowId: "a",
          stepName: "s",
          status: "pending",
          attempt: 2,
          deliveries: 0,
          priority: 7,
          version: "3",
          metadata: { k: "v" },
        });
        expect(record?.claimedBy).toBeUndefined();
      });

      it("reports a completed task's result and a failed task's error", async () => {
        const q = await getQueue();
        const ok = await q.enqueue(task("ok", "s"));
        const bad = await q.enqueue(task("bad", "s"));
        const claimed = await q.claim({ workerId: "w-1", limit: 2 });
        const byId = new Map(claimed.map((t) => [t.id, t]));
        await q.complete({
          taskId: ok,
          claimToken: byId.get(ok)!.claimToken,
          result: { n: 1 },
          durationMs: 12,
        });
        await q.fail({
          taskId: bad,
          claimToken: byId.get(bad)!.claimToken,
          error: "boom",
          durationMs: 3,
        });

        const done = await q.get(ok);
        expect(done?.status).toBe("completed");
        expect(done?.result).toEqual({ n: 1 });
        expect(done?.durationMs).toBe(12);
        expect(done?.completedAt).toBeInstanceOf(Date);
        expect(done?.claimedBy).toBe("w-1");

        const failed = await q.get(bad);
        expect(failed?.status).toBe("failed");
        expect(failed?.error).toBe("boom");
      });
    });

    // -------------------------------------------------------------------
    // purge
    // -------------------------------------------------------------------

    describe("purge", () => {
      it("deletes terminal tasks finished before the cutoff and nothing else", async () => {
        const q = await getQueue();
        const done = await q.enqueue(task("done", "s"));
        const failed = await q.enqueue(task("failed", "s"));
        const running = await q.enqueue(task("running", "s"));
        const pending = await q.enqueue(task("pending", "s", { priority: 0 }));
        const claimed = await q.claim({ workerId: "w-1", limit: 3 });
        const byId = new Map(claimed.map((t) => [t.id, t]));
        await q.complete({
          taskId: done,
          claimToken: byId.get(done)!.claimToken,
          result: 1,
          durationMs: 1,
        });
        await q.fail({
          taskId: failed,
          claimToken: byId.get(failed)!.claimToken,
          error: "x",
          durationMs: 1,
        });

        // A cutoff in the past keeps everything.
        expect(await q.purge({ completedBefore: new Date(Date.now() - 60_000) })).toBe(0);

        expect(await q.purge({ completedBefore: new Date(Date.now() + 60_000) })).toBe(2);
        expect(await q.get(done)).toBeUndefined();
        expect(await q.get(failed)).toBeUndefined();
        expect((await q.get(running))?.status).toBe("running");
        expect((await q.get(pending))?.status).toBe("pending");
      });

      it("deletes at most `limit` tasks per call, oldest first, until none are left", async () => {
        const q = await getQueue();
        const ids: string[] = [];
        for (let n = 0; n < 5; n++) ids.push(await q.enqueue(task(`lim-${n}`, "s")));
        const claimed = await q.claim({ workerId: "w-1", limit: 5 });
        for (const t of claimed) {
          await q.complete({ taskId: t.id, claimToken: t.claimToken, result: 1, durationMs: 1 });
          await new Promise((r) => setTimeout(r, 3));
        }
        const cutoff = new Date(Date.now() + 60_000);
        expect(await q.purge({ completedBefore: cutoff, limit: 2 })).toBe(2);
        expect(await q.purge({ completedBefore: cutoff, limit: 2 })).toBe(2);
        expect(await q.purge({ completedBefore: cutoff, limit: 2 })).toBe(1);
        expect(await q.purge({ completedBefore: cutoff, limit: 2 })).toBe(0);
        for (const id of ids) expect(await q.get(id)).toBeUndefined();
      });
    });

    // -------------------------------------------------------------------
    // concurrency cap under concurrent claimers
    // -------------------------------------------------------------------

    describe("concurrency cap under concurrent claimers", () => {
      it("holds across claimers with different capabilities", async () => {
        const q = await getQueue();
        let violations = 0;
        for (let round = 0; round < 10; round++) {
          const conc = {
            concurrencyKey: `tenant-${round}`,
            concurrencyScope: "wf",
            concurrencyLimit: 1,
          };
          await q.enqueue(task(`cpu-${round}`, "cpu-step", { needs: ["cpu"], ...conc }));
          await q.enqueue(task(`gpu-${round}`, "gpu-step", { needs: ["gpu"], ...conc }));
          const [a, b] = await Promise.all([
            q.claim({ workerId: "cpu", limit: 1, capabilities: ["cpu"] }),
            q.claim({ workerId: "gpu", limit: 1, capabilities: ["gpu"] }),
          ]);
          const running = a.length + b.length;
          if (running > 1) violations++;
        }
        expect(violations).toBe(0);
      });

      it("holds across many claimers with the same capabilities", async () => {
        const q = await getQueue();
        let violations = 0;
        for (let round = 0; round < 5; round++) {
          for (let i = 0; i < 4; i++) {
            await q.enqueue(
              task(`r${round}-wf-${i}`, "s", {
                concurrencyKey: `k-${round}`,
                concurrencyScope: "same",
                concurrencyLimit: 2,
              }),
            );
          }
          const results = await Promise.all(
            Array.from({ length: 4 }, (_, i) => q.claim({ workerId: `w-${i}`, limit: 2 })),
          );
          if (results.flat().length > 2) violations++;
        }
        expect(violations).toBe(0);
      });
    });
  });
}
