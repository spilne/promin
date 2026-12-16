// ---------------------------------------------------------------------------
// Portable WorkflowStorage test suite
//
// Usage:
//   import { storageTestSuite } from "@promin/workflow/testing";
//   storageTestSuite(() => new MyCustomStorage());
// ---------------------------------------------------------------------------

import { describe, it, expect } from "bun:test";
import {
  hasCapability,
  type CompensationLedgerStore,
  type FenceGuard,
  type RetentionCursor,
  type RetentionStore,
  type StepAttemptStore,
  type StepCheckpoint,
  type StepCheckpointStore,
  type StepProgressStore,
  type WorkflowStorage,
} from "./workflow-storage.ts";
import {
  CANCELLED_ERROR,
  CANCELLED_ERROR_TAG,
  isCancelledRun,
  type StepAttemptRecord,
  type StepState,
  type WorkflowState,
} from "./workflow-state.ts";
import { runUsage, stepUsage } from "./budget.ts";
import { JOURNAL_STEP_TYPES, type JournalStore } from "./activity-journal.ts";
import { runJournaledStep, type JournaledContext } from "./journaled-step.ts";
import { awaitUpdate, submitUpdate } from "../updates/update-client.ts";

export interface StorageTestSuiteOptions {
  /**
   * Opt in to the `JournalStore` conformance section for
   * `loadJournal` / `appendEntry`. Defaults to `false`. When `true`, the
   * factory must return a storage that implements `JournalStore`.
   */
  hasJournal?: boolean;
  /**
   * Opt in to the pending-entry conformance section
   * (`appendPendingEntry` / `completePendingEntry` / `findDueSleeps` /
   * `findPendingSignal`). Implies `hasJournal: true`.
   */
  hasJournaledSuspend?: boolean;
  /**
   * Opt in to the `resetSteps` conformance section. Defaults to `false`.
   * When `true`, the factory must return a storage that implements the
   * optional `resetSteps` method (backs `WorkflowRunner.resume`).
   */
  hasResetSteps?: boolean;
  /**
   * Opt in to the scanner-query conformance section. Defaults to `false`.
   * When `true`, the factory must return a storage that implements the
   * optional `listDueTimers`, `listSignalWakeups` and `listOrphanedRuns`
   * methods (back the sleep / signal scanners and coordinator recovery).
   */
  hasScannerQueries?: boolean;
  /**
   * Opt in to the `CompensationLedgerStore` conformance section
   * (`beginCompensation` / `saveStepCompensation`). Defaults to `false`.
   * The fenced-write cases run for any storage that implements it.
   */
  hasCompensationLedger?: boolean;
  /**
   * Assert the step-attempt section: the storage reports the `stepAttempts`
   * capability and keeps every attempt row written to it. Every bundled
   * backend sets this; without it the attempt cases run only when the
   * storage reports the capability.
   */
  hasStepAttempts?: boolean;
  /**
   * Assert the step-progress section: the storage reports the `stepProgress`
   * capability. Every bundled backend sets this; without it the
   * `saveStepProgress` cases run only when the storage reports the capability.
   */
  hasStepProgress?: boolean;
  /**
   * Assert the retention section: the storage reports the `retention`
   * capability (`listRetentionCandidates` + `purgeRuns`). Every bundled
   * backend sets this; without it the retention cases run only when the
   * storage reports the capability.
   */
  hasRetention?: boolean;
  /**
   * Build a second storage instance over the same backend as `storage` —
   * what another process, pool client or worker would hold. Enables the
   * cross-instance lock-exclusion and fence-token cases. Omit for
   * single-instance backends (in-memory), where those cases fall back to
   * exercising one instance.
   */
  createPeer?: (storage: WorkflowStorage) => WorkflowStorage | Promise<WorkflowStorage>;
  /**
   * Make the run lock on `workflowId` expire now, as if its lease ran out.
   * Backends whose lock expiry runs on a database server (Postgres `NOW()`,
   * Redis `PX`) set this, so the expired-lock cases don't depend on the
   * server's clock moving in step with a sleep on the test host. Without
   * it the suite takes a 1 ms lease and waits 30 ms of real time, which is
   * exact for in-process clocks.
   */
  expireLock?: (params: { storage: WorkflowStorage; workflowId: string }) => Promise<void>;
  /**
   * Build a storage over the same backend as `storage` whose default
   * `namespace` is the given one. Enables the case that a namespaced storage
   * purges only its own namespace. Omit for backends with no default
   * namespace (SQLite).
   */
  createNamespaced?: (params: {
    storage: WorkflowStorage;
    namespace: string;
  }) => WorkflowStorage | Promise<WorkflowStorage>;
}

const sleep = (ms: number): Promise<void> => new Promise((r) => setTimeout(r, ms));

/**
 * Run the full WorkflowStorage conformance suite against any implementation.
 * Verifies CRUD, steps, tasks, locking, signals, suspend, complete/fail,
 * listing, cancellation, fresh runs, and — when opted in — the optional
 * journal/suspend extensions.
 *
 * @param factory — called before each test group to get a fresh storage instance
 * @param options — opt-in flags for optional storage capabilities
 */
export function storageTestSuite(
  factory: () => WorkflowStorage | Promise<WorkflowStorage>,
  options: StorageTestSuiteOptions = {},
) {
  let storage: WorkflowStorage;

  async function getStorage(): Promise<WorkflowStorage> {
    storage = await factory();
    return storage;
  }

  async function getJournalStorage(): Promise<WorkflowStorage & JournalStore> {
    const s = await getStorage();
    if (!hasCapability(s, "journal")) {
      throw new Error(
        "storageTestSuite was invoked with hasJournal: true, but the factory returned " +
          "a storage that does not implement JournalStore.",
      );
    }
    return s;
  }

  /** A second instance over the same backend (or the same instance when none is configured). */
  async function getPeer(s: WorkflowStorage): Promise<WorkflowStorage> {
    return options.createPeer ? options.createPeer(s) : s;
  }

  /** Let the 1 ms lock taken on `workflowId` lapse (see `expireLock`). */
  async function lockLapsed(params: { storage: WorkflowStorage; workflowId: string }) {
    if (options.expireLock) await options.expireLock(params);
    else await sleep(30);
  }

  async function getSuspendStorage(): Promise<WorkflowStorage & JournalStore> {
    return getJournalStorage();
  }

  describe("WorkflowStorage conformance", () => {
    // -------------------------------------------------------------------
    // serverTimeMs — the clock durable timers are judged on
    // -------------------------------------------------------------------

    describe("serverTimeMs", () => {
      it("answers a finite epoch time that does not go backwards", async () => {
        const s = await getStorage();
        if (!hasCapability(s, "serverTime")) return;
        const first = await s.serverTimeMs();
        const second = await s.serverTimeMs();
        expect(Number.isFinite(first)).toBe(true);
        expect(first).toBeGreaterThan(Date.parse("2000-01-01T00:00:00Z"));
        expect(second).toBeGreaterThanOrEqual(first);
      });
    });

    // -------------------------------------------------------------------
    // createWorkflow + loadWorkflow
    // -------------------------------------------------------------------

    describe("createWorkflow + loadWorkflow", () => {
      it("creates and loads a workflow", async () => {
        const s = await getStorage();
        const result = await s.createWorkflow({
          workflowId: "crud-1",
          workflowName: "test-wf",
          input: { userId: "u_42" },
          workflowType: "onboarding",
          metadata: { region: "us-east" },
        });
        expect(result.created).toBe(true);

        const state = await s.loadWorkflow("crud-1");
        expect(state).not.toBeNull();
        expect(state!.workflowId).toBe("crud-1");
        expect(state!.workflowName).toBe("test-wf");
        expect(state!.workflowType).toBe("onboarding");
        expect(state!.status).toBe("pending");
        expect(state!.run).toBe(1);
        expect(state!.input).toEqual({ userId: "u_42" });
        expect(state!.metadata).toEqual({ region: "us-east" });
        expect(state!.createdAt).toBeInstanceOf(Date);
        expect(state!.startedAt).toBeUndefined();
      });

      it("returns existing workflow on duplicate create", async () => {
        const s = await getStorage();
        const result1 = await s.createWorkflow({
          workflowId: "dup-1",
          workflowName: "test",
          input: { a: 1 },
        });
        expect(result1.created).toBe(true);

        const result2 = await s.createWorkflow({
          workflowId: "dup-1",
          workflowName: "test",
          input: { a: 2 },
        });
        expect(result2.created).toBe(false);
        if (!result2.created) {
          expect(result2.existing.workflowId).toBe("dup-1");
          expect(result2.existing.input).toEqual({ a: 1 }); // original input preserved
        }
      });

      it("round-trips only immutable actor/effective security references", async () => {
        const s = await getStorage();
        const actor: {
          kind: "service-account";
          id: string;
          token: string;
        } = { kind: "service-account", id: "sa-1", token: "must-not-persist" };
        const effective: {
          kind: "user";
          id: string;
          email: string;
        } = { kind: "user", id: "user-7", email: "must-not-persist@example.test" };
        const requested = { actor, effective };
        await s.createWorkflow({
          workflowId: "security-context-1",
          workflowName: "secured",
          input: {},
          securityContext: requested,
        });

        actor.id = "mutated-actor";
        effective.id = "mutated-user";
        const state = await s.loadWorkflow("security-context-1");
        expect(state?.securityContext).toEqual({
          actor: { kind: "service-account", id: "sa-1" },
          effective: { kind: "user", id: "user-7" },
        });
        expect(state?.securityContext).not.toHaveProperty("actor.token");
        expect(state?.securityContext).not.toHaveProperty("effective.email");

        if (state?.securityContext !== undefined) {
          try {
            (state.securityContext as { actor: { id: string } }).actor.id = "mutated-return";
          } catch (error) {
            expect(error).toBeInstanceOf(TypeError);
          }
        }
        expect((await s.loadWorkflow("security-context-1"))?.securityContext).toEqual({
          actor: { kind: "service-account", id: "sa-1" },
          effective: { kind: "user", id: "user-7" },
        });

        await s.startFreshRun({ workflowId: "security-context-1" });
        expect((await s.loadWorkflow("security-context-1"))?.securityContext).toEqual({
          actor: { kind: "service-account", id: "sa-1" },
          effective: { kind: "user", id: "user-7" },
        });

        await s.createWorkflow({
          workflowId: "security-context-self",
          workflowName: "secured",
          input: {},
          securityContext: {
            actor: { kind: "user", id: "user-9" },
            effective: { kind: "user", id: "user-9" },
          },
        });
        expect((await s.loadWorkflow("security-context-self"))?.securityContext).toEqual({
          actor: { kind: "user", id: "user-9" },
        });
        const canonicalRepeat = await s.createWorkflow({
          workflowId: "security-context-self",
          workflowName: "secured",
          input: {},
          securityContext: { actor: { kind: "user", id: "user-9" } },
        });
        expect(canonicalRepeat.created).toBe(false);
      });

      it("rejects deterministic and idempotency-key attachment under another identity", async () => {
        const s = await getStorage();
        const expires = new Date(Date.now() + 60_000);
        await s.createWorkflow({
          workflowId: "security-conflict-1",
          workflowName: "secured",
          input: {},
          securityContext: { actor: { kind: "service-account", id: "sa-1" } },
          idempotencyKey: "security-conflict",
          idempotencyExpiresAt: expires,
        });

        await expect(
          s.createWorkflow({
            workflowId: "security-conflict-1",
            workflowName: "secured",
            input: {},
            securityContext: { actor: { kind: "service-account", id: "sa-2" } },
          }),
        ).rejects.toMatchObject({ _tag: "RunSecurityContextConflictError" });
        await expect(
          s.createWorkflow({
            workflowId: "security-conflict-2",
            workflowName: "secured",
            input: {},
            securityContext: { actor: { kind: "service-account", id: "sa-2" } },
            idempotencyKey: "security-conflict",
            idempotencyExpiresAt: expires,
          }),
        ).rejects.toMatchObject({ _tag: "RunSecurityContextConflictError" });

        const repeat = await s.createWorkflow({
          workflowId: "security-conflict-1",
          workflowName: "secured",
          input: {},
          securityContext: { actor: { kind: "service-account", id: "sa-1" } },
        });
        expect(repeat.created).toBe(false);
      });

      it("keeps legacy rows without security context readable", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "legacy-security-1",
          workflowName: "legacy",
          input: {},
        });
        expect((await s.loadWorkflow("legacy-security-1"))?.securityContext).toBeUndefined();
      });

      it("scopes idempotency-key creates by namespace", async () => {
        const s = await getStorage();
        const expires = new Date(Date.now() + 60_000);

        const first = await s.createWorkflow({
          workflowId: "idem-ns-a1",
          workflowName: "compute",
          namespace: "team-a",
          input: { n: 1 },
          idempotencyKey: "shared",
          idempotencyExpiresAt: expires,
        });
        const sameNamespace = await s.createWorkflow({
          workflowId: "idem-ns-a2",
          workflowName: "compute",
          namespace: "team-a",
          input: { n: 2 },
          idempotencyKey: "shared",
          idempotencyExpiresAt: expires,
        });
        const otherNamespace = await s.createWorkflow({
          workflowId: "idem-ns-b1",
          workflowName: "compute",
          namespace: "team-b",
          input: { n: 3 },
          idempotencyKey: "shared",
          idempotencyExpiresAt: expires,
        });

        expect(first.created).toBe(true);
        expect(sameNamespace.created).toBe(false);
        if (!sameNamespace.created) expect(sameNamespace.existing.workflowId).toBe("idem-ns-a1");
        expect(otherNamespace.created).toBe(true);

        await expect(
          s.findWorkflowByIdempotencyKey({
            workflowName: "compute",
            namespace: "team-a",
            idempotencyKey: "shared",
            now: new Date(),
          }),
        ).resolves.toEqual({ workflowId: "idem-ns-a1" });
        await expect(
          s.findWorkflowByIdempotencyKey({
            workflowName: "compute",
            namespace: "team-b",
            idempotencyKey: "shared",
            now: new Date(),
          }),
        ).resolves.toEqual({ workflowId: "idem-ns-b1" });
      });

      it("returns null for non-existent workflow", async () => {
        const s = await getStorage();
        expect(await s.loadWorkflow("nonexistent")).toBeNull();
      });

      it("stores and returns version when provided", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "ver-1",
          workflowName: "test-wf",
          input: {},
          version: "2",
        });
        const state = await s.loadWorkflow("ver-1");
        expect(state!.version).toBe("2");
      });

      it("version is undefined when not provided", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "ver-default",
          workflowName: "test-wf",
          input: {},
        });
        const state = await s.loadWorkflow("ver-default");
        expect(state!.version).toBeUndefined();
      });
    });

    // -------------------------------------------------------------------
    // saveStepResult
    // -------------------------------------------------------------------

    describe("pending → running transition", () => {
      it("transitions to running when first step is saved", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "pending-1", workflowName: "test", input: {} });
        expect((await s.loadWorkflow("pending-1"))!.status).toBe("pending");

        await s.saveStepResult({
          workflowId: "pending-1",
          stepName: "step-a",
          result: "ok",
          durationMs: 10,
          startedAt: new Date(),
        });

        const state = await s.loadWorkflow("pending-1");
        expect(state!.status).toBe("running");
        expect(state!.startedAt).toBeInstanceOf(Date);
      });
    });

    describe("saveStepResult", () => {
      it("saves and loads step result", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "step-1", workflowName: "test", input: {} });
        await s.saveStepResult({
          workflowId: "step-1",
          stepName: "fetch",
          result: { data: "hello" },
          durationMs: 150,
          startedAt: new Date(),
        });

        const state = await s.loadWorkflow("step-1");
        const step = state!.steps["fetch"];
        expect(step!.status).toBe("completed");
        expect(step!.result).toEqual({ data: "hello" });
        expect(step!.durationMs).toBe(150);
        expect(step!.completedAt).toBeInstanceOf(Date);
        // metadata stays undefined when the caller didn't provide any —
        // NOT an empty object, so queries like `metadata->>'matchCase'`
        // distinguish "step with no audit data" from "step with unknown case".
        expect(step!.metadata).toBeUndefined();
      });

      it("round-trips metadata on successful step", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "step-meta-ok", workflowName: "test", input: {} });
        await s.saveStepResult({
          workflowId: "step-meta-ok",
          stepName: "route",
          result: "done",
          durationMs: 5,
          startedAt: new Date(),
          metadata: { matchCase: "express", matchMode: "selector" },
        });

        const step = (await s.loadWorkflow("step-meta-ok"))!.steps["route"]!;
        expect(step.metadata).toEqual({ matchCase: "express", matchMode: "selector" });
      });

      it("keeps a step's reported usage in metadata, so runUsage derives the run total", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "step-usage", workflowName: "test", input: {} });
        const usage = (inputTokens: number, costUsd: number) => ({
          usage: { inputTokens, outputTokens: 2, totalTokens: inputTokens + 2, costUsd },
        });
        await s.saveStepResult({
          workflowId: "step-usage",
          stepName: "a",
          result: 1,
          durationMs: 1,
          startedAt: new Date(),
          metadata: usage(10, 0.25),
        });
        await s.saveStepFailure({
          workflowId: "step-usage",
          stepName: "b",
          error: "over budget",
          durationMs: 1,
          startedAt: new Date(),
          metadata: usage(5, 0.5),
        });

        const state = (await s.loadWorkflow("step-usage"))!;
        expect(stepUsage(state.steps["a"]!)?.totalTokens).toBe(12);
        expect(runUsage(state.steps)).toEqual({
          inputTokens: 15,
          outputTokens: 4,
          totalTokens: 19,
          costUsd: 0.75,
        });
      });
    });

    // -------------------------------------------------------------------
    // step attempts (StepAttemptStore)
    // -------------------------------------------------------------------

    describe("step attempts", () => {
      const at = new Date("2026-01-01T00:00:00.000Z");
      const record = (params: {
        workflowId: string;
        stepName: string;
        attempt: number;
        status: "completed" | "failed";
        executorId?: string;
      }): StepAttemptRecord => ({
        workflowId: params.workflowId,
        stepName: params.stepName,
        attempt: params.attempt,
        type: "execution",
        status: params.status,
        ...(params.status === "completed" ? { result: { n: params.attempt } } : { error: "boom" }),
        durationMs: 5,
        startedAt: at,
        completedAt: new Date(at.getTime() + 5),
        ...(params.executorId !== undefined && { executorId: params.executorId }),
      });

      it("reports the stepAttempts capability", async () => {
        if (!options.hasStepAttempts) return;
        expect(hasCapability(await getStorage(), "stepAttempts")).toBe(true);
      });

      it("keeps every attempt row it is given, per step", async () => {
        const s = await getStorage();
        if (!options.hasStepAttempts && !hasCapability(s, "stepAttempts")) return;
        if (!hasCapability(s, "stepAttempts")) throw new Error("stepAttempts expected");
        await s.createWorkflow({ workflowId: "sa-1", workflowName: "t", input: {} });
        await s.saveStepAttempt({
          record: record({ workflowId: "sa-1", stepName: "a", attempt: 2, status: "completed" }),
        });
        await s.saveStepAttempt({
          record: record({
            workflowId: "sa-1",
            stepName: "a",
            attempt: 1,
            status: "failed",
            executorId: "worker-7",
          }),
        });
        await s.saveStepAttempt({
          record: record({ workflowId: "sa-1", stepName: "b", attempt: 1, status: "completed" }),
        });

        const forA = (await s.loadStepAttempts({ workflowId: "sa-1", stepName: "a" })).sort(
          (x, y) => x.attempt - y.attempt,
        );
        expect(forA.map((a) => [a.attempt, a.status, a.executorId])).toEqual([
          [1, "failed", "worker-7"],
          [2, "completed", undefined],
        ]);
        expect(forA[0]!.error).toBe("boom");
        expect(forA[1]!.result).toEqual({ n: 2 });
        expect(forA[1]!.durationMs).toBe(5);
        expect(await s.loadStepAttempts({ workflowId: "sa-1" })).toHaveLength(3);
      });

      it("saving the same attempt twice keeps one row (a retried write is idempotent)", async () => {
        const s = await getStorage();
        if (!options.hasStepAttempts && !hasCapability(s, "stepAttempts")) return;
        if (!hasCapability(s, "stepAttempts")) throw new Error("stepAttempts expected");
        await s.createWorkflow({ workflowId: "sa-dup", workflowName: "t", input: {} });
        const failed = record({
          workflowId: "sa-dup",
          stepName: "a",
          attempt: 1,
          status: "failed",
        });
        await s.saveStepAttempt({ record: failed });
        await s.saveStepAttempt({ record: failed });
        expect(await s.loadStepAttempts({ workflowId: "sa-dup" })).toHaveLength(1);
        if (hasCapability(s, "stepCheckpoint")) {
          const checkpoint = {
            workflowId: "sa-dup",
            stepName: "b",
            outcome: { kind: "completed" as const, result: 1, durationMs: 1, startedAt: at },
            attempts: [
              record({ workflowId: "sa-dup", stepName: "b", attempt: 1, status: "completed" }),
            ],
          };
          await s.checkpointStep(checkpoint);
          await s.checkpointStep(checkpoint);
          expect(await s.loadStepAttempts({ workflowId: "sa-dup", stepName: "b" })).toHaveLength(1);
        }
      });

      it("attempts of a fresh run and of reset steps never collide with earlier ones", async () => {
        const s = await getStorage();
        if (!options.hasStepAttempts && !hasCapability(s, "stepAttempts")) return;
        if (!hasCapability(s, "stepAttempts")) throw new Error("stepAttempts expected");
        await s.createWorkflow({ workflowId: "sa-runs", workflowName: "t", input: {} });
        const one = (status: "completed" | "failed") =>
          record({ workflowId: "sa-runs", stepName: "a", attempt: 1, status });
        await s.saveStepAttempt({ record: one("failed") });
        await s.saveStepResult({
          workflowId: "sa-runs",
          stepName: "a",
          result: 1,
          durationMs: 1,
          startedAt: at,
        });
        await s.completeWorkflow({ workflowId: "sa-runs", result: 1 });

        // A fresh run (rerun, continue-as-new): attempt 1 again, run 2.
        await s.startFreshRun({ workflowId: "sa-runs" });
        await s.saveStepAttempt({ record: one("completed") });
        const afterFresh = await s.loadStepAttempts({ workflowId: "sa-runs", stepName: "a" });
        expect(afterFresh.map((a) => a.status)).toEqual(["failed", "completed"]);

        // Reset steps (resume): the run's attempt 1 is written again, no error.
        if (s.resetSteps) {
          await s.resetSteps({ workflowId: "sa-runs", stepNames: ["a"] });
          await s.saveStepAttempt({ record: one("failed") });
          const afterReset = await s.loadStepAttempts({ workflowId: "sa-runs", stepName: "a" });
          expect(afterReset).toHaveLength(2);
        }
      });
    });

    // -------------------------------------------------------------------
    // checkpointStep (optional StepCheckpointStore)
    // -------------------------------------------------------------------

    describe("checkpointStep", () => {
      const at = new Date("2026-01-01T00:00:00.000Z");
      const attempt = (
        workflowId: string,
        n: number,
        status: "completed" | "failed",
      ): StepAttemptRecord => ({
        workflowId,
        stepName: "s",
        attempt: n,
        type: "execution",
        status,
        ...(status === "completed" ? { result: n } : { error: `boom ${n}` }),
        durationMs: 1,
        startedAt: at,
        completedAt: at,
      });
      /** A step row without its write timestamps, for comparing two writes. */
      const rowOf = (state: WorkflowState | null, stepName: string): Partial<StepState> => {
        const { completedAt: _c, startedAt: _s, ...rest } = state!.steps[stepName]!;
        return rest;
      };

      it("writes the same step row as saveStepResult, plus the attempt rows", async () => {
        const s = await getStorage();
        if (!hasCapability(s, "stepCheckpoint")) return;
        for (const id of ["ck-ok", "ck-ok-split"]) {
          await s.createWorkflow({ workflowId: id, workflowName: "t", input: {} });
        }
        const metadata = { matchCase: "a" };
        const status = await s.checkpointStep({
          workflowId: "ck-ok",
          stepName: "s",
          outcome: { kind: "completed", result: { v: 1 }, durationMs: 7, startedAt: at, metadata },
          attempts: [attempt("ck-ok", 1, "failed"), attempt("ck-ok", 2, "completed")],
        });
        await s.saveStepResult({
          workflowId: "ck-ok-split",
          stepName: "s",
          result: { v: 1 },
          durationMs: 7,
          startedAt: at,
          metadata,
        });

        expect(status).toEqual({ status: "running" });
        const state = await s.loadWorkflow("ck-ok");
        expect(state!.status).toBe("running");
        expect(state!.startedAt).toBeInstanceOf(Date);
        expect(rowOf(state, "s")).toEqual(rowOf(await s.loadWorkflow("ck-ok-split"), "s"));
        expect(state!.steps["s"]!.result).toEqual({ v: 1 });
        if (hasCapability(s, "stepAttempts")) {
          const attempts = await attemptsOf(s).loadStepAttempts({
            workflowId: "ck-ok",
            stepName: "s",
          });
          expect(attempts.map((a) => [a.attempt, a.status])).toEqual([
            [1, "failed"],
            [2, "completed"],
          ]);
        }
      });

      it("writes the same step row as saveStepFailure for a failed step", async () => {
        const s = await getStorage();
        if (!hasCapability(s, "stepCheckpoint")) return;
        for (const id of ["ck-fail", "ck-fail-split"]) {
          await s.createWorkflow({ workflowId: id, workflowName: "t", input: {} });
        }
        const status = await s.checkpointStep({
          workflowId: "ck-fail",
          stepName: "s",
          outcome: {
            kind: "failed",
            error: "declined",
            errorTag: "Boom",
            durationMs: 3,
            startedAt: at,
          },
          attempts: [attempt("ck-fail", 1, "failed")],
        });
        await s.saveStepFailure({
          workflowId: "ck-fail-split",
          stepName: "s",
          error: "declined",
          errorTag: "Boom",
          durationMs: 3,
          startedAt: at,
        });

        expect(status).toEqual({ status: "running" });
        const state = await s.loadWorkflow("ck-fail");
        expect(rowOf(state, "s")).toEqual(rowOf(await s.loadWorkflow("ck-fail-split"), "s"));
        expect(state!.steps["s"]!.status).toBe("failed");
        expect(state!.steps["s"]!.errorTag).toBe("Boom");
      });

      it("bumps the step's attempt counter and keeps its task rows", async () => {
        const s = await getStorage();
        if (!hasCapability(s, "stepCheckpoint")) return;
        await s.createWorkflow({ workflowId: "ck-map", workflowName: "t", input: {} });
        await s.saveTaskResult({ workflowId: "ck-map", stepName: "s", taskIndex: 0, result: 1 });
        const outcome = { kind: "completed" as const, result: [1], durationMs: 1, startedAt: at };
        await s.checkpointStep({ workflowId: "ck-map", stepName: "s", outcome, attempts: [] });
        const first = (await s.loadWorkflow("ck-map"))!.steps["s"]!;
        await s.checkpointStep({ workflowId: "ck-map", stepName: "s", outcome, attempts: [] });
        const second = (await s.loadWorkflow("ck-map"))!.steps["s"]!;

        expect(second.attempt).toBe(first.attempt + 1);
        expect(second.tasks?.map((t) => t.result)).toEqual([1]);
      });

      it("reports a cancel that landed before the write", async () => {
        const s = await getStorage();
        if (!hasCapability(s, "stepCheckpoint")) return;
        await s.createWorkflow({ workflowId: "ck-cancel", workflowName: "t", input: {} });
        await s.saveStepResult({
          workflowId: "ck-cancel",
          stepName: "a",
          result: 1,
          durationMs: 1,
          startedAt: at,
        });
        await s.cancelWorkflow({ workflowId: "ck-cancel" });

        const status = await s.checkpointStep({
          workflowId: "ck-cancel",
          stepName: "s",
          outcome: { kind: "completed", result: 2, durationMs: 1, startedAt: at },
          attempts: [],
        });

        expect(status).toEqual({
          status: "failed",
          error: "Cancelled",
          errorTag: "WorkflowCancelledError",
        });
        expect((await s.loadWorkflowStatus("ck-cancel"))!.status).toBe("failed");
      });

      it("answers null and writes nothing for a missing workflow", async () => {
        const s = await getStorage();
        if (!hasCapability(s, "stepCheckpoint")) return;
        const status = await s.checkpointStep({
          workflowId: "ck-missing",
          stepName: "s",
          outcome: { kind: "completed", result: 1, durationMs: 1, startedAt: at },
          attempts: [attempt("ck-missing", 1, "completed")],
        });

        expect(status).toBeNull();
        expect(await s.loadWorkflow("ck-missing")).toBeNull();
        if (hasCapability(s, "stepAttempts")) {
          expect(await s.loadStepAttempts({ workflowId: "ck-missing" })).toEqual([]);
        }
      });

      it("a write under the live lock's token lands", async () => {
        const s = await getStorage();
        if (!hasCapability(s, "stepCheckpoint")) return;
        await s.createWorkflow({ workflowId: "ck-fenced", workflowName: "t", input: {} });
        const lock = await s.tryLock({ workflowId: "ck-fenced", lockDurationMs: 30_000 });
        const checkpoint: StepCheckpoint = {
          workflowId: "ck-fenced",
          stepName: "s",
          outcome: { kind: "completed", result: 1, durationMs: 1, startedAt: at },
          attempts: [],
        };

        const status = await s.checkpointStep({ ...checkpoint, guard: { fenceToken: lock.token } });

        expect(status).toEqual({ status: "running" });
        expect((await s.loadWorkflow("ck-fenced"))!.steps["s"]!.status).toBe("completed");
        await s.releaseLock({ workflowId: "ck-fenced", guard: { fenceToken: lock.token } });
      });
    });

    // -------------------------------------------------------------------
    // batchSaveStepResults
    // -------------------------------------------------------------------

    describe("batchSaveStepResults", () => {
      it("persists every record in the batch", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "batch-wf", workflowName: "t", input: {} });
        const startedAt = new Date();
        await s.batchSaveStepResults({
          records: [
            { workflowId: "batch-wf", stepName: "a", result: 1, durationMs: 5, startedAt },
            { workflowId: "batch-wf", stepName: "b", result: 2, durationMs: 6, startedAt },
            { workflowId: "batch-wf", stepName: "c", result: 3, durationMs: 7, startedAt },
          ],
        });
        const state = (await s.loadWorkflow("batch-wf"))!;
        expect(state.steps["a"]!.result).toBe(1);
        expect(state.steps["b"]!.result).toBe(2);
        expect(state.steps["c"]!.result).toBe(3);
        expect(state.steps["a"]!.status).toBe("completed");
        expect(state.steps["b"]!.status).toBe("completed");
        expect(state.steps["c"]!.status).toBe("completed");
      });

      it("handles an empty batch as a no-op", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "batch-empty", workflowName: "t", input: {} });
        await s.batchSaveStepResults({ records: [] });
        const state = (await s.loadWorkflow("batch-empty"))!;
        expect(Object.keys(state.steps)).toHaveLength(0);
      });

      it("round-trips metadata per record", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "batch-meta", workflowName: "t", input: {} });
        const startedAt = new Date();
        await s.batchSaveStepResults({
          records: [
            {
              workflowId: "batch-meta",
              stepName: "x",
              result: "ok",
              durationMs: 1,
              startedAt,
              metadata: { chose: "fast" },
            },
            {
              workflowId: "batch-meta",
              stepName: "y",
              result: "ok",
              durationMs: 1,
              startedAt,
              metadata: { chose: "slow" },
            },
          ],
        });
        const state = (await s.loadWorkflow("batch-meta"))!;
        expect(state.steps["x"]!.metadata).toEqual({ chose: "fast" });
        expect(state.steps["y"]!.metadata).toEqual({ chose: "slow" });
      });

      it("flips a pending workflow to running — same side effect as saveStepResult", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "batch-running", workflowName: "t", input: {} });
        const pre = (await s.loadWorkflow("batch-running"))!;
        expect(pre.status).toBe("pending");

        await s.batchSaveStepResults({
          records: [
            {
              workflowId: "batch-running",
              stepName: "go",
              result: "ok",
              durationMs: 1,
              startedAt: new Date(),
            },
          ],
        });

        const post = (await s.loadWorkflow("batch-running"))!;
        expect(post.status).toBe("running");
      });
    });

    // -------------------------------------------------------------------
    // saveStepFailure
    // -------------------------------------------------------------------

    describe("saveStepFailure", () => {
      it("saves step failure", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "step-fail", workflowName: "test", input: {} });
        await s.saveStepFailure({
          workflowId: "step-fail",
          stepName: "bad",
          error: "something broke",
          durationMs: 50,
          startedAt: new Date(),
        });

        const state = await s.loadWorkflow("step-fail");
        expect(state!.steps["bad"]!.status).toBe("failed");
        expect(state!.steps["bad"]!.error).toBe("something broke");
      });

      it("round-trips metadata on failed step — 'which case fired' survives a throw", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "step-meta-fail", workflowName: "test", input: {} });
        await s.saveStepFailure({
          workflowId: "step-meta-fail",
          stepName: "route",
          error: "branch threw",
          durationMs: 3,
          startedAt: new Date(),
          metadata: { matchCase: "express", matchMode: "selector" },
        });

        const step = (await s.loadWorkflow("step-meta-fail"))!.steps["route"]!;
        expect(step.status).toBe("failed");
        expect(step.metadata).toEqual({ matchCase: "express", matchMode: "selector" });
      });
    });

    // -------------------------------------------------------------------
    // saveStepProgress (optional capability `stepProgress`)
    // -------------------------------------------------------------------

    describe("saveStepProgress", () => {
      const at = new Date("2026-02-03T04:05:06.000Z");
      const nextAttemptAt = new Date("2026-02-03T04:05:16.000Z");

      /** The storage, or `undefined` (skip the case) when it does not record progress. */
      async function progressStorage(): Promise<(WorkflowStorage & StepProgressStore) | undefined> {
        const s = await getStorage();
        return hasCapability(s, "stepProgress") ? s : undefined;
      }

      it("reports the stepProgress capability", async () => {
        if (!options.hasStepProgress) return;
        expect(hasCapability(await getStorage(), "stepProgress")).toBe(true);
      });

      it("keeps the latest record of each step, with its dates, holder and run", async () => {
        const s = await progressStorage();
        if (s === undefined) return;
        await s.createWorkflow({ workflowId: "prog-1", workflowName: "t", input: {} });
        await s.saveStepProgress({
          workflowId: "prog-1",
          stepName: "a",
          progress: { phase: "running", attempt: 1, at, holder: "worker-1" },
        });
        await s.saveStepProgress({
          workflowId: "prog-1",
          stepName: "b",
          progress: { phase: "running", attempt: 1, at },
        });
        // A later record of the same step replaces the earlier one.
        const failedAt = new Date(at.getTime() + 1_000);
        await s.saveStepProgress({
          workflowId: "prog-1",
          stepName: "a",
          progress: { phase: "backoff", attempt: 1, at: failedAt, nextAttemptAt },
        });

        const state = (await s.loadWorkflow("prog-1"))!;
        expect(state.stepProgress).toEqual({
          a: { phase: "backoff", attempt: 1, at: failedAt, nextAttemptAt, run: 1 },
          b: { phase: "running", attempt: 1, at, run: 1 },
        });
        expect(state.stepProgress!["a"]!.at).toBeInstanceOf(Date);
        expect(state.stepProgress!["a"]!.nextAttemptAt).toBeInstanceOf(Date);

        await s.saveStepProgress({
          workflowId: "prog-1",
          stepName: "a",
          progress: { phase: "running", attempt: 2, at, holder: "worker-2" },
        });
        const again = (await s.loadWorkflow("prog-1"))!.stepProgress!["a"]!;
        expect(again).toEqual({ phase: "running", attempt: 2, at, holder: "worker-2", run: 1 });
        expect(again.nextAttemptAt).toBeUndefined();
      });

      it("is idempotent and leaves step rows, status and updatedAt alone", async () => {
        const s = await progressStorage();
        if (s === undefined) return;
        await s.createWorkflow({ workflowId: "prog-2", workflowName: "t", input: {} });
        const before = (await s.loadWorkflow("prog-2"))!;
        const write = () =>
          s.saveStepProgress({
            workflowId: "prog-2",
            stepName: "a",
            progress: { phase: "running", attempt: 1, at },
          });
        await write();
        const once = (await s.loadWorkflow("prog-2"))!;
        await write();
        expect(await s.loadWorkflow("prog-2")).toEqual(once);
        expect(once.status).toBe("pending");
        expect(once.steps).toEqual({});
        expect(once.updatedAt).toEqual(before.updatedAt);
        expect(once.startedAt).toBeUndefined();
      });

      it("a settled step keeps its own row: a later settle does not depend on the record", async () => {
        const s = await progressStorage();
        if (s === undefined) return;
        await s.createWorkflow({ workflowId: "prog-3", workflowName: "t", input: {} });
        await s.saveStepProgress({
          workflowId: "prog-3",
          stepName: "a",
          progress: { phase: "running", attempt: 1, at },
        });
        await s.saveStepResult({
          workflowId: "prog-3",
          stepName: "a",
          result: 7,
          durationMs: 5,
          startedAt: at,
        });
        const step = (await s.loadWorkflow("prog-3"))!.steps["a"]!;
        expect(step.status).toBe("completed");
        expect(step.result).toBe(7);
        expect(step.attempt).toBe(1);
      });

      it("writes nothing for a parked or ended run, or one that does not exist", async () => {
        const s = await progressStorage();
        if (s === undefined) return;
        await s.createWorkflow({ workflowId: "prog-parked", workflowName: "t", input: {} });
        await s.suspendWorkflow({
          workflowId: "prog-parked",
          stepName: "wait",
          stepUpdate: { status: "sleeping", stepType: "sleep", wakeAt: nextAttemptAt },
        });
        await s.createWorkflow({ workflowId: "prog-done", workflowName: "t", input: {} });
        await s.completeWorkflow({ workflowId: "prog-done", result: 1 });
        for (const workflowId of ["prog-parked", "prog-done", "prog-missing"]) {
          await s.saveStepProgress({
            workflowId,
            stepName: "a",
            progress: { phase: "running", attempt: 1, at },
          });
        }
        expect((await s.loadWorkflow("prog-parked"))!.stepProgress).toBeUndefined();
        expect((await s.loadWorkflow("prog-done"))!.stepProgress).toBeUndefined();
        expect(await s.loadWorkflow("prog-missing")).toBeNull();
      });

      it("a record of an earlier run keeps that run's number", async () => {
        const s = await progressStorage();
        if (s === undefined) return;
        await s.createWorkflow({ workflowId: "prog-fresh", workflowName: "t", input: {} });
        await s.saveStepProgress({
          workflowId: "prog-fresh",
          stepName: "a",
          progress: { phase: "running", attempt: 1, at },
        });
        const run = await s.startFreshRun({ workflowId: "prog-fresh" });
        expect(run).toBe(2);
        const state = (await s.loadWorkflow("prog-fresh"))!;
        expect(Object.values(state.stepProgress ?? {}).map((p) => p.run)).not.toContain(2);
      });

      it("resetSteps drops the reset steps' records and keeps the others", async () => {
        const s = await progressStorage();
        if (s === undefined) return;
        if (!s.resetSteps) throw new Error("factory storage lacks resetSteps");
        await s.createWorkflow({ workflowId: "prog-reset", workflowName: "t", input: {} });
        for (const stepName of ["a", "b"]) {
          await s.saveStepProgress({
            workflowId: "prog-reset",
            stepName,
            progress: { phase: "running", attempt: 1, at },
          });
        }
        await s.resetSteps({ workflowId: "prog-reset", stepNames: ["a"] });
        const state = (await s.loadWorkflow("prog-reset"))!;
        expect(Object.keys(state.stepProgress ?? {})).toEqual(["b"]);
      });
    });

    // -------------------------------------------------------------------
    // saveTaskResult / saveTaskFailure
    // -------------------------------------------------------------------

    describe("saveTaskResult / saveTaskFailure", () => {
      it("saves task results", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "task-1", workflowName: "test", input: {} });
        await s.saveTaskResult({
          workflowId: "task-1",
          stepName: "map-step",
          taskIndex: 0,
          result: "a",
        });
        await s.saveTaskResult({
          workflowId: "task-1",
          stepName: "map-step",
          taskIndex: 1,
          result: "b",
        });

        const state = await s.loadWorkflow("task-1");
        expect(state!.steps["map-step"]?.tasks).toHaveLength(2);
        expect(state!.steps["map-step"]?.tasks![0]!.result).toBe("a");
      });

      it("a loaded state does not change under later task writes", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "task-snap", workflowName: "test", input: {} });
        const save = (taskIndex: number, result: unknown) =>
          s.saveTaskResult({ workflowId: "task-snap", stepName: "m", taskIndex, result });
        await save(0, "a");
        await save(1, "b");
        const before = await s.loadWorkflow("task-snap");
        await save(2, "c");
        await save(0, "a2");
        await s.saveTaskFailure({
          workflowId: "task-snap",
          stepName: "m",
          taskIndex: 1,
          error: "boom",
        });

        const snapshot = [...before!.steps["m"]!.tasks!].sort((x, y) => x.taskIndex - y.taskIndex);
        expect(snapshot.map((t) => [t.taskIndex, t.status, t.result])).toEqual([
          [0, "completed", "a"],
          [1, "completed", "b"],
        ]);
        const after = (await s.loadWorkflow("task-snap"))!.steps["m"]!.tasks!;
        const byIndex = [...after].sort((x, y) => x.taskIndex - y.taskIndex);
        expect(
          byIndex.map((t) => [t.taskIndex, t.status, t.status === "failed" ? t.error : t.result]),
        ).toEqual([
          [0, "completed", "a2"],
          [1, "failed", "boom"],
          [2, "completed", "c"],
        ]);
        expect(byIndex[0]!.attempt).toBe(2);
        expect(byIndex[1]!.attempt).toBe(2);
      });

      it("keeps the task rows when the map step's result is saved", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "task-keep", workflowName: "test", input: {} });
        for (let i = 0; i < 3; i++) {
          await s.saveTaskResult({
            workflowId: "task-keep",
            stepName: "m",
            taskIndex: i,
            result: i,
          });
        }
        await s.saveStepResult({
          workflowId: "task-keep",
          stepName: "m",
          result: [0, 1, 2],
          durationMs: 1,
          startedAt: new Date(),
        });
        await s.saveTaskResult({ workflowId: "task-keep", stepName: "m", taskIndex: 3, result: 3 });

        const step = (await s.loadWorkflow("task-keep"))!.steps["m"]!;
        expect(step.status).toBe("completed");
        expect(step.tasks!.map((t) => t.taskIndex).sort()).toEqual([0, 1, 2, 3]);
      });

      it("saves task failures", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "task-fail", workflowName: "test", input: {} });
        await s.saveTaskFailure({
          workflowId: "task-fail",
          stepName: "s",
          taskIndex: 0,
          error: "boom",
        });

        const state = await s.loadWorkflow("task-fail");
        expect(state!.steps["s"]?.tasks![0]!.status).toBe("failed");
      });
    });

    // -------------------------------------------------------------------
    // completeWorkflow / failWorkflow
    // -------------------------------------------------------------------

    describe("completeWorkflow / failWorkflow", () => {
      it("completes a workflow", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "complete-1", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "complete-1", result: { final: "result" } });

        const state = await s.loadWorkflow("complete-1");
        expect(state!.status).toBe("completed");
        expect(state!.result).toEqual({ final: "result" });
        expect(state!.completedAt).toBeInstanceOf(Date);
      });

      it("fails a workflow", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "fail-1", workflowName: "test", input: {} });
        await s.failWorkflow({ workflowId: "fail-1", error: "total failure" });

        const state = await s.loadWorkflow("fail-1");
        expect(state!.status).toBe("failed");
        expect(state!.error).toBe("total failure");
      });

      it("tripwires a workflow with a structured reason", async () => {
        const s = await getStorage();
        if (typeof s.tripwireWorkflow !== "function") return;
        await s.createWorkflow({ workflowId: "trip-1", workflowName: "test", input: {} });
        await s.tripwireWorkflow({ workflowId: "trip-1", reason: { code: "fraud", score: 0.97 } });

        const state = await s.loadWorkflow("trip-1");
        expect(state!.status).toBe("tripwire");
        expect(state!.tripwire).toEqual({ code: "fraud", score: 0.97 });
        expect(state!.completedAt).toBeInstanceOf(Date);
        // Tripwire is distinct from failed — error field stays unset.
        expect(state!.error).toBeUndefined();
      });
    });

    // -------------------------------------------------------------------
    // listWorkflows
    // -------------------------------------------------------------------

    describe("listWorkflows", () => {
      it("filters by status", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "list-c1", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "list-c1", result: null });
        await s.createWorkflow({ workflowId: "list-r1", workflowName: "test", input: {} });

        const completed = await s.listWorkflows({ status: "completed" });
        expect(completed.every((w) => w.status === "completed")).toBe(true);
      });

      it("filters by name", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "list-n1", workflowName: "special", input: {} });

        const filtered = await s.listWorkflows({ name: "special" });
        expect(filtered.length).toBeGreaterThanOrEqual(1);
        expect(filtered[0]!.workflowName).toBe("special");
      });

      it("supports limit", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "list-l1", workflowName: "test", input: {} });
        await s.createWorkflow({ workflowId: "list-l2", workflowName: "test", input: {} });
        await s.createWorkflow({ workflowId: "list-l3", workflowName: "test", input: {} });

        const page = await s.listWorkflows({ limit: 2 });
        expect(page.length).toBeLessThanOrEqual(2);
      });

      it("default order is startedAt desc, NULLS LAST — most-recently-started first, pending last", async () => {
        const s = await getStorage();
        // Three workflows created in order; first two get a step (which
        // marks them running and sets startedAt). Third stays pending.
        await s.createWorkflow({ workflowId: "ord-default-1", workflowName: "t", input: {} });
        await s.saveStepResult({
          workflowId: "ord-default-1",
          stepName: "go",
          result: "ok",
          durationMs: 1,
          startedAt: new Date(),
        });
        await new Promise((r) => setTimeout(r, 10));
        await s.createWorkflow({ workflowId: "ord-default-2", workflowName: "t", input: {} });
        await s.saveStepResult({
          workflowId: "ord-default-2",
          stepName: "go",
          result: "ok",
          durationMs: 1,
          startedAt: new Date(),
        });
        await s.createWorkflow({ workflowId: "ord-default-3", workflowName: "t", input: {} });

        const rows = await s.listWorkflows({ name: "t" });
        const ids = rows.map((r) => r.workflowId);
        // 2 started after 1, both before 3 (which never started).
        expect(ids[0]).toBe("ord-default-2");
        expect(ids[1]).toBe("ord-default-1");
        expect(ids[2]).toBe("ord-default-3");
      });

      it("orderBy=name asc returns alphabetical order", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "ord-name-1", workflowName: "gamma", input: {} });
        await s.createWorkflow({ workflowId: "ord-name-2", workflowName: "alpha", input: {} });
        await s.createWorkflow({ workflowId: "ord-name-3", workflowName: "beta", input: {} });

        const rows = await s.listWorkflows({ orderBy: "name", orderDir: "asc" });
        expect(rows.map((r) => r.workflowName)).toEqual(["alpha", "beta", "gamma"]);
      });

      it("orderBy=duration sorts NULL (still-running) last in both directions", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "ord-dur-running", workflowName: "dur", input: {} });
        await s.createWorkflow({ workflowId: "ord-dur-fast", workflowName: "dur", input: {} });
        await new Promise((r) => setTimeout(r, 30));
        await s.completeWorkflow({ workflowId: "ord-dur-fast", result: "ok" });
        await s.createWorkflow({ workflowId: "ord-dur-slow", workflowName: "dur", input: {} });
        await new Promise((r) => setTimeout(r, 60));
        await s.completeWorkflow({ workflowId: "ord-dur-slow", result: "ok" });

        const ascRows = await s.listWorkflows({
          name: "dur",
          orderBy: "duration",
          orderDir: "asc",
        });
        const ascIds = ascRows.map((r) => r.workflowId);
        // Running row sorts last regardless of direction.
        expect(ascIds[ascIds.length - 1]).toBe("ord-dur-running");
        // Among completed: shorter duration first when asc.
        const completedAsc = ascIds.filter((id) => id !== "ord-dur-running");
        expect(completedAsc).toEqual(["ord-dur-fast", "ord-dur-slow"]);

        const descRows = await s.listWorkflows({
          name: "dur",
          orderBy: "duration",
          orderDir: "desc",
        });
        const descIds = descRows.map((r) => r.workflowId);
        expect(descIds[descIds.length - 1]).toBe("ord-dur-running");
        const completedDesc = descIds.filter((id) => id !== "ord-dur-running");
        expect(completedDesc).toEqual(["ord-dur-slow", "ord-dur-fast"]);
      });

      it("orderBy=startedAt sorts NULL (pending) last in both directions", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "ord-st-pending", workflowName: "st", input: {} });
        await s.createWorkflow({ workflowId: "ord-st-started", workflowName: "st", input: {} });
        await s.saveStepResult({
          workflowId: "ord-st-started",
          stepName: "go",
          result: "ok",
          durationMs: 1,
          startedAt: new Date(),
        });

        const asc = await s.listWorkflows({ name: "st", orderBy: "startedAt", orderDir: "asc" });
        expect(asc.map((r) => r.workflowId)).toEqual(["ord-st-started", "ord-st-pending"]);

        const desc = await s.listWorkflows({ name: "st", orderBy: "startedAt", orderDir: "desc" });
        expect(desc.map((r) => r.workflowId)).toEqual(["ord-st-started", "ord-st-pending"]);
      });

      it("orderBy + limit + offset compose for paginated sorted results", async () => {
        const s = await getStorage();
        for (const n of ["delta", "alpha", "echo", "beta", "charlie"]) {
          await s.createWorkflow({ workflowId: `ord-pg-${n}`, workflowName: n, input: {} });
        }
        const page1 = await s.listWorkflows({
          orderBy: "name",
          orderDir: "asc",
          limit: 2,
          offset: 0,
        });
        const page2 = await s.listWorkflows({
          orderBy: "name",
          orderDir: "asc",
          limit: 2,
          offset: 2,
        });
        expect(page1.map((r) => r.workflowName)).toEqual(["alpha", "beta"]);
        expect(page2.map((r) => r.workflowName)).toEqual(["charlie", "delta"]);
      });

      it("filters by a single metadata key/value pair", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "md-1",
          workflowName: "meta",
          input: {},
          metadata: { userId: "u_42" },
        });
        await s.createWorkflow({
          workflowId: "md-2",
          workflowName: "meta",
          input: {},
          metadata: { userId: "u_99" },
        });
        await s.createWorkflow({ workflowId: "md-3", workflowName: "meta", input: {} });

        const hits = await s.listWorkflows({ metadata: { userId: "u_42" } });
        expect(hits.map((r) => r.workflowId)).toEqual(["md-1"]);
      });

      it("filters by multiple metadata pairs (AND semantics)", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "md-and-1",
          workflowName: "meta",
          input: {},
          metadata: { userId: "u_42", priority: "high" },
        });
        await s.createWorkflow({
          workflowId: "md-and-2",
          workflowName: "meta",
          input: {},
          metadata: { userId: "u_42", priority: "low" },
        });

        const hits = await s.listWorkflows({
          metadata: { userId: "u_42", priority: "high" },
        });
        expect(hits.map((r) => r.workflowId)).toEqual(["md-and-1"]);
      });

      it("returns empty when no workflow matches the metadata filter", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "md-none",
          workflowName: "meta",
          input: {},
          metadata: { userId: "u_42" },
        });
        const hits = await s.listWorkflows({ metadata: { userId: "u_999" } });
        expect(hits).toEqual([]);
      });

      it("workflows without metadata are excluded from metadata queries", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "md-empty", workflowName: "meta", input: {} });
        const hits = await s.listWorkflows({ metadata: { userId: "u_42" } });
        expect(hits).toEqual([]);
      });

      it("composes metadata filter with status filter", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "md-c-1",
          workflowName: "meta",
          input: {},
          metadata: { region: "us-east" },
        });
        await s.completeWorkflow({ workflowId: "md-c-1", result: "ok" });
        await s.createWorkflow({
          workflowId: "md-c-2",
          workflowName: "meta",
          input: {},
          metadata: { region: "us-east" },
        });

        const hits = await s.listWorkflows({
          metadata: { region: "us-east" },
          status: "completed",
        });
        expect(hits.map((r) => r.workflowId)).toEqual(["md-c-1"]);
      });

      it("filters by numeric and boolean metadata values", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "md-num-1",
          workflowName: "m",
          input: {},
          metadata: { retries: 3, dryRun: true },
        });
        await s.createWorkflow({
          workflowId: "md-num-2",
          workflowName: "m",
          input: {},
          metadata: { retries: 5, dryRun: false },
        });

        expect(
          (await s.listWorkflows({ metadata: { retries: 3 } })).map((r) => r.workflowId),
        ).toEqual(["md-num-1"]);
        expect(
          (await s.listWorkflows({ metadata: { dryRun: true } })).map((r) => r.workflowId),
        ).toEqual(["md-num-1"]);
      });

      it("filters by nested object metadata values (deep equality)", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "md-nest-1",
          workflowName: "m",
          input: {},
          metadata: { actor: { id: "u_1", role: "admin" } },
        });
        await s.createWorkflow({
          workflowId: "md-nest-2",
          workflowName: "m",
          input: {},
          metadata: { actor: { id: "u_1", role: "guest" } },
        });

        const hits = await s.listWorkflows({
          metadata: { actor: { id: "u_1", role: "admin" } },
        });
        expect(hits.map((r) => r.workflowId)).toEqual(["md-nest-1"]);
      });
    });

    // -------------------------------------------------------------------
    // distinctWorkflowNames / distinctWorkflowTypes / distinctNamespaces
    // -------------------------------------------------------------------

    describe("distinct values", () => {
      it("returns distinct workflow names sorted alphabetically", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "dn-1", workflowName: "alpha", input: {} });
        await s.createWorkflow({ workflowId: "dn-2", workflowName: "alpha", input: {} });
        await s.createWorkflow({ workflowId: "dn-3", workflowName: "beta", input: {} });
        await s.createWorkflow({ workflowId: "dn-4", workflowName: "gamma", input: {} });

        const names = await s.distinctWorkflowNames();
        expect(names).toEqual(["alpha", "beta", "gamma"]);
      });

      it("returns distinct workflow types, excluding undefined, sorted", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "dt-1",
          workflowName: "wf",
          input: {},
          workflowType: "ingest",
        });
        await s.createWorkflow({
          workflowId: "dt-2",
          workflowName: "wf",
          input: {},
          workflowType: "ingest",
        });
        await s.createWorkflow({
          workflowId: "dt-3",
          workflowName: "wf",
          input: {},
          workflowType: "report",
        });
        await s.createWorkflow({ workflowId: "dt-4", workflowName: "wf", input: {} });

        const types = await s.distinctWorkflowTypes();
        expect(types).toEqual(["ingest", "report"]);
      });

      it("returns distinct namespaces, excluding undefined, sorted", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "dns-1",
          workflowName: "wf",
          input: {},
          namespace: "team-a",
        });
        await s.createWorkflow({
          workflowId: "dns-2",
          workflowName: "wf",
          input: {},
          namespace: "team-a",
        });
        await s.createWorkflow({
          workflowId: "dns-3",
          workflowName: "wf",
          input: {},
          namespace: "team-b",
        });
        await s.createWorkflow({ workflowId: "dns-4", workflowName: "wf", input: {} });

        const namespaces = await s.distinctNamespaces();
        expect(namespaces).toEqual(["team-a", "team-b"]);
      });

      it("scopes distinct names by namespace when provided", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "dn-ns-1",
          workflowName: "alpha",
          input: {},
          namespace: "team-a",
        });
        await s.createWorkflow({
          workflowId: "dn-ns-2",
          workflowName: "beta",
          input: {},
          namespace: "team-a",
        });
        await s.createWorkflow({
          workflowId: "dn-ns-3",
          workflowName: "gamma",
          input: {},
          namespace: "team-b",
        });

        const teamA = await s.distinctWorkflowNames({ namespace: "team-a" });
        expect(teamA).toEqual(["alpha", "beta"]);

        const teamB = await s.distinctWorkflowNames({ namespace: "team-b" });
        expect(teamB).toEqual(["gamma"]);
      });

      it("scopes distinct types by namespace when provided", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "dt-ns-1",
          workflowName: "wf",
          input: {},
          namespace: "team-a",
          workflowType: "ingest",
        });
        await s.createWorkflow({
          workflowId: "dt-ns-2",
          workflowName: "wf",
          input: {},
          namespace: "team-b",
          workflowType: "report",
        });

        expect(await s.distinctWorkflowTypes({ namespace: "team-a" })).toEqual(["ingest"]);
        expect(await s.distinctWorkflowTypes({ namespace: "team-b" })).toEqual(["report"]);
      });

      it("returns empty arrays when storage has no workflows", async () => {
        const s = await getStorage();
        expect(await s.distinctWorkflowNames()).toEqual([]);
        expect(await s.distinctWorkflowTypes()).toEqual([]);
        expect(await s.distinctNamespaces()).toEqual([]);
      });
    });

    // -------------------------------------------------------------------
    // cancelWorkflow
    // -------------------------------------------------------------------

    describe("cancelWorkflow", () => {
      it("cancels a running workflow", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "cancel-1", workflowName: "test", input: {} });
        await s.cancelWorkflow({ workflowId: "cancel-1" });

        const state = await s.loadWorkflow("cancel-1");
        expect(state!.status).toBe("failed");
        expect(state!.error).toBe("Cancelled");
      });

      it("does not cancel a completed workflow", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "cancel-2", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "cancel-2", result: "done" });
        await s.cancelWorkflow({ workflowId: "cancel-2" });

        expect((await s.loadWorkflow("cancel-2"))!.status).toBe("completed");
      });
    });

    // -------------------------------------------------------------------
    // suspendWorkflow
    // -------------------------------------------------------------------

    describe("suspendWorkflow", () => {
      it("suspends with sleep state", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "suspend-1", workflowName: "test", input: {} });
        await s.suspendWorkflow({
          workflowId: "suspend-1",
          stepName: "wait",
          stepUpdate: {
            status: "sleeping",
            stepType: "sleep",
            wakeAt: new Date(Date.now() + 60_000),
          },
        });

        const state = await s.loadWorkflow("suspend-1");
        expect(state!.status).toBe("suspended");
        expect(state!.steps["wait"]!.status).toBe("sleeping");
      });
    });

    // -------------------------------------------------------------------
    // signals
    // -------------------------------------------------------------------

    describe("signals", () => {
      it("delivers and loads signals", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "sig-1", workflowName: "test", input: {} });
        await s.deliverSignal({
          workflowId: "sig-1",
          signalName: "approval",
          payload: { approved: true },
        });

        const signals = await s.loadSignals("sig-1");
        expect(signals).toHaveLength(1);
        expect(signals[0]!.signalName).toBe("approval");
        expect(signals[0]!.payload).toEqual({ approved: true });
      });

      it("delivers a null payload (a child-ended wake-up), again under the same name", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "sig-null", workflowName: "test", input: {} });
        await s.deliverSignal({ workflowId: "sig-null", signalName: "ended", payload: null });
        await s.deliverSignal({ workflowId: "sig-null", signalName: "ended", payload: null });

        const signals = await s.loadSignals("sig-null");
        expect(signals.map((g) => [g.signalName, g.payload])).toEqual([["ended", null]]);
      });
    });

    // -------------------------------------------------------------------
    // locking
    // -------------------------------------------------------------------

    describe("locking", () => {
      it("acquires and releases a lock", async () => {
        const s = await getStorage();
        expect((await s.tryLock({ workflowId: "lock-1", lockDurationMs: 30_000 })).acquired).toBe(
          true,
        );
        await s.releaseLock({ workflowId: "lock-1" });
        expect((await s.tryLock({ workflowId: "lock-1", lockDurationMs: 30_000 })).acquired).toBe(
          true,
        );
        await s.releaseLock({ workflowId: "lock-1" });
      });

      it("rejects double-lock from the same instance and from a peer", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        const first = await s.tryLock({ workflowId: "lock-2", lockDurationMs: 30_000 });
        expect(first.acquired).toBe(true);

        expect((await s.tryLock({ workflowId: "lock-2", lockDurationMs: 30_000 })).acquired).toBe(
          false,
        );
        expect(
          (await peer.tryLock({ workflowId: "lock-2", lockDurationMs: 30_000 })).acquired,
        ).toBe(false);
        const concurrent = await Promise.all(
          Array.from({ length: 5 }, () =>
            peer.tryLock({ workflowId: "lock-2", lockDurationMs: 30_000 }),
          ),
        );
        expect(concurrent.every((r) => !r.acquired)).toBe(true);

        await s.releaseLock({ workflowId: "lock-2", guard: { fenceToken: first.token } });
      });

      it("concurrent tryLock calls produce exactly one winner", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        const results = await Promise.all(
          Array.from({ length: 8 }, (_, i) =>
            (i % 2 === 0 ? s : peer).tryLock({ workflowId: "lock-race", lockDurationMs: 30_000 }),
          ),
        );
        expect(results.filter((r) => r.acquired)).toHaveLength(1);
        const winner = results.find((r) => r.acquired)!;
        await s.releaseLock({ workflowId: "lock-race", guard: { fenceToken: winner.token } });
      });

      it("releaseLock frees the lock for a peer", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        const a = await s.tryLock({ workflowId: "lock-free", lockDurationMs: 30_000 });
        expect(a.acquired).toBe(true);
        await s.releaseLock({ workflowId: "lock-free", guard: { fenceToken: a.token } });

        const b = await peer.tryLock({ workflowId: "lock-free", lockDurationMs: 30_000 });
        expect(b.acquired).toBe(true);
        await peer.releaseLock({ workflowId: "lock-free", guard: { fenceToken: b.token } });
      });

      it("releasing many locks concurrently frees every one of them", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        const ids = Array.from({ length: 8 }, (_, i) => `lock-many-${i}`);
        const held = await Promise.all(
          ids.map((id) => s.tryLock({ workflowId: id, lockDurationMs: 30_000 })),
        );
        expect(held.every((r) => r.acquired)).toBe(true);
        await Promise.all(
          ids.map((id, i) =>
            s.releaseLock({ workflowId: id, guard: { fenceToken: held[i]!.token } }),
          ),
        );

        const again = await Promise.all(
          ids.map((id) => peer.tryLock({ workflowId: id, lockDurationMs: 30_000 })),
        );
        expect(again.every((r) => r.acquired)).toBe(true);
        await Promise.all(
          ids.map((id, i) =>
            peer.releaseLock({ workflowId: id, guard: { fenceToken: again[i]!.token } }),
          ),
        );
      });

      it("an expired lock can be re-acquired with a newer token", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        const a = await s.tryLock({ workflowId: "lock-exp", lockDurationMs: 1 });
        expect(a.acquired).toBe(true);
        await lockLapsed({ storage: s, workflowId: "lock-exp" });
        const b = await peer.tryLock({ workflowId: "lock-exp", lockDurationMs: 30_000 });
        expect(b.acquired).toBe(true);
        expect(b.token).toBeDefined();
        expect(b.token).not.toBe(a.token);
        await peer.releaseLock({ workflowId: "lock-exp", guard: { fenceToken: b.token } });
      });

      it("heartbeat extends the lock past its original expiry", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        const a = await s.tryLock({ workflowId: "lock-hb", lockDurationMs: 600 });
        expect(a.acquired).toBe(true);
        await s.heartbeat({
          workflowId: "lock-hb",
          lockDurationMs: 60_000,
          guard: { fenceToken: a.token },
        });
        await sleep(900);
        expect(
          (await peer.tryLock({ workflowId: "lock-hb", lockDurationMs: 30_000 })).acquired,
        ).toBe(false);
        await s.releaseLock({ workflowId: "lock-hb", guard: { fenceToken: a.token } });
      });

      it("a stale holder's release does not free the new holder's lock", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        const stale = await s.tryLock({ workflowId: "lock-stale-rel", lockDurationMs: 1 });
        await lockLapsed({ storage: s, workflowId: "lock-stale-rel" });
        const fresh = await peer.tryLock({ workflowId: "lock-stale-rel", lockDurationMs: 30_000 });
        expect(fresh.acquired).toBe(true);

        await s.releaseLock({ workflowId: "lock-stale-rel", guard: { fenceToken: stale.token } });
        expect(
          (await s.tryLock({ workflowId: "lock-stale-rel", lockDurationMs: 30_000 })).acquired,
        ).toBe(false);
        await peer.releaseLock({
          workflowId: "lock-stale-rel",
          guard: { fenceToken: fresh.token },
        });
      });

      it("tryLockAndLoad returns lock=true + the current state in one call", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "lal-ok",
          workflowName: "test",
          input: { amount: 42 },
        });
        const res = await s.tryLockAndLoad({ workflowId: "lal-ok", lockDurationMs: 30_000 });
        expect(res.locked).toBe(true);
        expect(res.state).not.toBeNull();
        expect(res.state!.workflowId).toBe("lal-ok");
        expect(res.state!.input).toEqual({ amount: 42 });
        await s.releaseLock({ workflowId: "lal-ok" });
      });

      it("tryLockAndLoad returns state=null when the workflow doesn't exist", async () => {
        const s = await getStorage();
        const res = await s.tryLockAndLoad({ workflowId: "lal-missing", lockDurationMs: 30_000 });
        expect(res.locked).toBe(true);
        expect(res.state).toBeNull();
        await s.releaseLock({ workflowId: "lal-missing" });
      });
    });

    // -------------------------------------------------------------------
    // fencing — optional; backends that don't return a token are exempt
    // -------------------------------------------------------------------

    describe("fencing", () => {
      it("tryLock returns a token that saveStepResult accepts", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "fence-ok", workflowName: "t", input: {} });
        const { acquired, token } = await s.tryLock({
          workflowId: "fence-ok",
          lockDurationMs: 30_000,
        });
        expect(acquired).toBe(true);
        expect(token).toBeDefined();
        await s.saveStepResult({
          workflowId: "fence-ok",
          stepName: "s1",
          result: "ok",
          durationMs: 1,
          startedAt: new Date(),
          guard: { fenceToken: token },
        });
        const state = await s.loadWorkflow("fence-ok");
        expect(state?.steps["s1"]?.result).toBe("ok");
        await s.releaseLock({ workflowId: "fence-ok", guard: { fenceToken: token } });
      });

      it("stale-token write is rejected after the lock moves on", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "fence-stale", workflowName: "t", input: {} });
        // A acquires → stale.
        const { token: staleToken } = await s.tryLock({
          workflowId: "fence-stale",
          lockDurationMs: 1,
        });
        expect(staleToken).toBeDefined();
        await lockLapsed({ storage: s, workflowId: "fence-stale" });
        // B acquires fresh token for the same workflow.
        const { acquired: bAcquired, token: freshToken } = await s.tryLock({
          workflowId: "fence-stale",
          lockDurationMs: 30_000,
        });
        expect(bAcquired).toBe(true);
        expect(freshToken).not.toBe(staleToken);

        // A tries to write with its stale token — must be rejected.
        await expect(
          s.saveStepResult({
            workflowId: "fence-stale",
            stepName: "stale-step",
            result: "should-not-persist",
            durationMs: 1,
            startedAt: new Date(),
            guard: { fenceToken: staleToken },
          }),
        ).rejects.toMatchObject({ _tag: "FenceTokenMismatchError" });

        // B's fresh write still works.
        await s.saveStepResult({
          workflowId: "fence-stale",
          stepName: "fresh-step",
          result: "kept",
          durationMs: 1,
          startedAt: new Date(),
          guard: { fenceToken: freshToken },
        });
        const state = await s.loadWorkflow("fence-stale");
        expect(state?.steps["stale-step"]).toBeUndefined();
        expect(state?.steps["fresh-step"]?.result).toBe("kept");
        await s.releaseLock({ workflowId: "fence-stale", guard: { fenceToken: freshToken } });
      });

      it("a stale token cannot reset steps after another owner takes the lease", async () => {
        const s = await getStorage();
        if (!s.resetSteps) return;
        await s.createWorkflow({ workflowId: "fence-reset", workflowName: "t", input: {} });
        await s.saveStepResult({
          workflowId: "fence-reset",
          stepName: "keep",
          result: "preserved",
          durationMs: 1,
          startedAt: new Date(),
        });
        const stale = await s.tryLock({ workflowId: "fence-reset", lockDurationMs: 1 });
        expect(stale.acquired).toBe(true);
        expect(stale.token).toBeDefined();
        await lockLapsed({ storage: s, workflowId: "fence-reset" });
        const fresh = await (
          await getPeer(s)
        ).tryLock({
          workflowId: "fence-reset",
          lockDurationMs: 30_000,
        });
        expect(fresh.acquired).toBe(true);

        await expect(
          s.resetSteps({
            workflowId: "fence-reset",
            stepNames: ["keep"],
            guard: { fenceToken: stale.token },
          }),
        ).rejects.toMatchObject({ _tag: "FenceTokenMismatchError" });
        expect((await s.loadWorkflow("fence-reset"))?.steps.keep?.result).toBe("preserved");
        await s.releaseLock({ workflowId: "fence-reset", guard: { fenceToken: fresh.token } });
      });

      it("tryLockAndLoad round-trips the token to saveStepResult", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "fence-lal", workflowName: "t", input: {} });
        const res = await s.tryLockAndLoad({ workflowId: "fence-lal", lockDurationMs: 30_000 });
        expect(res.locked).toBe(true);
        expect(res.token).toBeDefined();
        await s.saveStepResult({
          workflowId: "fence-lal",
          stepName: "s",
          result: 1,
          durationMs: 1,
          startedAt: new Date(),
          guard: { fenceToken: res.token },
        });
        const state = await s.loadWorkflow("fence-lal");
        expect(state?.steps["s"]?.result).toBe(1);
        await s.releaseLock({ workflowId: "fence-lal", guard: { fenceToken: res.token } });
      });

      it("a stale token cannot complete or fail the workflow", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        await s.createWorkflow({ workflowId: "fence-term", workflowName: "t", input: {} });
        const stale = await s.tryLock({ workflowId: "fence-term", lockDurationMs: 1 });
        await lockLapsed({ storage: s, workflowId: "fence-term" });
        const fresh = await peer.tryLock({ workflowId: "fence-term", lockDurationMs: 30_000 });
        expect(fresh.acquired).toBe(true);

        await expect(
          s.completeWorkflow({
            workflowId: "fence-term",
            result: "late",
            guard: { fenceToken: stale.token },
          }),
        ).rejects.toMatchObject({ _tag: "FenceTokenMismatchError" });
        await expect(
          s.failWorkflow({
            workflowId: "fence-term",
            error: "late",
            guard: { fenceToken: stale.token },
          }),
        ).rejects.toMatchObject({ _tag: "FenceTokenMismatchError" });
        expect((await s.loadWorkflow("fence-term"))!.status).toBe("pending");
        await peer.releaseLock({ workflowId: "fence-term", guard: { fenceToken: fresh.token } });
      });

      it("tokens are never reused across instances", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        await s.createWorkflow({ workflowId: "fence-reuse", workflowName: "t", input: {} });
        const first = await s.tryLock({ workflowId: "fence-reuse", lockDurationMs: 30_000 });
        await s.releaseLock({ workflowId: "fence-reuse", guard: { fenceToken: first.token } });
        const second = await peer.tryLock({ workflowId: "fence-reuse", lockDurationMs: 30_000 });
        expect(second.acquired).toBe(true);
        expect(second.token).not.toBe(first.token);

        await expect(
          s.saveStepResult({
            workflowId: "fence-reuse",
            stepName: "late",
            result: 1,
            durationMs: 1,
            startedAt: new Date(),
            guard: { fenceToken: first.token },
          }),
        ).rejects.toMatchObject({ _tag: "FenceTokenMismatchError" });
        await peer.releaseLock({ workflowId: "fence-reuse", guard: { fenceToken: second.token } });
      });
    });

    // -------------------------------------------------------------------
    // fencing — every fenced write, against a stale and an expired token
    // -------------------------------------------------------------------

    const fenceAt = new Date("2026-01-01T00:00:00.000Z");
    const suspendOf = (s: WorkflowStorage) => s as WorkflowStorage & JournalStore;
    const attemptsOf = (s: WorkflowStorage) => s as WorkflowStorage & StepAttemptStore;
    const ledgerOf = (s: WorkflowStorage) => s as WorkflowStorage & CompensationLedgerStore;
    const checkpointOf = (s: WorkflowStorage) => s as WorkflowStorage & StepCheckpointStore;
    const progressOf = (s: WorkflowStorage) => s as WorkflowStorage & StepProgressStore;
    const hasSuspend = (s: WorkflowStorage): boolean => hasCapability(s, "journal");
    const attemptFor = (workflowId: string): StepAttemptRecord => ({
      workflowId,
      stepName: "s",
      attempt: 1,
      type: "execution",
      status: "completed",
      result: 1,
      durationMs: 1,
      startedAt: fenceAt,
      completedAt: fenceAt,
    });
    /** Everything a fenced write can touch for workflow `id`. */
    async function fencedSnapshot(s: WorkflowStorage, id: string): Promise<unknown> {
      return {
        workflow: await s.loadWorkflow(id),
        child: await s.loadWorkflow(`${id}-child`),
        journal: hasCapability(s, "journal")
          ? await s.loadJournal({ workflowId: id, stepName: "j" })
          : [],
        stream: await s.readStreamChunks({ workflowId: id, streamId: "out" }),
        attempts: hasCapability(s, "stepAttempts")
          ? await s.loadStepAttempts({ workflowId: id })
          : [],
        runs: await s.loadRunHistory({ workflowId: id }),
      };
    }
    const rejectsStale = (write: () => Promise<unknown>) =>
      expect(write()).rejects.toMatchObject({ _tag: "FenceTokenMismatchError" });

    describe("fencing — every fenced write", () => {
      interface FencedWriteCase {
        /** Slug: names the test and the workflow id. */
        readonly name: string;
        /** Skip the case when the storage lacks the method. */
        readonly supported?: (s: WorkflowStorage) => boolean | Promise<boolean>;
        /** Unfenced setup the write needs (an entry to complete, ...). */
        readonly seed?: (s: WorkflowStorage, id: string) => Promise<unknown>;
        readonly write: (s: WorkflowStorage, id: string, guard: FenceGuard) => Promise<unknown>;
      }

      const cases: FencedWriteCase[] = [
        {
          name: "saveStepResult",
          write: (s, id, g) =>
            s.saveStepResult({
              workflowId: id,
              stepName: "s",
              result: 1,
              durationMs: 1,
              startedAt: fenceAt,
              guard: g,
            }),
        },
        {
          name: "batchSaveStepResults",
          write: (s, id, g) =>
            s.batchSaveStepResults({
              records: [
                { workflowId: id, stepName: "a", result: 1, durationMs: 1, startedAt: fenceAt },
                { workflowId: id, stepName: "b", result: 2, durationMs: 1, startedAt: fenceAt },
              ],
              guard: g,
            }),
        },
        {
          name: "saveStepFailure",
          write: (s, id, g) =>
            s.saveStepFailure({
              workflowId: id,
              stepName: "s",
              error: "boom",
              durationMs: 1,
              startedAt: fenceAt,
              guard: g,
            }),
        },
        {
          name: "saveTaskResult",
          write: (s, id, g) =>
            s.saveTaskResult({ workflowId: id, stepName: "m", taskIndex: 0, result: 1, guard: g }),
        },
        {
          name: "saveTaskFailure",
          write: (s, id, g) =>
            s.saveTaskFailure({
              workflowId: id,
              stepName: "m",
              taskIndex: 0,
              error: "boom",
              guard: g,
            }),
        },
        {
          name: "completeWorkflow",
          write: (s, id, g) => s.completeWorkflow({ workflowId: id, result: "done", guard: g }),
        },
        {
          name: "failWorkflow",
          write: (s, id, g) => s.failWorkflow({ workflowId: id, error: "boom", guard: g }),
        },
        {
          name: "tripwireWorkflow",
          supported: (st) => hasCapability(st, "tripwire"),
          write: (s, id, g) => s.tripwireWorkflow!({ workflowId: id, reason: "why", guard: g }),
        },
        {
          name: "cancelWorkflow",
          write: (s, id, g) => s.cancelWorkflow({ workflowId: id, guard: g }),
        },
        {
          name: "suspendWorkflow",
          write: (s, id, g) =>
            s.suspendWorkflow({
              workflowId: id,
              stepName: "s",
              stepUpdate: { status: "sleeping", wakeAt: fenceAt },
              guard: g,
            }),
        },
        {
          name: "setWorkflowMetadata",
          write: (s, id, g) =>
            s.setWorkflowMetadata({ workflowId: id, patch: { progress: 1 }, guard: g }),
        },
        {
          name: "startFreshRun",
          write: (s, id, g) => s.startFreshRun({ workflowId: id, guard: g }),
        },
        {
          name: "appendStreamChunk",
          write: (s, id, g) =>
            s.appendStreamChunk({
              workflowId: id,
              streamId: "out",
              payload: 1,
              appendedBy: "workflow",
              guard: g,
            }),
        },
        {
          name: "createWorkflow-child",
          write: (s, id, g) =>
            s.createWorkflow({
              workflowId: `${id}-child`,
              workflowName: "child",
              input: {},
              parentWorkflowId: id,
              guard: g,
            }),
        },
        {
          name: "saveStepAttempt",
          supported: (st) => hasCapability(st, "stepAttempts"),
          write: (s, id, g) => attemptsOf(s).saveStepAttempt({ record: attemptFor(id), guard: g }),
        },
        {
          name: "checkpointStep",
          supported: (st) => hasCapability(st, "stepCheckpoint"),
          write: (s, id, g) =>
            checkpointOf(s).checkpointStep({
              workflowId: id,
              stepName: "s",
              outcome: { kind: "completed", result: 1, durationMs: 1, startedAt: fenceAt },
              attempts: [attemptFor(id)],
              guard: g,
            }),
        },
        {
          name: "saveStepProgress",
          supported: (st) => hasCapability(st, "stepProgress"),
          write: (s, id, g) =>
            progressOf(s).saveStepProgress({
              workflowId: id,
              stepName: "s",
              progress: { phase: "running", attempt: 1, at: fenceAt },
              guard: g,
            }),
        },
        {
          name: "beginCompensation",
          supported: (st) => hasCapability(st, "compensationLedger"),
          write: (s, id, g) =>
            ledgerOf(s).beginCompensation({
              workflowId: id,
              error: "boom",
              errorTag: "Boom",
              guard: g,
            }),
        },
        {
          name: "saveStepCompensation",
          supported: (st) => hasCapability(st, "compensationLedger"),
          seed: (s, id) =>
            s.saveStepResult({
              workflowId: id,
              stepName: "s",
              result: 1,
              durationMs: 1,
              startedAt: fenceAt,
            }),
          write: (s, id, g) =>
            ledgerOf(s).saveStepCompensation({
              workflowId: id,
              stepName: "s",
              status: "compensated",
              guard: g,
            }),
        },
        {
          name: "appendEntry",
          supported: (st) => hasCapability(st, "journal"),
          write: (s, id, g) =>
            suspendOf(s).appendEntry({
              workflowId: id,
              stepName: "j",
              activityIndex: 0,
              activityName: "a",
              exit: { tag: "Success", value: 1 },
              guard: g,
            }),
        },
        {
          name: "appendPendingEntry",
          supported: hasSuspend,
          write: (s, id, g) =>
            suspendOf(s).appendPendingEntry({
              workflowId: id,
              stepName: "j",
              activityIndex: 0,
              activityName: "a",
              stepType: "activity",
              guard: g,
            }),
        },
        {
          name: "completePendingEntry",
          supported: hasSuspend,
          seed: (s, id) =>
            suspendOf(s).appendPendingEntry({
              workflowId: id,
              stepName: "j",
              activityIndex: 0,
              activityName: "a",
              stepType: "activity",
            }),
          write: (s, id, g) =>
            suspendOf(s).completePendingEntry({
              workflowId: id,
              stepName: "j",
              activityIndex: 0,
              exit: { tag: "Success", value: 1 },
              guard: g,
            }),
        },
        {
          name: "discardJournalEntries",
          supported: (s) => hasSuspend(s),
          seed: (s, id) =>
            suspendOf(s).appendEntry({
              workflowId: id,
              stepName: "j",
              activityIndex: 0,
              activityName: "a",
              exit: { tag: "Failure", error: "boom" },
            }),
          write: (s, id, g) =>
            suspendOf(s).discardJournalEntries({
              workflowId: id,
              stepName: "j",
              slots: [{ activityIndex: 0, branchPath: "" }],
              guard: g,
            }),
        },
      ];

      for (const scenario of ["taken-over", "expired"] as const) {
        const how =
          scenario === "taken-over"
            ? "after another holder took the lock over"
            : "after the lock expired, before any takeover";
        for (const c of cases) {
          it(`${c.name}: a stale token is rejected ${how} and writes nothing`, async () => {
            const s = await getStorage();
            const peer = await getPeer(s);
            if (c.supported && !(await c.supported(s))) return;
            const id = `fw-${scenario}-${c.name}`;
            await s.createWorkflow({ workflowId: id, workflowName: "t", input: {} });
            await c.seed?.(s, id);

            const stale = await s.tryLock({ workflowId: id, lockDurationMs: 1 });
            expect(stale.acquired).toBe(true);
            if (stale.token === undefined) return; // backend without fencing
            await lockLapsed({ storage: s, workflowId: id });
            const takeover =
              scenario === "taken-over"
                ? await peer.tryLock({ workflowId: id, lockDurationMs: 30_000 })
                : undefined;
            if (takeover) expect(takeover.acquired).toBe(true);

            const before = await fencedSnapshot(s, id);
            await rejectsStale(() => c.write(s, id, { fenceToken: stale.token }));
            expect(await fencedSnapshot(s, id)).toEqual(before);

            // The live holder's token passes the same fence.
            const live =
              takeover ?? (await peer.tryLock({ workflowId: id, lockDurationMs: 30_000 }));
            expect(live.acquired).toBe(true);
            await c.write(peer, id, { fenceToken: live.token });
            expect(await fencedSnapshot(s, id)).not.toEqual(before);
            await peer.releaseLock({ workflowId: id, guard: { fenceToken: live.token } });
          });
        }
      }

      it("a fenced heartbeat rejects once its lock expired, before any takeover", async () => {
        const s = await getStorage();
        const held = await s.tryLock({ workflowId: "fw-hb-expired", lockDurationMs: 1 });
        if (held.token === undefined) return; // backend without fencing
        await lockLapsed({ storage: s, workflowId: "fw-hb-expired" });
        await rejectsStale(() =>
          s.heartbeat({
            workflowId: "fw-hb-expired",
            lockDurationMs: 30_000,
            guard: { fenceToken: held.token },
          }),
        );
        // The expired lease was not revived: another worker can take the run.
        const peer = await getPeer(s);
        const next = await peer.tryLock({ workflowId: "fw-hb-expired", lockDurationMs: 30_000 });
        expect(next.acquired).toBe(true);
        await peer.releaseLock({ workflowId: "fw-hb-expired", guard: { fenceToken: next.token } });
      });
    });

    // -------------------------------------------------------------------
    // zombie worker — a holder stalls past its lease, another takes over
    // -------------------------------------------------------------------

    describe("zombie worker", () => {
      it("every write of a stalled holder fails after a takeover; the new holder's state stays intact", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        const id = "zombie-1";
        const journaled = hasSuspend(s);
        await s.createWorkflow({ workflowId: id, workflowName: "t", input: {} });

        // Worker A holds a short lease and makes progress.
        const a = await s.tryLock({ workflowId: id, lockDurationMs: 300 });
        if (a.token === undefined) return; // backend without fencing
        const aGuard = { fenceToken: a.token };
        await s.saveStepResult({
          workflowId: id,
          stepName: "one",
          result: "a",
          durationMs: 1,
          startedAt: fenceAt,
          guard: aGuard,
        });
        if (journaled) {
          await suspendOf(s).appendPendingEntry({
            workflowId: id,
            stepName: "j",
            activityIndex: 0,
            activityName: "act",
            stepType: "activity",
            guard: aGuard,
          });
        }

        // A stalls past its lease without heartbeating; B takes the run over.
        await sleep(400);
        const b = await peer.tryLock({ workflowId: id, lockDurationMs: 30_000 });
        expect(b.acquired).toBe(true);
        const bGuard = { fenceToken: b.token };
        await peer.saveStepResult({
          workflowId: id,
          stepName: "one",
          result: "b",
          durationMs: 1,
          startedAt: fenceAt,
          guard: bGuard,
        });
        if (journaled) {
          await suspendOf(peer).completePendingEntry({
            workflowId: id,
            stepName: "j",
            activityIndex: 0,
            exit: { tag: "Success", value: "b" },
            guard: bGuard,
          });
        }
        await peer.setWorkflowMetadata({ workflowId: id, patch: { owner: "b" }, guard: bGuard });
        const bState = await fencedSnapshot(s, id);

        // A wakes up and carries on as if it still held the run: every
        // write fails.
        await rejectsStale(() =>
          s.heartbeat({ workflowId: id, lockDurationMs: 30_000, guard: aGuard }),
        );
        await rejectsStale(() =>
          s.saveStepResult({
            workflowId: id,
            stepName: "two",
            result: "a",
            durationMs: 1,
            startedAt: fenceAt,
            guard: aGuard,
          }),
        );
        await rejectsStale(() =>
          s.batchSaveStepResults({
            records: [
              { workflowId: id, stepName: "one", result: "a2", durationMs: 1, startedAt: fenceAt },
            ],
            guard: aGuard,
          }),
        );
        await rejectsStale(() =>
          s.saveStepFailure({
            workflowId: id,
            stepName: "two",
            error: "a",
            durationMs: 1,
            startedAt: fenceAt,
            guard: aGuard,
          }),
        );
        await rejectsStale(() =>
          s.saveTaskResult({
            workflowId: id,
            stepName: "m",
            taskIndex: 0,
            result: "a",
            guard: aGuard,
          }),
        );
        await rejectsStale(() =>
          s.saveTaskFailure({
            workflowId: id,
            stepName: "m",
            taskIndex: 0,
            error: "a",
            guard: aGuard,
          }),
        );
        await rejectsStale(() =>
          s.suspendWorkflow({
            workflowId: id,
            stepName: "two",
            stepUpdate: { status: "sleeping", wakeAt: fenceAt },
            guard: aGuard,
          }),
        );
        await rejectsStale(() =>
          s.setWorkflowMetadata({ workflowId: id, patch: { owner: "a" }, guard: aGuard }),
        );
        await rejectsStale(() =>
          s.appendStreamChunk({
            workflowId: id,
            streamId: "out",
            payload: "a",
            appendedBy: "workflow",
            guard: aGuard,
          }),
        );
        await rejectsStale(() =>
          s.createWorkflow({
            workflowId: `${id}-child`,
            workflowName: "child",
            input: {},
            parentWorkflowId: id,
            guard: aGuard,
          }),
        );
        if (hasCapability(s, "stepAttempts")) {
          await rejectsStale(() =>
            attemptsOf(s).saveStepAttempt({ record: attemptFor(id), guard: aGuard }),
          );
        }
        if (journaled) {
          const j = suspendOf(s);
          await rejectsStale(() =>
            j.completePendingEntry({
              workflowId: id,
              stepName: "j",
              activityIndex: 0,
              exit: { tag: "Success", value: "a" },
              guard: aGuard,
            }),
          );
          await rejectsStale(() =>
            j.appendEntry({
              workflowId: id,
              stepName: "j",
              activityIndex: 1,
              activityName: "act",
              exit: { tag: "Success", value: "a" },
              guard: aGuard,
            }),
          );
          await rejectsStale(() =>
            j.appendPendingEntry({
              workflowId: id,
              stepName: "j",
              activityIndex: 2,
              activityName: "nap",
              stepType: "sleep",
              wakeAt: fenceAt,
              guard: aGuard,
            }),
          );
          await rejectsStale(() =>
            j.discardJournalEntries({
              workflowId: id,
              stepName: "j",
              slots: [{ activityIndex: 0, branchPath: "" }],
              guard: aGuard,
            }),
          );
        }
        await rejectsStale(() => s.startFreshRun({ workflowId: id, guard: aGuard }));
        await rejectsStale(() =>
          s.completeWorkflow({ workflowId: id, result: "a", guard: aGuard }),
        );
        await rejectsStale(() => s.failWorkflow({ workflowId: id, error: "a", guard: aGuard }));
        if (hasCapability(s, "tripwire")) {
          await rejectsStale(() =>
            s.tripwireWorkflow({ workflowId: id, reason: "a", guard: aGuard }),
          );
        }
        await rejectsStale(() => s.cancelWorkflow({ workflowId: id, guard: aGuard }));
        // A's release is a no-op: B keeps the lock.
        await s.releaseLock({ workflowId: id, guard: aGuard });

        expect(await fencedSnapshot(s, id)).toEqual(bState);
        expect((await s.tryLock({ workflowId: id, lockDurationMs: 30_000 })).acquired).toBe(false);

        // B is unaffected and finishes the run.
        await peer.heartbeat({ workflowId: id, lockDurationMs: 30_000, guard: bGuard });
        await peer.completeWorkflow({ workflowId: id, result: "b", guard: bGuard });
        const final = (await s.loadWorkflow(id))!;
        expect(final.status).toBe("completed");
        expect(final.result).toBe("b");
        expect(final.steps["one"]?.result).toBe("b");
        expect(final.steps["two"]).toBeUndefined();
        expect(final.metadata).toEqual({ owner: "b" });
        await peer.releaseLock({ workflowId: id, guard: bGuard });
      });
    });

    // -------------------------------------------------------------------
    // startFreshRun
    // -------------------------------------------------------------------

    describe("startFreshRun", () => {
      it("increments run counter", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "fresh-1", workflowName: "test", input: {} });
        expect((await s.loadWorkflow("fresh-1"))!.run).toBe(1);

        const newRun = await s.startFreshRun({ workflowId: "fresh-1" });
        expect(newRun).toBe(2);

        const state = await s.loadWorkflow("fresh-1");
        expect(state!.run).toBe(2);
        expect(state!.status).toBe("pending");
        expect(state!.result).toBeUndefined();
        expect(state!.startedAt).toBeUndefined();
      });

      it("nextInput replaces the stored input; without it the input stays", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "fresh-input",
          workflowName: "test",
          input: { count: 0 },
        });
        await s.startFreshRun({ workflowId: "fresh-input" });
        expect((await s.loadWorkflow("fresh-input"))!.input).toEqual({ count: 0 });

        await s.startFreshRun({ workflowId: "fresh-input", nextInput: { value: { count: 1 } } });
        const state = await s.loadWorkflow("fresh-input");
        expect(state!.run).toBe(3);
        expect(state!.input).toEqual({ count: 1 });

        // A repeat with a stale expectedRun changes nothing, the input included.
        await s.startFreshRun({
          workflowId: "fresh-input",
          expectedRun: 2,
          nextInput: { value: { count: 99 } },
        });
        expect((await s.loadWorkflow("fresh-input"))!.input).toEqual({ count: 1 });
      });

      it("old run steps are not loaded", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "fresh-2", workflowName: "test", input: {} });
        await s.saveStepResult({
          workflowId: "fresh-2",
          stepName: "old-step",
          result: "old",
          durationMs: 10,
          startedAt: new Date(),
        });

        // Step exists in run 1
        expect((await s.loadWorkflow("fresh-2"))!.steps["old-step"]).toBeDefined();

        // After fresh run, steps from run 1 are not loaded
        await s.startFreshRun({ workflowId: "fresh-2" });
        const state = await s.loadWorkflow("fresh-2");
        expect(state!.run).toBe(2);
        expect(Object.keys(state!.steps)).toHaveLength(0);
      });

      it("loadWorkflow always returns the latest run", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "fresh-3", workflowName: "test", input: {} });
        await s.saveStepResult({
          workflowId: "fresh-3",
          stepName: "step-a",
          result: "run-1-result",
          durationMs: 10,
          startedAt: new Date(),
        });
        await s.completeWorkflow({ workflowId: "fresh-3", result: "result-1" });

        // Fresh run → run 2
        await s.startFreshRun({ workflowId: "fresh-3" });
        await s.saveStepResult({
          workflowId: "fresh-3",
          stepName: "step-a",
          result: "run-2-result",
          durationMs: 10,
          startedAt: new Date(),
        });
        await s.completeWorkflow({ workflowId: "fresh-3", result: "result-2" });

        // loadWorkflow returns latest run
        const state = await s.loadWorkflow("fresh-3");
        expect(state!.run).toBe(2);
        expect(state!.result).toBe("result-2");
        expect(state!.steps["step-a"]!.result).toBe("run-2-result");
      });
    });

    // -------------------------------------------------------------------
    // loadRunHistory
    // -------------------------------------------------------------------

    describe("loadRunHistory", () => {
      it("returns all runs newest first", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "hist-1", workflowName: "test", input: {} });
        await s.saveStepResult({
          workflowId: "hist-1",
          stepName: "compute",
          result: "v1",
          durationMs: 10,
          startedAt: new Date(),
        });
        await s.completeWorkflow({ workflowId: "hist-1", result: "result-1" });

        await s.startFreshRun({ workflowId: "hist-1" });
        await s.saveStepResult({
          workflowId: "hist-1",
          stepName: "compute",
          result: "v2",
          durationMs: 10,
          startedAt: new Date(),
        });
        await s.completeWorkflow({ workflowId: "hist-1", result: "result-2" });

        await s.startFreshRun({ workflowId: "hist-1" });
        await s.saveStepResult({
          workflowId: "hist-1",
          stepName: "compute",
          result: "v3",
          durationMs: 10,
          startedAt: new Date(),
        });
        await s.completeWorkflow({ workflowId: "hist-1", result: "result-3" });

        const history = await s.loadRunHistory({ workflowId: "hist-1" });
        expect(history).toHaveLength(3);
        expect(history[0]!.run).toBe(3); // newest first
        expect(history[1]!.run).toBe(2);
        expect(history[2]!.run).toBe(1);
        expect(history[0]!.steps["compute"]!.result).toBe("v3");
        expect(history[2]!.steps["compute"]!.result).toBe("v1");
      });

      it("returns empty array for non-existent workflow", async () => {
        const s = await getStorage();
        expect(await s.loadRunHistory({ workflowId: "nonexistent" })).toEqual([]);
      });

      it("supports pagination with limit and offset", async () => {
        const s = await getStorage();
        const now = new Date();
        await s.createWorkflow({ workflowId: "hist-2", workflowName: "test", input: {} });
        await s.saveStepResult({
          workflowId: "hist-2",
          stepName: "s",
          result: "r1",
          durationMs: 1,
          startedAt: now,
        });
        await s.completeWorkflow({ workflowId: "hist-2", result: "r1" });
        await s.startFreshRun({ workflowId: "hist-2" });
        await s.saveStepResult({
          workflowId: "hist-2",
          stepName: "s",
          result: "r2",
          durationMs: 1,
          startedAt: now,
        });
        await s.completeWorkflow({ workflowId: "hist-2", result: "r2" });
        await s.startFreshRun({ workflowId: "hist-2" });
        await s.saveStepResult({
          workflowId: "hist-2",
          stepName: "s",
          result: "r3",
          durationMs: 1,
          startedAt: now,
        });
        await s.completeWorkflow({ workflowId: "hist-2", result: "r3" });

        // First page
        const page1 = await s.loadRunHistory({ workflowId: "hist-2", limit: 2 });
        expect(page1).toHaveLength(2);
        expect(page1[0]!.run).toBe(3);
        expect(page1[1]!.run).toBe(2);

        // Second page
        const page2 = await s.loadRunHistory({ workflowId: "hist-2", limit: 2, offset: 2 });
        expect(page2).toHaveLength(1);
        expect(page2[0]!.run).toBe(1);
      });

      it("preserves status and result for archived runs", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "hist-meta-1", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "hist-meta-1", result: "first-result" });

        await s.startFreshRun({ workflowId: "hist-meta-1" });
        await s.failWorkflow({ workflowId: "hist-meta-1", error: "boom" });

        await s.startFreshRun({ workflowId: "hist-meta-1" });

        const history = await s.loadRunHistory({ workflowId: "hist-meta-1" });
        expect(history).toHaveLength(3);

        // Current run (3) — pending, no result
        expect(history[0]!.run).toBe(3);
        expect(history[0]!.status).toBe("pending");
        expect(history[0]!.result).toBeUndefined();
        expect(history[0]!.error).toBeUndefined();

        // Archived run 2 — failed with error
        expect(history[1]!.run).toBe(2);
        expect(history[1]!.status).toBe("failed");
        expect(history[1]!.error).toBe("boom");

        // Archived run 1 — completed with result
        expect(history[2]!.run).toBe(1);
        expect(history[2]!.status).toBe("completed");
        expect(history[2]!.result).toBe("first-result");
      });

      it("preserves completedAt for archived runs", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "hist-meta-2", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "hist-meta-2", result: "done" });

        await s.startFreshRun({ workflowId: "hist-meta-2" });

        const history = await s.loadRunHistory({ workflowId: "hist-meta-2" });
        expect(history[1]!.run).toBe(1);
        expect(history[1]!.completedAt).toBeInstanceOf(Date);
      });

      it("includes current run even with no steps", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "hist-3", workflowName: "test", input: {} });

        const history = await s.loadRunHistory({ workflowId: "hist-3" });
        expect(history).toHaveLength(1);
        expect(history[0]!.run).toBe(1);
        expect(history[0]!.status).toBe("pending");
      });
    });

    // -------------------------------------------------------------------
    // purgeCompleted
    // -------------------------------------------------------------------

    describe("purgeCompleted", () => {
      if (options.createNamespaced) {
        it("a namespaced storage purges its own namespace only", async () => {
          const base = await getStorage();
          const ns = `purge-ns-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`;
          const scoped = await options.createNamespaced!({ storage: base, namespace: ns });
          await scoped.createWorkflow({ workflowId: `${ns}-mine`, workflowName: "t", input: {} });
          await scoped.completeWorkflow({ workflowId: `${ns}-mine`, result: "ok" });
          await scoped.createWorkflow({
            workflowId: `${ns}-theirs`,
            workflowName: "t",
            input: {},
            namespace: `${ns}-other`,
          });
          await scoped.completeWorkflow({ workflowId: `${ns}-theirs`, result: "ok" });

          const everything = { from: new Date(0), to: new Date(Date.now() + 60_000), limit: 100 };
          expect(await scoped.purgeCompleted(everything)).toBe(1);
          expect(await scoped.loadWorkflow(`${ns}-mine`)).toBeNull();
          expect(await scoped.loadWorkflow(`${ns}-theirs`)).not.toBeNull();
        });
      }

      it("purges completed workflow older than maxAge", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "purge-c1", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "purge-c1", result: "done" });

        // Completed just now — should NOT be purged with 1h threshold
        const deleted = await s.purgeCompleted({ olderThanMs: 3_600_000, limit: 100 });
        expect(deleted).toBe(0);
        expect(await s.loadWorkflow("purge-c1")).not.toBeNull();
      });

      it("purges failed workflow older than maxAge", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "purge-f1", workflowName: "test", input: {} });
        await s.failWorkflow({ workflowId: "purge-f1", error: "boom" });

        const deleted = await s.purgeCompleted({ olderThanMs: 3_600_000, limit: 100 });
        expect(deleted).toBe(0);
        expect(await s.loadWorkflow("purge-f1")).not.toBeNull();
      });

      it("never purges running workflows", async () => {
        const s = await getStorage();
        const before = new Date();
        await new Promise((r) => setTimeout(r, 10));
        await s.createWorkflow({ workflowId: "purge-r1", workflowName: "test", input: {} });
        await new Promise((r) => setTimeout(r, 10));
        const after = new Date();

        // Range covers the creation window — but running workflows have no completedAt
        const deleted = await s.purgeCompleted({ from: before, to: after, limit: 100 });
        expect(deleted).toBe(0);
        expect(await s.loadWorkflow("purge-r1")).not.toBeNull();
      });

      it("never purges suspended workflows", async () => {
        const s = await getStorage();
        const before = new Date();
        await new Promise((r) => setTimeout(r, 10));
        await s.createWorkflow({ workflowId: "purge-s1", workflowName: "test", input: {} });
        await s.suspendWorkflow({
          workflowId: "purge-s1",
          stepName: "wait",
          stepUpdate: {
            status: "sleeping",
            stepType: "sleep",
            wakeAt: new Date(Date.now() + 60_000),
          },
        });
        await new Promise((r) => setTimeout(r, 10));
        const after = new Date();

        const deleted = await s.purgeCompleted({ from: before, to: after, limit: 100 });
        expect(deleted).toBe(0);
        expect(await s.loadWorkflow("purge-s1")).not.toBeNull();
      });

      it("respects batch limit", async () => {
        const s = await getStorage();
        const before = new Date();
        await new Promise((r) => setTimeout(r, 10));

        await s.createWorkflow({ workflowId: "purge-b1", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "purge-b1", result: "done" });
        await s.createWorkflow({ workflowId: "purge-b2", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "purge-b2", result: "done" });
        await s.createWorkflow({ workflowId: "purge-b3", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "purge-b3", result: "done" });

        await new Promise((r) => setTimeout(r, 10));
        const after = new Date();

        // limit=2 within scoped range — should delete at most 2 of the 3
        const deleted = await s.purgeCompleted({ from: before, to: after, limit: 2 });
        expect(deleted).toBe(2);

        // The third should remain
        const remaining = [
          await s.loadWorkflow("purge-b1"),
          await s.loadWorkflow("purge-b2"),
          await s.loadWorkflow("purge-b3"),
        ].filter(Boolean);
        expect(remaining).toHaveLength(1);
      });

      it("purges workflows within a from/to date range", async () => {
        const s = await getStorage();

        await s.createWorkflow({ workflowId: "purge-range-1", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "purge-range-1", result: "done" });

        await new Promise((r) => setTimeout(r, 15));
        const t1 = new Date();
        await new Promise((r) => setTimeout(r, 15));

        await s.createWorkflow({ workflowId: "purge-range-2", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "purge-range-2", result: "done" });

        await new Promise((r) => setTimeout(r, 15));
        const t2 = new Date();
        await new Promise((r) => setTimeout(r, 15));

        await s.createWorkflow({ workflowId: "purge-range-3", workflowName: "test", input: {} });
        await s.completeWorkflow({ workflowId: "purge-range-3", result: "done" });

        // Only purge workflows completed in [t1, t2) — should catch range-2 only
        const deleted = await s.purgeCompleted({ from: t1, to: t2, limit: 100 });
        expect(deleted).toBe(1);

        expect(await s.loadWorkflow("purge-range-1")).not.toBeNull();
        expect(await s.loadWorkflow("purge-range-2")).toBeNull();
        expect(await s.loadWorkflow("purge-range-3")).not.toBeNull();
      });

      it("cascade-deletes steps, signals, and run history", async () => {
        const s = await getStorage();
        const before = new Date();
        await new Promise((r) => setTimeout(r, 10));

        await s.createWorkflow({ workflowId: "purge-cascade", workflowName: "test", input: {} });
        await s.saveStepResult({
          workflowId: "purge-cascade",
          stepName: "step-a",
          result: "ok",
          durationMs: 10,
          startedAt: new Date(),
        });
        await s.deliverSignal({
          workflowId: "purge-cascade",
          signalName: "sig",
          payload: { data: true },
        });
        await s.completeWorkflow({ workflowId: "purge-cascade", result: "done" });

        await new Promise((r) => setTimeout(r, 10));
        const after = new Date();

        const deleted = await s.purgeCompleted({ from: before, to: after, limit: 100 });
        expect(deleted).toBeGreaterThanOrEqual(1);

        // Workflow and all related data should be gone
        expect(await s.loadWorkflow("purge-cascade")).toBeNull();
        expect(await s.loadSignals("purge-cascade")).toEqual([]);
        expect(await s.loadRunHistory({ workflowId: "purge-cascade" })).toEqual([]);
      });
    });

    // -------------------------------------------------------------------
    // retention (listRetentionCandidates / purgeRuns)
    // -------------------------------------------------------------------

    describe("retention", () => {
      const FUTURE = () => new Date(Date.now() + 60_000);

      async function getRetentionStorage(): Promise<
        (WorkflowStorage & Required<RetentionStore>) | undefined
      > {
        const s = await getStorage();
        if (!hasCapability(s, "retention")) {
          if (options.hasRetention) {
            throw new Error("storageTestSuite hasRetention: true, but the storage lacks it.");
          }
          return undefined;
        }
        return s;
      }

      /** Create a run in `name` and end it; ends are spaced so `completedAt` orders strictly. */
      async function endRun(params: {
        s: WorkflowStorage;
        workflowId: string;
        name: string;
        end: "complete" | "fail" | "cancel";
        parentWorkflowId?: string;
      }): Promise<void> {
        const { s, workflowId, name, end } = params;
        await s.createWorkflow({
          workflowId,
          workflowName: name,
          input: {},
          ...(params.parentWorkflowId !== undefined && {
            parentWorkflowId: params.parentWorkflowId,
          }),
        });
        if (end === "complete") await s.completeWorkflow({ workflowId, result: "ok" });
        else if (end === "fail") await s.failWorkflow({ workflowId, error: "boom" });
        else await s.cancelWorkflow({ workflowId });
        await sleep(3);
      }

      it("pages ended runs by (completedAt, workflowId), filtered by name and status", async () => {
        const s = await getRetentionStorage();
        if (!s) return;
        const name = `ret-page-${Date.now()}`;
        const ids = ["a", "b", "c", "d", "e"].map((x) => `${name}-${x}`);
        await endRun({ s, workflowId: ids[0]!, name, end: "complete" });
        await endRun({ s, workflowId: ids[1]!, name, end: "fail" });
        await endRun({ s, workflowId: ids[2]!, name, end: "complete" });
        await endRun({ s, workflowId: ids[3]!, name: `${name}-other`, end: "complete" });
        // Still running: never a candidate.
        await s.createWorkflow({ workflowId: ids[4]!, workflowName: name, input: {} });

        const seen: string[] = [];
        let after: RetentionCursor | undefined;
        for (let guard = 0; guard < 10; guard++) {
          const page = await s.listRetentionCandidates({
            completedBefore: FUTURE(),
            limit: 2,
            name,
            ...(after !== undefined && { after }),
          });
          for (const c of page) seen.push(c.workflowId);
          if (page.length < 2) break;
          const last = page[page.length - 1]!;
          after = { completedAt: last.completedAt, workflowId: last.workflowId };
        }
        expect(seen).toEqual([ids[0], ids[1], ids[2]]);

        const failedOnly = await s.listRetentionCandidates({
          completedBefore: FUTURE(),
          limit: 10,
          name,
          statuses: ["failed"],
        });
        expect(failedOnly.map((c) => c.workflowId)).toEqual([ids[1]]);
        expect(failedOnly[0]).toMatchObject({ workflowName: name, status: "failed" });

        // A cutoff before the runs ended matches none of them.
        expect(
          await s.listRetentionCandidates({ completedBefore: new Date(0), limit: 10, name }),
        ).toEqual([]);
      });

      it("reports the parent and cancel state the sweeper decides on", async () => {
        const s = await getRetentionStorage();
        if (!s) return;
        const name = `ret-info-${Date.now()}`;
        await s.createWorkflow({ workflowId: `${name}-p`, workflowName: name, input: {} });
        await endRun({
          s,
          workflowId: `${name}-child`,
          name,
          end: "complete",
          parentWorkflowId: `${name}-p`,
        });
        await endRun({ s, workflowId: `${name}-cancelled`, name, end: "cancel" });

        const rows = await s.listRetentionCandidates({
          completedBefore: FUTURE(),
          limit: 10,
          name,
        });
        const child = rows.find((r) => r.workflowId === `${name}-child`);
        expect(child?.parentWorkflowId).toBe(`${name}-p`);
        const cancelled = rows.find((r) => r.workflowId === `${name}-cancelled`);
        expect(cancelled).toMatchObject({
          status: "failed",
          errorTag: "WorkflowCancelledError",
          compensationOrigin: "cancel",
        });
      });

      it("purgeRuns deletes a run with all its data, once, and spares runs that changed", async () => {
        const s = await getRetentionStorage();
        if (!s) return;
        const name = `ret-purge-${Date.now()}`;
        const doomed = `${name}-doomed`;
        await s.createWorkflow({ workflowId: doomed, workflowName: name, input: {} });
        await s.saveStepResult({
          workflowId: doomed,
          stepName: "step-a",
          result: "ok",
          durationMs: 1,
          startedAt: new Date(),
        });
        await s.deliverSignal({ workflowId: doomed, signalName: "sig", payload: 1 });
        await s.completeWorkflow({ workflowId: doomed, result: "done" });
        await sleep(3);
        await endRun({ s, workflowId: `${name}-stale`, name, end: "complete" });
        await endRun({ s, workflowId: `${name}-owed`, name, end: "cancel" });
        await s.createWorkflow({ workflowId: `${name}-live`, workflowName: name, input: {} });

        const rows = await s.listRetentionCandidates({
          completedBefore: FUTURE(),
          limit: 10,
          name,
        });
        const ref = (id: string) => {
          const row = rows.find((r) => r.workflowId === id)!;
          return { workflowId: id, completedAt: row.completedAt };
        };
        const staleRef = ref(`${name}-stale`);
        const deleted = await s.purgeRuns({
          runs: [
            ref(doomed),
            // `completedAt` no longer matches: the run ended again since it was listed.
            { ...staleRef, completedAt: new Date(staleRef.completedAt.getTime() - 5_000) },
            // Owes its cancel rollback, and running: never deleted whatever the ref says.
            { workflowId: `${name}-owed`, completedAt: ref(`${name}-owed`).completedAt },
            { workflowId: `${name}-live`, completedAt: new Date() },
            { workflowId: `${name}-missing`, completedAt: new Date() },
          ],
        });
        expect(deleted).toEqual([doomed]);
        expect(await s.loadWorkflow(doomed)).toBeNull();
        expect(await s.loadSignals(doomed)).toEqual([]);
        expect(await s.loadRunHistory({ workflowId: doomed })).toEqual([]);
        for (const id of ["stale", "owed", "live"]) {
          expect(await s.loadWorkflow(`${name}-${id}`)).not.toBeNull();
        }
        // A second delete of the same run does nothing and does not throw.
        expect(await s.purgeRuns({ runs: [ref(doomed)] })).toEqual([]);
      });

      it("concurrent purgeRuns of the same runs delete each run exactly once", async () => {
        const s = await getRetentionStorage();
        if (!s) return;
        const name = `ret-race-${Date.now()}`;
        for (let i = 0; i < 6; i++) {
          await endRun({ s, workflowId: `${name}-${i}`, name, end: "complete" });
        }
        const rows = await s.listRetentionCandidates({
          completedBefore: FUTURE(),
          limit: 10,
          name,
        });
        const runs = rows.map((r) => ({ workflowId: r.workflowId, completedAt: r.completedAt }));
        const peerStorage = options.createPeer ? await options.createPeer(s) : s;
        const peer = hasCapability(peerStorage, "retention") ? peerStorage : s;
        const [a, b] = await Promise.all([s.purgeRuns({ runs }), peer.purgeRuns({ runs })]);
        expect([...a, ...b].sort()).toEqual(runs.map((r) => r.workflowId).sort());
      });
    });

    // -------------------------------------------------------------------
    // terminal-state guards
    // -------------------------------------------------------------------

    describe("terminal-state guards", () => {
      it("a late suspension cannot add a wait or reopen a cancelled run", async () => {
        const s = await getStorage();
        const workflowId = "term-suspend";
        await s.createWorkflow({ workflowId, workflowName: "t", input: {} });
        await s.cancelWorkflow({ workflowId });
        await s.suspendWorkflow({
          workflowId,
          stepName: "approval",
          stepUpdate: { status: "waiting_for_signal", signalName: "yes" },
        });
        const state = (await s.loadWorkflow(workflowId))!;
        expect(state.status).toBe("failed");
        expect(state.steps["approval"]).toBeUndefined();
      });

      it("a late completeWorkflow does not overwrite a cancel", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "term-cc", workflowName: "t", input: {} });
        await s.cancelWorkflow({ workflowId: "term-cc" });
        await s.completeWorkflow({ workflowId: "term-cc", result: "late" });
        const state = (await s.loadWorkflow("term-cc"))!;
        expect(state.status).toBe("failed");
        expect(state.error).toBe("Cancelled");
        expect(state.result).toBeUndefined();
      });

      it("a fenced completion from the lock holder does not resurrect a cancelled run", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "term-fenced", workflowName: "t", input: {} });
        const { token } = await s.tryLock({ workflowId: "term-fenced", lockDurationMs: 30_000 });
        await s.cancelWorkflow({ workflowId: "term-fenced" });
        await s.completeWorkflow({
          workflowId: "term-fenced",
          result: "late",
          guard: { fenceToken: token },
        });
        const state = (await s.loadWorkflow("term-fenced"))!;
        expect(state.status).toBe("failed");
        expect(state.error).toBe("Cancelled");
        await s.releaseLock({ workflowId: "term-fenced", guard: { fenceToken: token } });
      });

      it("failWorkflow does not overwrite a cancel or a completion", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "term-cf", workflowName: "t", input: {} });
        await s.cancelWorkflow({ workflowId: "term-cf" });
        await s.failWorkflow({ workflowId: "term-cf", error: "boom" });
        expect((await s.loadWorkflow("term-cf"))!.error).toBe("Cancelled");

        await s.createWorkflow({ workflowId: "term-ok", workflowName: "t", input: {} });
        await s.completeWorkflow({ workflowId: "term-ok", result: "done" });
        await s.failWorkflow({ workflowId: "term-ok", error: "boom" });
        const ok = (await s.loadWorkflow("term-ok"))!;
        expect(ok.status).toBe("completed");
        expect(ok.result).toBe("done");
        expect(ok.error).toBeUndefined();
      });

      it("tripwireWorkflow does not overwrite a terminal run", async () => {
        const s = await getStorage();
        if (typeof s.tripwireWorkflow !== "function") return;
        await s.createWorkflow({ workflowId: "term-tw", workflowName: "t", input: {} });
        await s.completeWorkflow({ workflowId: "term-tw", result: "done" });
        await s.tripwireWorkflow({ workflowId: "term-tw", reason: { why: "late" } });
        expect((await s.loadWorkflow("term-tw"))!.status).toBe("completed");

        await s.createWorkflow({ workflowId: "term-tw2", workflowName: "t", input: {} });
        await s.tripwireWorkflow({ workflowId: "term-tw2", reason: { why: "first" } });
        await s.completeWorkflow({ workflowId: "term-tw2", result: "late" });
        const tw = (await s.loadWorkflow("term-tw2"))!;
        expect(tw.status).toBe("tripwire");
        expect(tw.tripwire).toEqual({ why: "first" });
      });

      it("completing a suspended run is allowed", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "term-susp", workflowName: "t", input: {} });
        await s.suspendWorkflow({
          workflowId: "term-susp",
          stepName: "wait",
          stepUpdate: {
            status: "sleeping",
            stepType: "sleep",
            wakeAt: new Date(Date.now() + 60_000),
          },
        });
        await s.completeWorkflow({ workflowId: "term-susp", result: "done" });
        expect((await s.loadWorkflow("term-susp"))!.status).toBe("completed");
      });
    });

    // -------------------------------------------------------------------
    // error tags, status reads, lock loss
    // -------------------------------------------------------------------

    describe("error tags and status", () => {
      it("saveStepFailure stores the step's errorTag; an untagged failure has none", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "etag-step", workflowName: "t", input: {} });
        await s.saveStepFailure({
          workflowId: "etag-step",
          stepName: "tagged",
          error: "card declined",
          errorTag: "PaymentDeclined",
          durationMs: 1,
          startedAt: new Date(),
        });
        await s.saveStepFailure({
          workflowId: "etag-step",
          stepName: "plain",
          error: "boom",
          durationMs: 1,
          startedAt: new Date(),
        });
        const steps = (await s.loadWorkflow("etag-step"))!.steps;
        expect(steps["tagged"]!.errorTag).toBe("PaymentDeclined");
        expect(steps["tagged"]!.error).toBe("card declined");
        expect(steps["plain"]!.errorTag).toBeUndefined();
      });

      it("failWorkflow stores the errorTag; fresh runs clear it", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "etag-wf", workflowName: "t", input: {} });
        await s.failWorkflow({
          workflowId: "etag-wf",
          error: "card declined",
          errorTag: "PaymentDeclined",
        });
        const failed = (await s.loadWorkflow("etag-wf"))!;
        expect(failed.status).toBe("failed");
        expect(failed.errorTag).toBe("PaymentDeclined");
        expect(await s.loadWorkflowStatus("etag-wf")).toEqual({
          status: "failed",
          error: "card declined",
          errorTag: "PaymentDeclined",
        });

        await s.startFreshRun({ workflowId: "etag-wf" });
        const fresh = (await s.loadWorkflow("etag-wf"))!;
        expect(fresh.errorTag).toBeUndefined();
        expect(fresh.error).toBeUndefined();
      });

      it("cancelWorkflow stores the cancel tag", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "etag-cancel", workflowName: "t", input: {} });
        await s.cancelWorkflow({ workflowId: "etag-cancel" });
        expect((await s.loadWorkflow("etag-cancel"))!.errorTag).toBe("WorkflowCancelledError");
        expect(await s.loadWorkflowStatus("etag-cancel")).toEqual({
          status: "failed",
          error: "Cancelled",
          errorTag: "WorkflowCancelledError",
        });
      });

      it("loadWorkflowStatus reads a live run without error fields, and null when absent", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "status-live", workflowName: "t", input: {} });
        expect(await s.loadWorkflowStatus("status-live")).toEqual({ status: "pending" });
        await s.completeWorkflow({ workflowId: "status-live", result: "done" });
        expect(await s.loadWorkflowStatus("status-live")).toEqual({ status: "completed" });
        expect(await s.loadWorkflowStatus("status-missing")).toBeNull();
      });

      it("a fenced heartbeat rejects once the lock is held under another token", async () => {
        const s = await getStorage();
        const peer = await getPeer(s);
        const stale = await s.tryLock({ workflowId: "hb-lost", lockDurationMs: 1 });
        expect(stale.acquired).toBe(true);
        if (stale.token === undefined) return; // backend without fencing
        await lockLapsed({ storage: s, workflowId: "hb-lost" });
        const fresh = await peer.tryLock({ workflowId: "hb-lost", lockDurationMs: 30_000 });
        expect(fresh.acquired).toBe(true);

        await expect(
          s.heartbeat({
            workflowId: "hb-lost",
            lockDurationMs: 30_000,
            guard: { fenceToken: stale.token },
          }),
        ).rejects.toMatchObject({ _tag: "FenceTokenMismatchError" });
        // The holder's own heartbeat still extends.
        await peer.heartbeat({
          workflowId: "hb-lost",
          lockDurationMs: 30_000,
          guard: { fenceToken: fresh.token },
        });
        await peer.releaseLock({ workflowId: "hb-lost", guard: { fenceToken: fresh.token } });
      });

      it("a fenced heartbeat rejects once the lock was released", async () => {
        const s = await getStorage();
        const held = await s.tryLock({ workflowId: "hb-gone", lockDurationMs: 30_000 });
        if (held.token === undefined) return; // backend without fencing
        await s.releaseLock({ workflowId: "hb-gone", guard: { fenceToken: held.token } });
        await expect(
          s.heartbeat({
            workflowId: "hb-gone",
            lockDurationMs: 30_000,
            guard: { fenceToken: held.token },
          }),
        ).rejects.toMatchObject({ _tag: "FenceTokenMismatchError" });
      });
    });

    // -------------------------------------------------------------------
    // compensation ledger (opt-in) — durable saga rollback
    // -------------------------------------------------------------------

    if (options.hasCompensationLedger) {
      describe("compensation ledger", () => {
        async function getLedgerStorage(): Promise<WorkflowStorage & CompensationLedgerStore> {
          const s = await getStorage();
          if (!hasCapability(s, "compensationLedger")) {
            throw new Error(
              "storageTestSuite was invoked with hasCompensationLedger: true, but the factory " +
                "returned a storage that does not implement CompensationLedgerStore.",
            );
          }
          return s;
        }

        /** A running run `id` with completed steps `names`. */
        async function runWithSteps(
          s: WorkflowStorage,
          id: string,
          names: readonly string[],
        ): Promise<void> {
          await s.createWorkflow({ workflowId: id, workflowName: "ledger", input: { id } });
          for (const stepName of names) {
            await s.saveStepResult({
              workflowId: id,
              stepName,
              result: { stepName },
              durationMs: 1,
              startedAt: new Date(),
            });
          }
        }

        it("beginCompensation moves a running run to compensating with its failure", async () => {
          const s = await getLedgerStorage();
          await runWithSteps(s, "led-begin", ["a"]);

          expect(
            await s.beginCompensation({ workflowId: "led-begin", error: "boom", errorTag: "Boom" }),
          ).toBe(true);
          const state = await s.loadWorkflow("led-begin");
          expect(state?.status).toBe("compensating");
          expect(state?.error).toBe("boom");
          expect(state?.errorTag).toBe("Boom");
          expect(state?.completedAt).toBeUndefined();
          expect(await s.loadWorkflowStatus("led-begin")).toMatchObject({
            status: "compensating",
            error: "boom",
            errorTag: "Boom",
          });
        });

        it("beginCompensation on a compensating run keeps it as it is", async () => {
          const s = await getLedgerStorage();
          await runWithSteps(s, "led-again", ["a"]);
          await s.beginCompensation({ workflowId: "led-again", error: "first", errorTag: "First" });
          await s.saveStepCompensation({
            workflowId: "led-again",
            stepName: "a",
            status: "compensated",
          });

          expect(await s.beginCompensation({ workflowId: "led-again", error: "second" })).toBe(
            true,
          );
          const state = await s.loadWorkflow("led-again");
          expect(state?.error).toBe("first");
          expect(state?.errorTag).toBe("First");
          expect(state?.steps.a?.compensationStatus).toBe("compensated");
        });

        it("beginCompensation never moves an ended run", async () => {
          const s = await getLedgerStorage();
          await runWithSteps(s, "led-done", ["a"]);
          await s.completeWorkflow({ workflowId: "led-done", result: "ok" });
          await runWithSteps(s, "led-failed", ["a"]);
          await s.failWorkflow({ workflowId: "led-failed", error: "nope" });
          await runWithSteps(s, "led-cancelled", ["a"]);
          await s.cancelWorkflow({ workflowId: "led-cancelled" });

          for (const id of ["led-done", "led-failed", "led-cancelled"]) {
            const before = await s.loadWorkflowStatus(id);
            expect(await s.beginCompensation({ workflowId: id, error: "late" })).toBe(false);
            expect(await s.loadWorkflowStatus(id)).toEqual(before);
          }
          expect(await s.beginCompensation({ workflowId: "led-missing", error: "x" })).toBe(false);
        });

        it("beginCompensation reopens a cancelled run for a cancel rollback, and failWorkflow ends it cancelled", async () => {
          const s = await getLedgerStorage();
          await runWithSteps(s, "led-reopen", ["a", "b"]);
          await s.cancelWorkflow({ workflowId: "led-reopen" });
          expect(isCancelledRun((await s.loadWorkflowStatus("led-reopen"))!)).toBe(true);

          expect(
            await s.beginCompensation({
              workflowId: "led-reopen",
              error: CANCELLED_ERROR,
              errorTag: CANCELLED_ERROR_TAG,
              origin: "cancel",
            }),
          ).toBe(true);
          const open = await s.loadWorkflow("led-reopen");
          expect(open?.status).toBe("compensating");
          expect(open?.errorTag).toBe(CANCELLED_ERROR_TAG);
          expect(open?.compensationOrigin).toBe("cancel");
          expect(open?.completedAt).toBeUndefined();

          // The reopened run is a compensating run like any other: it keeps
          // its ledger, is left as it is by a repeat, and is not cancellable.
          await s.saveStepCompensation({
            workflowId: "led-reopen",
            stepName: "b",
            status: "compensated",
          });
          expect(
            await s.beginCompensation({
              workflowId: "led-reopen",
              error: CANCELLED_ERROR,
              errorTag: CANCELLED_ERROR_TAG,
              origin: "cancel",
            }),
          ).toBe(true);
          await s.cancelWorkflow({ workflowId: "led-reopen" });
          const again = await s.loadWorkflow("led-reopen");
          expect(again?.status).toBe("compensating");
          expect(again?.steps.b?.compensationStatus).toBe("compensated");
          expect(again?.steps.a?.compensationStatus).toBeUndefined();

          await s.failWorkflow({
            workflowId: "led-reopen",
            error: CANCELLED_ERROR,
            errorTag: CANCELLED_ERROR_TAG,
          });
          const ended = await s.loadWorkflow("led-reopen");
          expect(isCancelledRun(ended!)).toBe(true);
          expect(ended?.completedAt).toBeInstanceOf(Date);
          expect(ended?.steps.b?.compensationStatus).toBe("compensated");
        });

        it("failWorkflow with compensationOrigin settles a cancel: ended cancelled, never reopened again", async () => {
          const s = await getLedgerStorage();
          await runWithSteps(s, "led-settle", ["a"]);
          await s.cancelWorkflow({ workflowId: "led-settle" });
          expect((await s.loadWorkflow("led-settle"))?.compensationOrigin).toBe("cancel");

          const cancel = {
            workflowId: "led-settle",
            error: CANCELLED_ERROR,
            errorTag: CANCELLED_ERROR_TAG,
            origin: "cancel" as const,
          };
          expect(await s.beginCompensation(cancel)).toBe(true);
          // Without the origin the marker stays as it is.
          await runWithSteps(s, "led-settle-keep", ["a"]);
          await s.cancelWorkflow({ workflowId: "led-settle-keep" });
          await s.beginCompensation({ ...cancel, workflowId: "led-settle-keep" });
          await s.failWorkflow({
            workflowId: "led-settle-keep",
            error: CANCELLED_ERROR,
            errorTag: CANCELLED_ERROR_TAG,
          });
          expect((await s.loadWorkflow("led-settle-keep"))?.compensationOrigin).toBe("cancel");

          await s.failWorkflow({
            workflowId: "led-settle",
            error: CANCELLED_ERROR,
            errorTag: CANCELLED_ERROR_TAG,
            compensationOrigin: "cancel-settled",
          });
          const ended = (await s.loadWorkflow("led-settle"))!;
          expect(isCancelledRun(ended)).toBe(true);
          expect(ended.compensationOrigin).toBe("cancel-settled");
          expect(ended.completedAt).toBeInstanceOf(Date);

          // Settled: no further rollback may reopen it.
          expect(await s.beginCompensation(cancel)).toBe(false);
          expect((await s.loadWorkflow("led-settle"))?.status).toBe("failed");
        });

        it("a cancel rollback reopens only runs cancelWorkflow ended, not any run with the cancelled tag", async () => {
          const s = await getLedgerStorage();
          await runWithSteps(s, "led-ro-done", ["a"]);
          await s.completeWorkflow({ workflowId: "led-ro-done", result: "ok" });
          await runWithSteps(s, "led-ro-failed", ["a"]);
          await s.failWorkflow({ workflowId: "led-ro-failed", error: "nope", errorTag: "Boom" });

          for (const id of ["led-ro-done", "led-ro-failed"]) {
            const before = await s.loadWorkflowStatus(id);
            expect(
              await s.beginCompensation({
                workflowId: id,
                error: CANCELLED_ERROR,
                errorTag: CANCELLED_ERROR_TAG,
                origin: "cancel",
              }),
            ).toBe(false);
            expect(await s.loadWorkflowStatus(id)).toEqual(before);
          }

          // A run that failed with the cancelled tag but was never cancelled
          // carries no cancel marker: it stays ended.
          await runWithSteps(s, "led-ro-tagged", ["a"]);
          await s.failWorkflow({
            workflowId: "led-ro-tagged",
            error: "step threw",
            errorTag: CANCELLED_ERROR_TAG,
          });
          const tagged = await s.loadWorkflowStatus("led-ro-tagged");
          expect(tagged?.status).toBe("failed");
          expect(
            await s.beginCompensation({
              workflowId: "led-ro-tagged",
              error: CANCELLED_ERROR,
              errorTag: CANCELLED_ERROR_TAG,
              origin: "cancel",
            }),
          ).toBe(false);
          expect(await s.loadWorkflowStatus("led-ro-tagged")).toEqual(tagged);

          // A cancelled run reopens only for the cancel origin: a failure
          // rollback of it is refused, and so is a repeat without the origin.
          await runWithSteps(s, "led-ro-cancelled", ["a"]);
          await s.cancelWorkflow({ workflowId: "led-ro-cancelled" });
          expect(
            await s.beginCompensation({
              workflowId: "led-ro-cancelled",
              error: CANCELLED_ERROR,
              errorTag: CANCELLED_ERROR_TAG,
            }),
          ).toBe(false);
          expect(isCancelledRun((await s.loadWorkflowStatus("led-ro-cancelled"))!)).toBe(true);

          // A running run is entered as usual, with the cancel's tag.
          await runWithSteps(s, "led-ro-running", ["a"]);
          expect(
            await s.beginCompensation({
              workflowId: "led-ro-running",
              error: CANCELLED_ERROR,
              errorTag: CANCELLED_ERROR_TAG,
              origin: "cancel",
            }),
          ).toBe(true);
          expect((await s.loadWorkflowStatus("led-ro-running"))?.status).toBe("compensating");
        });

        it("saveStepCompensation records each step's rollback on the current run", async () => {
          const s = await getLedgerStorage();
          await runWithSteps(s, "led-steps", ["a", "b", "c"]);
          await s.beginCompensation({ workflowId: "led-steps", error: "boom" });

          await s.saveStepCompensation({
            workflowId: "led-steps",
            stepName: "c",
            status: "compensated",
          });
          await s.saveStepCompensation({
            workflowId: "led-steps",
            stepName: "b",
            status: "compensation_failed",
            error: "refund API down",
          });
          // A step without a row is left alone.
          await s.saveStepCompensation({
            workflowId: "led-steps",
            stepName: "ghost",
            status: "compensated",
          });

          const state = await s.loadWorkflow("led-steps");
          expect(state?.steps.c?.compensationStatus).toBe("compensated");
          expect(state?.steps.c?.compensationError).toBeUndefined();
          expect(state?.steps.c?.compensatedAt).toBeInstanceOf(Date);
          expect(state?.steps.b?.compensationStatus).toBe("compensation_failed");
          expect(state?.steps.b?.compensationError).toBe("refund API down");
          expect(state?.steps.a?.compensationStatus).toBeUndefined();
          expect(state?.steps.ghost).toBeUndefined();
          // The step rows themselves are untouched.
          expect(state?.steps.c?.status).toBe("completed");
          expect(state?.steps.c?.result).toEqual({ stepName: "c" });

          // A later entry replaces the earlier one, error included.
          await s.saveStepCompensation({
            workflowId: "led-steps",
            stepName: "b",
            status: "compensated",
          });
          const again = await s.loadWorkflow("led-steps");
          expect(again?.steps.b?.compensationStatus).toBe("compensated");
          expect(again?.steps.b?.compensationError).toBeUndefined();
        });

        it("a compensating run is not cancellable and ends failed with failWorkflow", async () => {
          const s = await getLedgerStorage();
          await runWithSteps(s, "led-end", ["a"]);
          await s.beginCompensation({ workflowId: "led-end", error: "boom", errorTag: "Boom" });

          await s.cancelWorkflow({ workflowId: "led-end" });
          expect((await s.loadWorkflowStatus("led-end"))?.status).toBe("compensating");

          await s.failWorkflow({ workflowId: "led-end", error: "boom", errorTag: "Boom" });
          const state = await s.loadWorkflow("led-end");
          expect(state?.status).toBe("failed");
          expect(state?.errorTag).toBe("Boom");
          expect(state?.completedAt).toBeInstanceOf(Date);
        });

        it("a fresh run starts with an empty ledger", async () => {
          const s = await getLedgerStorage();
          await runWithSteps(s, "led-fresh", ["a"]);
          await s.beginCompensation({ workflowId: "led-fresh", error: "boom" });
          await s.saveStepCompensation({
            workflowId: "led-fresh",
            stepName: "a",
            status: "compensated",
          });
          await s.failWorkflow({ workflowId: "led-fresh", error: "boom" });

          await s.startFreshRun({ workflowId: "led-fresh" });
          await s.saveStepResult({
            workflowId: "led-fresh",
            stepName: "a",
            result: 2,
            durationMs: 1,
            startedAt: new Date(),
          });
          const state = await s.loadWorkflow("led-fresh");
          expect(state?.status).toBe("running");
          expect(state?.steps.a?.compensationStatus).toBeUndefined();
        });

        if (options.hasResetSteps) {
          it("resetSteps clears the ledger of every step of the run", async () => {
            const s = await getLedgerStorage();
            await runWithSteps(s, "led-reset", ["a", "b"]);
            await s.beginCompensation({ workflowId: "led-reset", error: "boom" });
            for (const stepName of ["a", "b"]) {
              await s.saveStepCompensation({
                workflowId: "led-reset",
                stepName,
                status: "compensated",
              });
            }
            await s.failWorkflow({ workflowId: "led-reset", error: "boom" });

            await s.resetSteps!({ workflowId: "led-reset", stepNames: ["b"] });
            const state = await s.loadWorkflow("led-reset");
            expect(state?.status).toBe("running");
            expect(state?.steps.b).toBeUndefined();
            expect(state?.steps.a?.status).toBe("completed");
            expect(state?.steps.a?.compensationStatus).toBeUndefined();
            expect(state?.steps.a?.compensatedAt).toBeUndefined();
          });
        }

        if (options.hasScannerQueries) {
          it("listOrphanedRuns returns a cancelled run whose cancel is not settled, until it is", async () => {
            const s = await getLedgerStorage();
            const later = new Date(Date.now() + 5_000);
            const list = async (): Promise<string[]> =>
              (await s.listOrphanedRuns!({ now: later, updatedBefore: later, limit: 100 }))
                .map((r) => r.workflowId)
                .filter((id) => id.startsWith("led-owed"));

            await runWithSteps(s, "led-owed-cancelled", ["a"]);
            await s.cancelWorkflow({ workflowId: "led-owed-cancelled" });
            await runWithSteps(s, "led-owed-failed", ["a"]);
            await s.failWorkflow({ workflowId: "led-owed-failed", error: "x", errorTag: "Boom" });
            await runWithSteps(s, "led-owed-held", ["a"]);
            await s.cancelWorkflow({ workflowId: "led-owed-held" });
            const held = await s.tryLock({ workflowId: "led-owed-held", lockDurationMs: 60_000 });
            expect(held.acquired).toBe(true);

            // A cancelled run owing its cancel is listed as failed, a failure and
            // a run a driver still holds are not.
            const rows = await s.listOrphanedRuns!({
              now: later,
              updatedBefore: later,
              limit: 100,
            });
            expect(rows.find((r) => r.workflowId === "led-owed-cancelled")?.status).toBe("failed");
            expect(await list()).toEqual(["led-owed-cancelled"]);

            // Reopened for its rollback it is listed as compensating, and once
            // its cancel is settled it is gone.
            await s.beginCompensation({
              workflowId: "led-owed-cancelled",
              error: CANCELLED_ERROR,
              errorTag: CANCELLED_ERROR_TAG,
              origin: "cancel",
            });
            const midway = await s.listOrphanedRuns!({
              now: later,
              updatedBefore: later,
              limit: 100,
            });
            expect(midway.find((r) => r.workflowId === "led-owed-cancelled")?.status).toBe(
              "compensating",
            );
            await s.failWorkflow({
              workflowId: "led-owed-cancelled",
              error: CANCELLED_ERROR,
              errorTag: CANCELLED_ERROR_TAG,
              compensationOrigin: "cancel-settled",
            });
            expect(await list()).toEqual([]);
            await s.releaseLock({ workflowId: "led-owed-held", guard: { fenceToken: held.token } });
          });

          it("listOrphanedRuns returns a compensating run nobody holds", async () => {
            const s = await getLedgerStorage();
            await runWithSteps(s, "led-orphan", ["a"]);
            await s.beginCompensation({ workflowId: "led-orphan", error: "boom" });
            const later = new Date(Date.now() + 5_000);
            const rows = await s.listOrphanedRuns!({
              now: later,
              updatedBefore: later,
              limit: 100,
            });
            expect(rows.find((r) => r.workflowId === "led-orphan")).toMatchObject({
              workflowId: "led-orphan",
              status: "compensating",
            });
          });
        }
      });
    }

    // -------------------------------------------------------------------
    // parent / run source persistence, filters and cascade cancel
    // -------------------------------------------------------------------

    describe("parent and run source", () => {
      async function seedFamily(s: WorkflowStorage): Promise<void> {
        await s.createWorkflow({
          workflowId: "fam-root",
          workflowName: "root",
          input: {},
          runSource: "schedule",
          runSourceId: "sched-1",
        });
        await s.createWorkflow({
          workflowId: "fam-child",
          workflowName: "child",
          input: {},
          parentWorkflowId: "fam-root",
          runSource: "parent",
          runSourceId: "fam-root",
        });
        await s.createWorkflow({
          workflowId: "fam-grandchild",
          workflowName: "child",
          input: {},
          parentWorkflowId: "fam-child",
          runSource: "parent",
          runSourceId: "fam-child",
        });
        await s.createWorkflow({
          workflowId: "fam-other",
          workflowName: "root",
          input: {},
          runSource: "schedule",
          runSourceId: "sched-2",
        });
        await s.createWorkflow({ workflowId: "fam-manual", workflowName: "root", input: {} });
      }

      it("round-trips parentWorkflowId, runSource and runSourceId", async () => {
        const s = await getStorage();
        await seedFamily(s);
        const child = (await s.loadWorkflow("fam-child"))!;
        expect(child.parentWorkflowId).toBe("fam-root");
        expect(child.runSource).toBe("parent");
        expect(child.runSourceId).toBe("fam-root");
        const manual = (await s.loadWorkflow("fam-manual"))!;
        expect(manual.parentWorkflowId).toBeUndefined();
        expect(manual.runSource).toBeUndefined();
        expect(manual.runSourceId).toBeUndefined();
      });

      it("listWorkflows filters by parentId, runSource and runSourceId", async () => {
        const s = await getStorage();
        await seedFamily(s);
        const ids = async (params: Parameters<WorkflowStorage["listWorkflows"]>[0]) =>
          (await s.listWorkflows(params)).map((w) => w.workflowId).sort();

        expect(await ids({ parentId: "fam-root" })).toEqual(["fam-child"]);
        expect(await ids({ runSource: "schedule" })).toEqual(["fam-other", "fam-root"]);
        expect(await ids({ runSource: "schedule", runSourceId: "sched-1" })).toEqual(["fam-root"]);
        expect(await ids({ runSource: "parent", name: "child" })).toEqual([
          "fam-child",
          "fam-grandchild",
        ]);
      });

      it("countWorkflows and listWorkflowSummaries apply the same filters", async () => {
        const s = await getStorage();
        await seedFamily(s);
        const cases: Array<Parameters<WorkflowStorage["listWorkflows"]>[0]> = [
          {},
          { parentId: "fam-root" },
          { runSource: "schedule" },
          { runSource: "schedule", runSourceId: "sched-2" },
          { name: "child" },
        ];
        for (const params of cases) {
          const expected = (await s.listWorkflows(params)).length;
          if (s.countWorkflows) expect(await s.countWorkflows(params)).toBe(expected);
          if (s.listWorkflowSummaries) {
            expect((await s.listWorkflowSummaries(params)).length).toBe(expected);
          }
        }
      });

      it("cancel without cascade leaves children alone", async () => {
        const s = await getStorage();
        await seedFamily(s);
        await s.cancelWorkflow({ workflowId: "fam-root" });
        expect((await s.loadWorkflow("fam-root"))!.status).toBe("failed");
        expect((await s.loadWorkflow("fam-child"))!.status).toBe("pending");
      });

      it("cancel with cascade cancels every descendant and nothing else", async () => {
        const s = await getStorage();
        await seedFamily(s);
        await s.cancelWorkflow({ workflowId: "fam-root", cascade: true });
        for (const id of ["fam-root", "fam-child", "fam-grandchild"]) {
          const state = (await s.loadWorkflow(id))!;
          expect(state.status).toBe("failed");
          expect(state.error).toBe("Cancelled");
        }
        expect((await s.loadWorkflow("fam-other"))!.status).toBe("pending");
        expect((await s.loadWorkflow("fam-manual"))!.status).toBe("pending");
      });
    });

    // -------------------------------------------------------------------
    // unfiltered listing
    // -------------------------------------------------------------------

    describe("unfiltered listWorkflows", () => {
      it("includes runs in every status", async () => {
        const s = await getStorage();
        const expected = ["st-pending", "st-running", "st-completed", "st-failed", "st-suspended"];
        for (const id of expected) {
          await s.createWorkflow({ workflowId: id, workflowName: "t", input: {} });
        }
        await s.saveStepResult({
          workflowId: "st-running",
          stepName: "a",
          result: 1,
          durationMs: 1,
          startedAt: new Date(),
        });
        await s.completeWorkflow({ workflowId: "st-completed", result: "ok" });
        await s.failWorkflow({ workflowId: "st-failed", error: "boom" });
        await s.suspendWorkflow({
          workflowId: "st-suspended",
          stepName: "wait",
          stepUpdate: {
            status: "sleeping",
            stepType: "sleep",
            wakeAt: new Date(Date.now() + 60_000),
          },
        });
        if (typeof s.tripwireWorkflow === "function") {
          await s.createWorkflow({ workflowId: "st-tripwire", workflowName: "t", input: {} });
          await s.tripwireWorkflow({ workflowId: "st-tripwire", reason: { why: "x" } });
          expected.push("st-tripwire");
        }

        const ids = (await s.listWorkflows()).map((w) => w.workflowId).sort();
        expect(ids).toEqual([...expected].sort());
        if (s.countWorkflows) expect(await s.countWorkflows()).toBe(expected.length);
      });
    });

    // -------------------------------------------------------------------
    // idempotency keys
    // -------------------------------------------------------------------

    describe("idempotency keys", () => {
      it("an expired key is reclaimed by the next create", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "idem-old",
          workflowName: "w",
          input: 1,
          idempotencyKey: "k",
          idempotencyExpiresAt: new Date(Date.now() - 1_000),
        });
        expect(
          await s.findWorkflowByIdempotencyKey({
            workflowName: "w",
            idempotencyKey: "k",
            now: new Date(),
          }),
        ).toBeNull();

        const fresh = await s.createWorkflow({
          workflowId: "idem-new",
          workflowName: "w",
          input: 2,
          idempotencyKey: "k",
          idempotencyExpiresAt: new Date(Date.now() + 60_000),
        });
        expect(fresh.created).toBe(true);
        expect(
          await s.findWorkflowByIdempotencyKey({
            workflowName: "w",
            idempotencyKey: "k",
            now: new Date(),
          }),
        ).toEqual({ workflowId: "idem-new" });
        // The old run itself is untouched.
        expect((await s.loadWorkflow("idem-old"))!.input).toBe(1);
      });

      it("an unexpired key still redirects to the owning run", async () => {
        const s = await getStorage();
        const expiresAt = new Date(Date.now() + 60_000);
        await s.createWorkflow({
          workflowId: "idem-a",
          workflowName: "w",
          input: 1,
          idempotencyKey: "live",
          idempotencyExpiresAt: expiresAt,
        });
        const second = await s.createWorkflow({
          workflowId: "idem-b",
          workflowName: "w",
          input: 2,
          idempotencyKey: "live",
          idempotencyExpiresAt: expiresAt,
        });
        expect(second.created).toBe(false);
        if (!second.created) expect(second.existing.workflowId).toBe("idem-a");
        expect(await s.loadWorkflow("idem-b")).toBeNull();
      });
    });

    // -------------------------------------------------------------------
    // signal semantics
    // -------------------------------------------------------------------

    describe("signal semantics", () => {
      it("the last delivery under a name wins", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "sig-lw", workflowName: "t", input: {} });
        await s.deliverSignal({ workflowId: "sig-lw", signalName: "a", payload: 1 });
        await s.deliverSignal({ workflowId: "sig-lw", signalName: "a", payload: 2 });
        await s.deliverSignal({ workflowId: "sig-lw", signalName: "b", payload: "x" });
        const signals = await s.loadSignals("sig-lw");
        const byName = Object.fromEntries(signals.map((x) => [x.signalName, x.payload]));
        expect(signals).toHaveLength(2);
        expect(byName).toEqual({ a: 2, b: "x" });
      });

      it("reading signals does not consume them", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "sig-read", workflowName: "t", input: {} });
        await s.deliverSignal({ workflowId: "sig-read", signalName: "go", payload: { n: 1 } });
        const first = await s.loadSignals("sig-read");
        const second = await s.loadSignals("sig-read");
        expect(first.map((x) => [x.signalName, x.payload])).toEqual([["go", { n: 1 }]]);
        expect(second.map((x) => [x.signalName, x.payload])).toEqual([["go", { n: 1 }]]);
      });

      it("a delivery made before the wait starts is seen by the waiter", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "sig-early", workflowName: "t", input: {} });
        await s.deliverSignal({ workflowId: "sig-early", signalName: "go", payload: "early" });
        await s.suspendWorkflow({
          workflowId: "sig-early",
          stepName: "wait",
          stepUpdate: {
            status: "waiting_for_signal",
            stepType: "signal",
            signalName: "go",
          },
        });
        expect((await s.loadSignals("sig-early")).map((x) => x.payload)).toEqual(["early"]);
      });

      it("startFreshRun drops the previous run's signals", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "sig-fresh", workflowName: "t", input: {} });
        await s.deliverSignal({
          workflowId: "sig-fresh",
          signalName: "go",
          payload: { approved: true },
        });
        await s.completeWorkflow({ workflowId: "sig-fresh", result: "done" });
        await s.startFreshRun({ workflowId: "sig-fresh" });
        expect(await s.loadSignals("sig-fresh")).toEqual([]);

        await s.deliverSignal({
          workflowId: "sig-fresh",
          signalName: "go",
          payload: { approved: false },
        });
        expect((await s.loadSignals("sig-fresh")).map((x) => x.payload)).toEqual([
          { approved: false },
        ]);
      });
    });

    // -------------------------------------------------------------------
    // signal tokens
    // -------------------------------------------------------------------

    describe("signal tokens", () => {
      const future = () => new Date(Date.now() + 60_000);

      it("create is idempotent on (workflowId, idempotencyKey)", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "tok-idem", workflowName: "t", input: {} });
        const first = await s.createSignalToken({
          tokenId: "tk-1",
          workflowId: "tok-idem",
          signalName: "approve",
          bearer: "b1",
          tags: ["x"],
          idempotencyKey: "ik",
          expiresAt: future(),
        });
        const again = await s.createSignalToken({
          tokenId: "tk-2",
          workflowId: "tok-idem",
          signalName: "approve",
          bearer: "b2",
          tags: [],
          idempotencyKey: "ik",
          expiresAt: future(),
        });
        expect(first.isCached).toBe(false);
        expect(again.isCached).toBe(true);
        expect(again.record.tokenId).toBe("tk-1");
        expect(again.record.bearer).toBe("b1");
        expect(await s.findSignalTokenById("tk-2")).toBeNull();
      });

      it("concurrent completions produce exactly one delivery", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "tok-race", workflowName: "t", input: {} });
        await s.createSignalToken({
          tokenId: "tk-race",
          workflowId: "tok-race",
          signalName: "approve",
          bearer: "b",
          tags: [],
          expiresAt: future(),
        });
        const outcomes = await Promise.all(
          Array.from({ length: 6 }, (_, i) =>
            s.completeSignalToken({ tokenId: "tk-race", value: i, now: new Date() }),
          ),
        );
        const delivered = outcomes.filter((o) => o.outcome === "delivered");
        expect(delivered).toHaveLength(1);
        const stored = (await s.findSignalTokenById("tk-race"))!;
        expect(stored.completedAt).toBeInstanceOf(Date);
        expect(stored.completedValue).toEqual(delivered[0]!.record.completedValue);
        for (const o of outcomes.filter((x) => x.outcome === "already_completed")) {
          expect(o.record.completedValue).toEqual(stored.completedValue);
        }
        // The winner's value, and only it, was delivered as the signal.
        const signals = await s.loadSignals("tok-race");
        expect(signals.map((sig) => [sig.signalName, sig.payload])).toEqual([
          ["approve", stored.completedValue],
        ]);
      });

      it("completion delivers the token's signal; a repeat delivers nothing", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "tok-deliver", workflowName: "t", input: {} });
        await s.createSignalToken({
          tokenId: "tk-deliver",
          workflowId: "tok-deliver",
          signalName: "approve",
          bearer: "b",
          tags: [],
          expiresAt: future(),
        });
        expect(await s.loadSignals("tok-deliver")).toEqual([]);

        const first = await s.completeSignalToken({
          tokenId: "tk-deliver",
          value: { ok: true },
          now: new Date(),
        });
        expect(first.outcome).toBe("delivered");
        expect(first.record.completedValue).toEqual({ ok: true });
        const delivered = await s.loadSignals("tok-deliver");
        expect(delivered.map((sig) => [sig.signalName, sig.payload])).toEqual([
          ["approve", { ok: true }],
        ]);

        // A later delivery under the same name is not overwritten by a
        // repeat completion of the consumed token.
        await s.deliverSignal({ workflowId: "tok-deliver", signalName: "approve", payload: "x" });
        const again = await s.completeSignalToken({
          tokenId: "tk-deliver",
          value: { ok: false },
          now: new Date(),
        });
        expect(again.outcome).toBe("already_completed");
        expect(again.record.completedValue).toEqual({ ok: true });
        const after = await s.loadSignals("tok-deliver");
        expect(after.map((sig) => [sig.signalName, sig.payload])).toEqual([["approve", "x"]]);
      });

      it("completing an unknown token throws", async () => {
        const s = await getStorage();
        await expect(
          s.completeSignalToken({ tokenId: "tk-missing", value: 1, now: new Date() }),
        ).rejects.toThrow();
      });

      it("lists a workflow's tokens newest first", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "tok-list", workflowName: "t", input: {} });
        for (const id of ["tk-a", "tk-b", "tk-c"]) {
          await s.createSignalToken({
            tokenId: id,
            workflowId: "tok-list",
            signalName: "approve",
            bearer: id,
            tags: [],
            expiresAt: future(),
          });
          await sleep(5);
        }
        const listed = await s.listSignalTokensForWorkflow("tok-list");
        expect(listed.map((t) => t.tokenId)).toEqual(["tk-c", "tk-b", "tk-a"]);
        expect(await s.listSignalTokensForWorkflow("tok-none")).toEqual([]);
      });
    });

    // -------------------------------------------------------------------
    // streams
    // -------------------------------------------------------------------

    // -------------------------------------------------------------------
    // Repeated calls — a resend of a call whose answer was lost (a remote
    // client retrying after a dropped connection) answers like the first
    // and changes nothing more.
    // -------------------------------------------------------------------

    describe("repeated calls answer like the first", () => {
      it("tryLock / tryLockAndLoad with the same attemptId get the same lock", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "rep-lock", workflowName: "t", input: {} });
        const params = { workflowId: "rep-lock", lockDurationMs: 60_000, attemptId: "att-1" };
        const first = await s.tryLock(params);
        const again = await s.tryLock(params);
        expect(first.acquired).toBe(true);
        expect(again).toEqual(first);
        // Another attempt is still locked out.
        expect((await s.tryLock({ ...params, attemptId: "att-2" })).acquired).toBe(false);
        expect((await s.tryLock({ workflowId: "rep-lock", lockDurationMs: 1 })).acquired).toBe(
          false,
        );

        await s.createWorkflow({ workflowId: "rep-lock-load", workflowName: "t", input: {} });
        const load = { workflowId: "rep-lock-load", lockDurationMs: 60_000, attemptId: "att-3" };
        const loaded = await s.tryLockAndLoad(load);
        const loadedAgain = await s.tryLockAndLoad(load);
        expect(loaded.locked).toBe(true);
        expect(loadedAgain.locked).toBe(true);
        expect(loadedAgain.token).toBe(loaded.token!);
      });

      it("startFreshRun with expectedRun bumps the run once", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "rep-fresh", workflowName: "t", input: {} });
        await s.completeWorkflow({ workflowId: "rep-fresh", result: 1 });
        const first = await s.startFreshRun({ workflowId: "rep-fresh", expectedRun: 1 });
        const history = (await s.loadRunHistory({ workflowId: "rep-fresh" })).length;
        const again = await s.startFreshRun({ workflowId: "rep-fresh", expectedRun: 1 });
        expect(first).toBe(2);
        expect(again).toBe(2);
        expect((await s.loadWorkflow("rep-fresh"))?.run).toBe(2);
        expect(await s.loadRunHistory({ workflowId: "rep-fresh" })).toHaveLength(history);
      });

      it("appendStreamChunk with the same chunkId appends once", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "rep-chunk", workflowName: "t", input: {} });
        const params = {
          workflowId: "rep-chunk",
          streamId: "out",
          payload: { n: 1 },
          appendedBy: "workflow" as const,
          chunkId: "c-1",
        };
        const first = await s.appendStreamChunk(params);
        const again = await s.appendStreamChunk(params);
        expect(again).toEqual(first);
        const next = await s.appendStreamChunk({ ...params, chunkId: "c-2" });
        expect(next.chunkIndex).toBe(first.chunkIndex + 1);
        expect(await s.readStreamChunks({ workflowId: "rep-chunk", streamId: "out" })).toHaveLength(
          2,
        );
      });

      it("createSignalToken without an idempotency key, same tokenId, answers the same token", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "rep-tok", workflowName: "t", input: {} });
        const params = {
          tokenId: "rep-tk-1",
          workflowId: "rep-tok",
          signalName: "approve",
          bearer: "b1",
          tags: [],
          expiresAt: new Date(Date.now() + 60_000),
        };
        const first = await s.createSignalToken(params);
        const again = await s.createSignalToken(params);
        expect(again.isCached).toBe(first.isCached);
        expect(again.record).toEqual(first.record);
        await expect(s.createSignalToken({ ...params, bearer: "other" })).rejects.toThrow();
      });

      it("completeSignalToken with the same value answers delivered again, delivering once", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "rep-done", workflowName: "t", input: {} });
        await s.createSignalToken({
          tokenId: "rep-tk-2",
          workflowId: "rep-done",
          signalName: "approve",
          bearer: "b",
          tags: [],
          expiresAt: new Date(Date.now() + 60_000),
        });
        const params = { tokenId: "rep-tk-2", value: { ok: true }, now: new Date() };
        const first = await s.completeSignalToken(params);
        const again = await s.completeSignalToken(params);
        expect(first.outcome).toBe("delivered");
        expect(again.outcome).toBe("delivered");
        expect(again.record.completedValue).toEqual(first.record.completedValue);
        const other = await s.completeSignalToken({ ...params, value: { ok: false } });
        expect(other.outcome).toBe("already_completed");
        expect(await s.loadSignals("rep-done")).toHaveLength(1);
      });

      it("completePendingEntry with the same exit answers completed again", async () => {
        const s = await getStorage();
        if (!hasCapability(s, "journal")) return;
        await s.createWorkflow({ workflowId: "rep-entry", workflowName: "t", input: {} });
        await s.appendPendingEntry({
          workflowId: "rep-entry",
          stepName: "s",
          activityIndex: 0,
          activityName: "go",
          stepType: "signal",
        });
        const exit = { tag: "Success" as const, value: { $signal: "delivered", value: 1 } };
        const params = { workflowId: "rep-entry", stepName: "s", activityIndex: 0, exit };
        const first = await s.completePendingEntry(params);
        const again = await s.completePendingEntry(params);
        expect(first).toEqual({ completed: true, exit });
        expect(again).toEqual(first);
        const other = await s.completePendingEntry({
          ...params,
          exit: { tag: "Success", value: { $signal: "timeout" } },
        });
        expect(other).toEqual({ completed: false, exit });
      });
    });

    describe("streams", () => {
      it("concurrent appends get distinct, gap-free indices", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "str-race", workflowName: "t", input: {} });
        const results = await Promise.all(
          Array.from({ length: 20 }, (_, i) =>
            s.appendStreamChunk({
              workflowId: "str-race",
              streamId: "out",
              payload: { i },
              appendedBy: "workflow",
            }),
          ),
        );
        const indices = results.map((r) => r.chunkIndex).sort((a, b) => a - b);
        expect(indices).toEqual(Array.from({ length: 20 }, (_, i) => i));
        const chunks = await s.readStreamChunks({ workflowId: "str-race", streamId: "out" });
        expect(chunks.map((c) => c.chunkIndex)).toEqual(indices);
      });

      it("reads with since (exclusive) and limit, per stream", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "str-page", workflowName: "t", input: {} });
        for (let i = 0; i < 5; i++) {
          await s.appendStreamChunk({
            workflowId: "str-page",
            streamId: "out",
            payload: i,
            appendedBy: i % 2 === 0 ? "workflow" : "external",
          });
        }
        await s.appendStreamChunk({
          workflowId: "str-page",
          streamId: "other",
          payload: "x",
          appendedBy: "external",
        });
        const page = await s.readStreamChunks({
          workflowId: "str-page",
          streamId: "out",
          since: 1,
          limit: 2,
        });
        expect(page.map((c) => [c.chunkIndex, c.payload, c.appendedBy])).toEqual([
          [2, 2, "workflow"],
          [3, 3, "external"],
        ]);
        expect(page[0]!.appendedAt).toBeInstanceOf(Date);
        const other = await s.readStreamChunks({ workflowId: "str-page", streamId: "other" });
        expect(other.map((c) => c.chunkIndex)).toEqual([0]);
      });
    });

    // -------------------------------------------------------------------
    // setWorkflowMetadata
    // -------------------------------------------------------------------

    describe("setWorkflowMetadata", () => {
      it("shallow-merges and deletes keys set to null", async () => {
        const s = await getStorage();
        await s.createWorkflow({
          workflowId: "meta-merge",
          workflowName: "t",
          input: {},
          metadata: { keep: 1, drop: 2 },
        });
        await s.setWorkflowMetadata({
          workflowId: "meta-merge",
          patch: { drop: null, added: { deep: true } },
        });
        expect((await s.loadWorkflow("meta-merge"))!.metadata).toEqual({
          keep: 1,
          added: { deep: true },
        });
      });

      it("concurrent patches on different keys all land", async () => {
        const s = await getStorage();
        await s.createWorkflow({ workflowId: "meta-race", workflowName: "t", input: {} });
        const keys = ["a", "b", "c", "d", "e", "f"];
        await Promise.all(
          keys.map((k, i) => s.setWorkflowMetadata({ workflowId: "meta-race", patch: { [k]: i } })),
        );
        expect((await s.loadWorkflow("meta-race"))!.metadata).toEqual({
          a: 0,
          b: 1,
          c: 2,
          d: 3,
          e: 4,
          f: 5,
        });
      });
    });

    // -------------------------------------------------------------------
    // purge removes dependent records
    // -------------------------------------------------------------------

    describe("purgeCompleted dependents", () => {
      it("purges tripwired runs too", async () => {
        const s = await getStorage();
        if (typeof s.tripwireWorkflow !== "function") return;
        const before = new Date(Date.now() - 1_000);
        await s.createWorkflow({ workflowId: "purge-tw", workflowName: "t", input: {} });
        await s.tripwireWorkflow({ workflowId: "purge-tw", reason: { why: "x" } });
        await sleep(10);
        const deleted = await s.purgeCompleted({ from: before, to: new Date(), limit: 100 });
        expect(deleted).toBe(1);
        expect(await s.loadWorkflow("purge-tw")).toBeNull();
      });

      it("removes signal tokens and streams of purged runs", async () => {
        const s = await getStorage();
        const before = new Date(Date.now() - 1_000);
        await s.createWorkflow({ workflowId: "purge-deps", workflowName: "t", input: {} });
        await s.createSignalToken({
          tokenId: "tk-purge",
          workflowId: "purge-deps",
          signalName: "approve",
          bearer: "b",
          tags: [],
          expiresAt: new Date(Date.now() + 60_000),
        });
        await s.appendStreamChunk({
          workflowId: "purge-deps",
          streamId: "out",
          payload: 1,
          appendedBy: "workflow",
        });
        await s.completeWorkflow({ workflowId: "purge-deps", result: "done" });
        await sleep(10);

        await s.purgeCompleted({ from: before, to: new Date(), limit: 100 });

        expect(await s.loadWorkflow("purge-deps")).toBeNull();
        expect(await s.findSignalTokenById("tk-purge")).toBeNull();
        expect(await s.listSignalTokensForWorkflow("purge-deps")).toEqual([]);
        expect(await s.readStreamChunks({ workflowId: "purge-deps", streamId: "out" })).toEqual([]);
      });

      it("removes step attempts of purged runs and keeps those of other runs", async () => {
        const s = await getStorage();
        if (!hasCapability(s, "stepAttempts")) return;
        const before = new Date(Date.now() - 1_000);
        const attempt = (workflowId: string): StepAttemptRecord => ({
          workflowId,
          stepName: "a",
          attempt: 1,
          type: "execution",
          status: "completed",
          result: { ok: true },
          durationMs: 5,
          startedAt: new Date(),
          completedAt: new Date(),
        });
        await s.createWorkflow({ workflowId: "purge-att", workflowName: "t", input: {} });
        await s.createWorkflow({ workflowId: "purge-att-live", workflowName: "t", input: {} });
        await s.saveStepAttempt({ record: attempt("purge-att") });
        await s.saveStepAttempt({ record: attempt("purge-att-live") });
        await s.completeWorkflow({ workflowId: "purge-att", result: "done" });
        await sleep(10);

        await s.purgeCompleted({ from: before, to: new Date(), limit: 100 });

        expect(await s.loadWorkflow("purge-att")).toBeNull();
        expect(await s.loadStepAttempts({ workflowId: "purge-att" })).toEqual([]);
        expect(await s.loadStepAttempts({ workflowId: "purge-att-live" })).toHaveLength(1);
      });
    });

    // -------------------------------------------------------------------
    // scanner queries (opt-in) — listDueTimers / listSignalWakeups /
    // listOrphanedRuns / listChildEndedWaits
    // -------------------------------------------------------------------

    if (options.hasScannerQueries) {
      describe("scanner queries", () => {
        type ScannerStorage = WorkflowStorage &
          Required<
            Pick<
              WorkflowStorage,
              | "listDueTimers"
              | "listSignalWakeups"
              | "listOrphanedRuns"
              | "listChildEndedWaits"
              | "listUpdateWakeups"
            >
          >;

        async function getScannerStorage(): Promise<ScannerStorage> {
          const s = await getStorage();
          if (
            !s.listDueTimers ||
            !s.listSignalWakeups ||
            !s.listOrphanedRuns ||
            !s.listChildEndedWaits ||
            !s.listUpdateWakeups
          ) {
            throw new Error(
              "storageTestSuite was invoked with hasScannerQueries: true, but the factory " +
                "returned a storage without listDueTimers / listSignalWakeups / " +
                "listOrphanedRuns / listChildEndedWaits / listUpdateWakeups.",
            );
          }
          return s as ScannerStorage;
        }

        const past = (): Date => new Date(Date.now() - 60_000);
        const future = (): Date => new Date(Date.now() + 60 * 60_000);

        async function createSleeping(params: {
          s: WorkflowStorage;
          workflowId: string;
          wakeAt: Date;
          stepName?: string;
        }): Promise<void> {
          await params.s.createWorkflow({
            workflowId: params.workflowId,
            workflowName: "scan-wf",
            input: { id: params.workflowId },
            version: "v1",
          });
          await params.s.suspendWorkflow({
            workflowId: params.workflowId,
            stepName: params.stepName ?? "nap",
            stepUpdate: {
              status: "sleeping",
              stepType: "sleep",
              wakeAt: params.wakeAt,
            },
          });
        }

        async function createWaiting(params: {
          s: WorkflowStorage;
          workflowId: string;
          signalName: string;
          stepName?: string;
          signalTimeoutAt?: Date;
        }): Promise<void> {
          await params.s.createWorkflow({
            workflowId: params.workflowId,
            workflowName: "scan-wf",
            input: { id: params.workflowId },
          });
          await params.s.suspendWorkflow({
            workflowId: params.workflowId,
            stepName: params.stepName ?? "wait",
            stepUpdate: {
              status: "waiting_for_signal",
              stepType: "signal",
              signalName: params.signalName,
              ...(params.signalTimeoutAt ? { signalTimeoutAt: params.signalTimeoutAt } : {}),
            },
          });
        }

        describe("listDueTimers", () => {
          it("returns a suspended run whose sleep is due", async () => {
            const s = await getScannerStorage();
            await createSleeping({ s, workflowId: "due-1", wakeAt: past() });

            const rows = await s.listDueTimers({ now: new Date(), limit: 10 });
            expect(rows).toHaveLength(1);
            expect(rows[0]!.workflowId).toBe("due-1");
            expect(rows[0]!.workflowName).toBe("scan-wf");
            expect(rows[0]!.version).toBe("v1");
            expect(rows[0]!.input).toEqual({ id: "due-1" });
            expect(rows[0]!.stepName).toBe("nap");
            expect(rows[0]!.reason).toBe("sleep");
          });

          it("excludes sleeps that are not yet due", async () => {
            const s = await getScannerStorage();
            await createSleeping({ s, workflowId: "due-later", wakeAt: future() });

            expect(await s.listDueTimers({ now: new Date(), limit: 10 })).toEqual([]);
          });

          it("excludes runs that are no longer suspended", async () => {
            const s = await getScannerStorage();
            await createSleeping({ s, workflowId: "due-done", wakeAt: past() });
            await s.completeWorkflow({ workflowId: "due-done", result: "ok" });
            await createSleeping({ s, workflowId: "due-failed", wakeAt: past() });
            await s.failWorkflow({ workflowId: "due-failed", error: "boom" });

            expect(await s.listDueTimers({ now: new Date(), limit: 10 })).toEqual([]);
          });

          it("reports a passed signal timeout as signal-timeout", async () => {
            const s = await getScannerStorage();
            await createWaiting({
              s,
              workflowId: "due-sigto",
              signalName: "approval",
              signalTimeoutAt: past(),
            });
            await createWaiting({
              s,
              workflowId: "due-sigto-later",
              signalName: "approval",
              signalTimeoutAt: future(),
            });
            await createWaiting({ s, workflowId: "due-sig-forever", signalName: "approval" });

            const rows = await s.listDueTimers({ now: new Date(), limit: 10 });
            expect(rows).toHaveLength(1);
            expect(rows[0]!.workflowId).toBe("due-sigto");
            expect(rows[0]!.reason).toBe("signal-timeout");
            expect(rows[0]!.signalName).toBe("approval");
            expect(rows[0]!.stepName).toBe("wait");
          });

          it("returns one row per run when two of its steps are due", async () => {
            const s = await getScannerStorage();
            await createSleeping({ s, workflowId: "due-two", wakeAt: past(), stepName: "b-nap" });
            await s.suspendWorkflow({
              workflowId: "due-two",
              stepName: "a-nap",
              stepUpdate: {
                status: "sleeping",
                stepType: "sleep",
                wakeAt: past(),
              },
            });

            const rows = await s.listDueTimers({ now: new Date(), limit: 10 });
            expect(rows).toHaveLength(1);
            expect(rows[0]!.workflowId).toBe("due-two");
            expect(rows[0]!.stepName).toBe("a-nap");
          });

          it("keyset-paginates every due run exactly once, in order, across resumes", async () => {
            const s = await getScannerStorage();
            const ids = Array.from({ length: 7 }, (_, i) => `due-page-${i}`);
            for (const id of ids) await createSleeping({ s, workflowId: id, wakeAt: past() });
            await createSleeping({ s, workflowId: "due-page-x-later", wakeAt: future() });

            const now = new Date();
            const seen: string[] = [];
            const page1 = await s.listDueTimers({ now, limit: 3 });
            expect(page1.map((r) => r.workflowId)).toEqual(ids.slice(0, 3));
            seen.push(...page1.map((r) => r.workflowId));

            // Resume rows of the first page before asking for the next one:
            // they leave the due set, which must not shift later pages.
            await s.saveStepResult({
              workflowId: "due-page-0",
              stepName: "nap",
              result: null,
              durationMs: 1,
              startedAt: new Date(),
            });
            await s.completeWorkflow({ workflowId: "due-page-1", result: "ok" });

            let after = page1.at(-1)!.workflowId;
            for (;;) {
              const page = await s.listDueTimers({ now, limit: 3, afterWorkflowId: after });
              if (page.length === 0) break;
              expect(page.length).toBeLessThanOrEqual(3);
              seen.push(...page.map((r) => r.workflowId));
              after = page.at(-1)!.workflowId;
            }
            expect(seen).toEqual(ids);

            const fromStart = await s.listDueTimers({ now, limit: 10 });
            expect(fromStart.map((r) => r.workflowId)).toEqual(ids.slice(2));
          });
        });

        describe("listSignalWakeups", () => {
          it("returns only runs whose awaited signal was delivered", async () => {
            const s = await getScannerStorage();
            await createWaiting({ s, workflowId: "sw-hit", signalName: "approval" });
            await createWaiting({ s, workflowId: "sw-other-name", signalName: "approval" });
            await s.deliverSignal({
              workflowId: "sw-other-name",
              signalName: "rejection",
              payload: { no: true },
            });
            await createWaiting({ s, workflowId: "sw-none", signalName: "approval" });
            await s.deliverSignal({
              workflowId: "sw-hit",
              signalName: "approval",
              payload: { ok: 1 },
            });

            const rows = await s.listSignalWakeups({ limit: 10 });
            expect(rows).toHaveLength(1);
            expect(rows[0]!.workflowId).toBe("sw-hit");
            expect(rows[0]!.workflowName).toBe("scan-wf");
            expect(rows[0]!.input).toEqual({ id: "sw-hit" });
            expect(rows[0]!.stepName).toBe("wait");
            expect(rows[0]!.reason).toBe("signal");
            expect(rows[0]!.signalName).toBe("approval");
            expect(rows[0]!.signalPayload).toEqual({ ok: 1 });
          });

          it("carries the latest payload after a repeated delivery", async () => {
            const s = await getScannerStorage();
            await createWaiting({ s, workflowId: "sw-latest", signalName: "approval" });
            await s.deliverSignal({
              workflowId: "sw-latest",
              signalName: "approval",
              payload: { n: 1 },
            });
            await s.deliverSignal({
              workflowId: "sw-latest",
              signalName: "approval",
              payload: { n: 2 },
            });

            const rows = await s.listSignalWakeups({ limit: 10 });
            expect(rows).toHaveLength(1);
            expect(rows[0]!.signalPayload).toEqual({ n: 2 });
          });

          it("excludes runs that are not suspended", async () => {
            const s = await getScannerStorage();
            await createWaiting({ s, workflowId: "sw-done", signalName: "approval" });
            await s.deliverSignal({ workflowId: "sw-done", signalName: "approval", payload: {} });
            await s.completeWorkflow({ workflowId: "sw-done", result: "ok" });

            expect(await s.listSignalWakeups({ limit: 10 })).toEqual([]);
          });

          it("returns one row per run when two waiting steps have deliveries", async () => {
            const s = await getScannerStorage();
            await createWaiting({ s, workflowId: "sw-two", signalName: "b", stepName: "wait-b" });
            await s.suspendWorkflow({
              workflowId: "sw-two",
              stepName: "wait-a",
              stepUpdate: {
                status: "waiting_for_signal",
                stepType: "signal",
                signalName: "a",
              },
            });
            await s.deliverSignal({ workflowId: "sw-two", signalName: "a", payload: "A" });
            await s.deliverSignal({ workflowId: "sw-two", signalName: "b", payload: "B" });

            const rows = await s.listSignalWakeups({ limit: 10 });
            expect(rows).toHaveLength(1);
            expect(rows[0]!.stepName).toBe("wait-a");
            expect(rows[0]!.signalPayload).toBe("A");
          });

          it("does not return a run whose signals were cleared by startFreshRun", async () => {
            const s = await getScannerStorage();
            await createWaiting({ s, workflowId: "sw-fresh", signalName: "approval" });
            await s.deliverSignal({
              workflowId: "sw-fresh",
              signalName: "approval",
              payload: { stale: true },
            });
            await s.startFreshRun({ workflowId: "sw-fresh" });
            await s.suspendWorkflow({
              workflowId: "sw-fresh",
              stepName: "wait",
              stepUpdate: {
                status: "waiting_for_signal",
                stepType: "signal",
                signalName: "approval",
              },
            });

            expect(await s.listSignalWakeups({ limit: 10 })).toEqual([]);
          });

          it("keyset-paginates in workflowId order", async () => {
            const s = await getScannerStorage();
            const ids = Array.from({ length: 5 }, (_, i) => `sw-page-${i}`);
            for (const id of ids) {
              await createWaiting({ s, workflowId: id, signalName: "go" });
              await s.deliverSignal({ workflowId: id, signalName: "go", payload: id });
            }

            const seen: string[] = [];
            let after: string | undefined;
            for (;;) {
              const page = await s.listSignalWakeups({ limit: 2, afterWorkflowId: after });
              if (page.length === 0) break;
              seen.push(...page.map((r) => r.workflowId));
              after = page.at(-1)!.workflowId;
            }
            expect(seen).toEqual(ids);
          });
        });

        describe("listChildEndedWaits", () => {
          const childWake = (child: string, run = 1): string =>
            `workflow.child-ended:${child}#${run}`;

          it("returns suspended runs parked on an undelivered child wake-up, with every such wait", async () => {
            const s = await getScannerStorage();
            await createWaiting({
              s,
              workflowId: "cw-parent",
              signalName: childWake("kid-b"),
              stepName: "b",
            });
            await s.suspendWorkflow({
              workflowId: "cw-parent",
              stepName: "a",
              stepUpdate: {
                status: "waiting_for_signal",
                stepType: "signal",
                signalName: childWake("kid-a", 2),
              },
            });
            // An ordinary signal wait is not a child wait.
            await createWaiting({ s, workflowId: "cw-plain", signalName: "approval" });
            // Delivered already: nothing lost.
            await createWaiting({ s, workflowId: "cw-delivered", signalName: childWake("kid-c") });
            await s.deliverSignal({
              workflowId: "cw-delivered",
              signalName: childWake("kid-c"),
              payload: {},
            });
            // Not suspended.
            await createWaiting({ s, workflowId: "cw-done", signalName: childWake("kid-d") });
            await s.completeWorkflow({ workflowId: "cw-done", result: "ok" });

            expect(await s.listChildEndedWaits({ limit: 10 })).toEqual([
              {
                workflowId: "cw-parent",
                waits: [
                  { stepName: "a", signalName: childWake("kid-a", 2) },
                  { stepName: "b", signalName: childWake("kid-b") },
                ],
              },
            ]);
          });

          it("keyset-paginates by run in workflowId order", async () => {
            const s = await getScannerStorage();
            const ids = Array.from({ length: 5 }, (_, i) => `cw-page-${i}`);
            for (const id of ids) {
              await createWaiting({ s, workflowId: id, signalName: childWake(`${id}-kid`) });
            }

            const seen: string[] = [];
            let after: string | undefined;
            for (;;) {
              const page = await s.listChildEndedWaits({ limit: 2, afterWorkflowId: after });
              if (page.length === 0) break;
              expect(page.length).toBeLessThanOrEqual(2);
              seen.push(...page.map((r) => r.workflowId));
              after = page.at(-1)!.workflowId;
            }
            expect(seen).toEqual(ids);
          });
        });

        describe("listUpdateWakeups", () => {
          const request = (id: string): string => `workflow.update:${id}`;
          const result = (id: string): string => `workflow.update-result:${id}`;

          it("returns suspended runs holding an update request with no result, one row per run", async () => {
            const s = await getScannerStorage();
            await createWaiting({ s, workflowId: "uw-pending", signalName: "go", stepName: "b" });
            await s.suspendWorkflow({
              workflowId: "uw-pending",
              stepName: "a",
              stepUpdate: { status: "waiting_for_signal", stepType: "signal", signalName: "other" },
            });
            for (const id of ["u1", "u2"]) {
              await s.deliverSignal({
                workflowId: "uw-pending",
                signalName: request(id),
                payload: { updateId: id },
              });
            }
            // Answered: nothing to apply.
            await createWaiting({ s, workflowId: "uw-answered", signalName: "go" });
            await s.deliverSignal({
              workflowId: "uw-answered",
              signalName: request("x"),
              payload: {},
            });
            await s.deliverSignal({
              workflowId: "uw-answered",
              signalName: result("x"),
              payload: {},
            });
            // Answered one, pending another: still listed.
            await createWaiting({ s, workflowId: "uw-partial", signalName: "go" });
            await s.deliverSignal({
              workflowId: "uw-partial",
              signalName: request("x"),
              payload: {},
            });
            await s.deliverSignal({
              workflowId: "uw-partial",
              signalName: result("x"),
              payload: {},
            });
            await s.deliverSignal({
              workflowId: "uw-partial",
              signalName: request("y"),
              payload: {},
            });
            // Only the handler list, a result, or a look-alike name: not requests.
            await createWaiting({ s, workflowId: "uw-noise", signalName: "go" });
            await s.deliverSignal({
              workflowId: "uw-noise",
              signalName: "workflow.update-handlers",
              payload: { updates: [] },
            });
            await s.deliverSignal({ workflowId: "uw-noise", signalName: result("z"), payload: {} });
            await s.deliverSignal({
              workflowId: "uw-noise",
              signalName: "workflow.updated",
              payload: {},
            });
            // No request at all.
            await createWaiting({ s, workflowId: "uw-none", signalName: "go" });
            // Not suspended.
            await createWaiting({ s, workflowId: "uw-done", signalName: "go" });
            await s.deliverSignal({ workflowId: "uw-done", signalName: request("d"), payload: {} });
            await s.completeWorkflow({ workflowId: "uw-done", result: "ok" });

            const rows = await s.listUpdateWakeups({ limit: 10 });
            expect(rows.map((r) => r.workflowId)).toEqual(["uw-partial", "uw-pending"]);
            expect(rows.find((r) => r.workflowId === "uw-pending")).toMatchObject({
              workflowName: "scan-wf",
              input: { id: "uw-pending" },
              stepName: "a",
              reason: "update",
            });
          });

          it("keyset-paginates by run in workflowId order", async () => {
            const s = await getScannerStorage();
            const ids = Array.from({ length: 5 }, (_, i) => `uw-page-${i}`);
            for (const id of ids) {
              await createWaiting({ s, workflowId: id, signalName: "go" });
              await s.deliverSignal({ workflowId: id, signalName: request("p"), payload: {} });
            }
            const seen: string[] = [];
            let after: string | undefined;
            for (;;) {
              const page = await s.listUpdateWakeups({ limit: 2, afterWorkflowId: after });
              if (page.length === 0) break;
              expect(page.length).toBeLessThanOrEqual(2);
              seen.push(...page.map((r) => r.workflowId));
              after = page.at(-1)!.workflowId;
            }
            expect(seen).toEqual(ids);
          });
        });

        describe("listOrphanedRuns", () => {
          // Lock expiry and `updatedAt` may come from the backend's own
          // clock, so the bounds sit well clear of "right now".
          const later = (): Date => new Date(Date.now() + 5_000);

          it("returns pending and running runs that hold no lock", async () => {
            const s = await getScannerStorage();
            await s.createWorkflow({
              workflowId: "orph-pending",
              workflowName: "orph-wf",
              input: { a: 1 },
              version: "v2",
              metadata: { team: "x" },
            });
            await s.createWorkflow({
              workflowId: "orph-running",
              workflowName: "orph-wf",
              input: {},
            });
            await s.saveStepResult({
              workflowId: "orph-running",
              stepName: "s1",
              result: 1,
              durationMs: 1,
              startedAt: new Date(),
            });

            const rows = await s.listOrphanedRuns({
              now: later(),
              updatedBefore: later(),
              limit: 10,
            });
            expect(rows.map((r) => r.workflowId)).toEqual(["orph-pending", "orph-running"]);
            expect(rows[0]!.status).toBe("pending");
            expect(rows[0]!.workflowName).toBe("orph-wf");
            expect(rows[0]!.version).toBe("v2");
            expect(rows[0]!.input).toEqual({ a: 1 });
            expect(rows[0]!.metadata).toEqual({ team: "x" });
            expect(rows[1]!.status).toBe("running");

            // Without input: the same rows; a backend may skip reading it.
            const lean = await s.listOrphanedRuns({
              now: later(),
              updatedBefore: later(),
              limit: 10,
              withInput: false,
            });
            expect(lean.map((r) => r.workflowId)).toEqual(["orph-pending", "orph-running"]);
            expect(lean[0]!.version).toBe("v2");
            expect(lean[0]!.metadata).toEqual({ team: "x" });
            if (lean[0]!.input !== undefined) expect(lean[0]!.input).toEqual({ a: 1 });
          });

          it("excludes runs holding a live lock and includes runs whose lock expired", async () => {
            const s = await getScannerStorage();
            await s.createWorkflow({ workflowId: "orph-live", workflowName: "orph-wf", input: {} });
            await s.createWorkflow({
              workflowId: "orph-expired",
              workflowName: "orph-wf",
              input: {},
            });
            const live = await s.tryLock({ workflowId: "orph-live", lockDurationMs: 60_000 });
            expect(live.acquired).toBe(true);
            const expired = await s.tryLock({ workflowId: "orph-expired", lockDurationMs: 1 });
            expect(expired.acquired).toBe(true);
            await lockLapsed({ storage: s, workflowId: "orph-expired" });

            const rows = await s.listOrphanedRuns({
              now: later(),
              updatedBefore: later(),
              limit: 10,
            });
            expect(rows.map((r) => r.workflowId)).toEqual(["orph-expired"]);
            await s.releaseLock({ workflowId: "orph-live", guard: { fenceToken: live.token } });
          });

          it("excludes suspended and terminal runs", async () => {
            const s = await getScannerStorage();
            await createSleeping({ s, workflowId: "orph-suspended", wakeAt: past() });
            await s.createWorkflow({
              workflowId: "orph-completed",
              workflowName: "orph-wf",
              input: {},
            });
            await s.completeWorkflow({ workflowId: "orph-completed", result: "ok" });
            await s.createWorkflow({
              workflowId: "orph-failed",
              workflowName: "orph-wf",
              input: {},
            });
            await s.failWorkflow({ workflowId: "orph-failed", error: "boom" });

            expect(
              await s.listOrphanedRuns({ now: later(), updatedBefore: later(), limit: 10 }),
            ).toEqual([]);
          });

          it("leaves alone runs updated after updatedBefore", async () => {
            const s = await getScannerStorage();
            await s.createWorkflow({
              workflowId: "orph-fresh",
              workflowName: "orph-wf",
              input: {},
            });

            expect(
              await s.listOrphanedRuns({
                now: later(),
                updatedBefore: new Date(Date.now() - 60_000),
                limit: 10,
              }),
            ).toEqual([]);
          });

          it("keyset-paginates in workflowId order", async () => {
            const s = await getScannerStorage();
            const ids = Array.from({ length: 5 }, (_, i) => `orph-page-${i}`);
            for (const id of ids) {
              await s.createWorkflow({ workflowId: id, workflowName: "orph-wf", input: {} });
            }

            const seen: string[] = [];
            let after: string | undefined;
            for (;;) {
              const page = await s.listOrphanedRuns({
                now: later(),
                updatedBefore: later(),
                limit: 2,
                afterWorkflowId: after,
              });
              if (page.length === 0) break;
              expect(page.length).toBeLessThanOrEqual(2);
              seen.push(...page.map((r) => r.workflowId));
              after = page.at(-1)!.workflowId;
            }
            expect(seen).toEqual(ids);
          });
        });

        // Keyset paging while rows change between pages: every query walks
        // the rows in id order past a cursor, so a row present throughout is
        // returned exactly once, a row that appears ahead of the cursor is
        // returned, and nothing is returned twice, whatever is resumed,
        // finished, or added meanwhile.
        describe("keyset paging while rows change between pages", () => {
          const LIMIT = 4;
          const ROWS = 3 * LIMIT + 3;
          const idOf = (prefix: string, n: number): string =>
            `${prefix}-${String(n).padStart(5, "0")}`;

          interface Scenario {
            prefix: string;
            /** Make `id` a row the query returns. */
            create(s: ScannerStorage, id: string): Promise<unknown>;
            /** Make `id` leave the query (a resumed or finished run). */
            retire(s: ScannerStorage, id: string): Promise<unknown>;
            fetch(s: ScannerStorage, params: { after?: string }): Promise<string[]>;
          }

          const scenarios: Record<string, Scenario> = {
            listDueTimers: {
              prefix: "churn-due",
              create: (s, id) => createSleeping({ s, workflowId: id, wakeAt: past() }),
              retire: (s, id) => s.completeWorkflow({ workflowId: id, result: null }),
              fetch: async (s, { after }) =>
                (
                  await s.listDueTimers({
                    now: new Date(),
                    limit: LIMIT,
                    ...(after !== undefined && { afterWorkflowId: after }),
                  })
                ).map((r) => r.workflowId),
            },
            listSignalWakeups: {
              prefix: "churn-sig",
              create: async (s, id) => {
                await createWaiting({ s, workflowId: id, signalName: "go" });
                await s.deliverSignal({ workflowId: id, signalName: "go", payload: 1 });
              },
              retire: (s, id) => s.completeWorkflow({ workflowId: id, result: null }),
              fetch: async (s, { after }) =>
                (
                  await s.listSignalWakeups({
                    limit: LIMIT,
                    ...(after !== undefined && { afterWorkflowId: after }),
                  })
                ).map((r) => r.workflowId),
            },
            listUpdateWakeups: {
              prefix: "churn-upd",
              create: async (s, id) => {
                await createWaiting({ s, workflowId: id, signalName: "go" });
                await s.deliverSignal({
                  workflowId: id,
                  signalName: "workflow.update:u",
                  payload: {},
                });
              },
              retire: (s, id) => s.completeWorkflow({ workflowId: id, result: null }),
              fetch: async (s, { after }) =>
                (
                  await s.listUpdateWakeups({
                    limit: LIMIT,
                    ...(after !== undefined && { afterWorkflowId: after }),
                  })
                ).map((r) => r.workflowId),
            },
            listChildEndedWaits: {
              prefix: "churn-child",
              create: (s, id) =>
                createWaiting({
                  s,
                  workflowId: id,
                  signalName: `workflow.child-ended:${id}-kid#1`,
                }),
              retire: (s, id) => s.completeWorkflow({ workflowId: id, result: null }),
              fetch: async (s, { after }) =>
                (
                  await s.listChildEndedWaits({
                    limit: LIMIT,
                    ...(after !== undefined && { afterWorkflowId: after }),
                  })
                ).map((r) => r.workflowId),
            },
            listOrphanedRuns: {
              prefix: "churn-orph",
              create: (s, id) =>
                s.createWorkflow({ workflowId: id, workflowName: "orph-wf", input: {} }),
              retire: (s, id) => s.completeWorkflow({ workflowId: id, result: null }),
              fetch: async (s, { after }) => {
                const later = new Date(Date.now() + 5_000);
                return (
                  await s.listOrphanedRuns({
                    now: later,
                    updatedBefore: later,
                    limit: LIMIT,
                    ...(after !== undefined && { afterWorkflowId: after }),
                  })
                ).map((r) => r.workflowId);
              },
            },
          };

          async function drain(params: {
            s: ScannerStorage;
            sc: Scenario;
            afterPage?: (page: string[], pageNo: number) => Promise<void>;
          }): Promise<string[]> {
            const seen: string[] = [];
            let after: string | undefined;
            for (let pageNo = 0; ; pageNo++) {
              const page = await params.sc.fetch(params.s, { after });
              if (page.length === 0) return seen;
              // A cursor that does not advance would page forever.
              expect(pageNo).toBeLessThan(10 * ROWS);
              expect(page.length).toBeLessThanOrEqual(LIMIT);
              seen.push(...page);
              after = page.at(-1)!;
              await params.afterPage?.(page, pageNo);
            }
          }

          for (const [method, sc] of Object.entries(scenarios)) {
            it(`${method} returns each surviving row exactly once while rows are resumed and added`, async () => {
              const s = await getScannerStorage();
              const initial = Array.from({ length: ROWS }, (_, i) => idOf(sc.prefix, 100 * i));
              for (const id of initial) await sc.create(s, id);
              const present = new Set(initial);
              const retiredAhead = new Set<string>();
              const addedAhead: string[] = [];
              const addedBehind: string[] = [];

              const seen = await drain({
                s,
                sc,
                afterPage: async (page, pageNo) => {
                  const cursor = page.at(-1)!;
                  // Resume the rows just returned: they leave the set.
                  for (const id of page) {
                    await sc.retire(s, id);
                    present.delete(id);
                  }
                  // Finish a row that is still ahead of the cursor.
                  const ahead = initial.find((id) => id > cursor && present.has(id));
                  if (pageNo === 1 && ahead !== undefined) {
                    await sc.retire(s, ahead);
                    present.delete(ahead);
                    retiredAhead.add(ahead);
                  }
                  // A new row just ahead of the cursor, and one behind it
                  // (only for the first pages, so the walk ends).
                  if (pageNo >= 3) return;
                  const n = Number(cursor.slice(sc.prefix.length + 1));
                  const justAhead = idOf(sc.prefix, n + 1);
                  await sc.create(s, justAhead);
                  present.add(justAhead);
                  addedAhead.push(justAhead);
                  if (n >= 100) {
                    const behind = idOf(sc.prefix, n - 50);
                    await sc.create(s, behind);
                    present.add(behind);
                    addedBehind.push(behind);
                  }
                },
              });

              expect(seen).toEqual([...new Set(seen)].sort());
              for (const id of initial) {
                if (!retiredAhead.has(id)) expect(seen).toContain(id);
              }
              for (const id of addedAhead) expect(seen).toContain(id);
              // A row added behind the cursor is for the next sweep.
              for (const id of addedBehind) expect(seen).not.toContain(id);
              // The next sweep sees exactly what is left.
              expect(await drain({ s, sc })).toEqual([...present].sort());
            });
          }
        });
      });
    }

    // -------------------------------------------------------------------
    // resetSteps (opt-in) — backs WorkflowRunner.resume
    // -------------------------------------------------------------------

    if (options.hasResetSteps) {
      describe("resetSteps", () => {
        // A workflow with three completed steps, then completed overall.
        async function seedCompleted(s: WorkflowStorage, id: string): Promise<void> {
          await s.createWorkflow({ workflowId: id, workflowName: "reset-wf", input: {} });
          for (const name of ["s1", "s2", "s3"]) {
            await s.saveStepResult({
              workflowId: id,
              stepName: name,
              result: `${name}-result`,
              durationMs: 5,
              startedAt: new Date(),
            });
          }
          await s.completeWorkflow({ workflowId: id, result: "final" });
        }

        it("advances only reset steps, retains generations on recovery and clears them on rollover", async () => {
          const s = await getStorage();
          const workflowId = "reset-generations";
          await seedCompleted(s, workflowId);
          await s.resetSteps!({ workflowId, stepNames: ["s1", "s2", "s2"] });
          await s.resetSteps!({ workflowId, stepNames: ["s2"] });
          const loaded = await s.loadWorkflow(workflowId);
          expect(loaded?.stepGenerations).toEqual({ s1: 1, s2: 2 });
          expect(loaded?.steps.s3?.result).toBe("s3-result");
          await s.startFreshRun({ workflowId, nextInput: { value: "next" } });
          const fresh = await s.loadWorkflow(workflowId);
          expect(fresh?.stepGenerations).toBeUndefined();
          expect(fresh?.input).toBe("next");
        });

        it("clears the listed steps and flips a completed workflow to running", async () => {
          const s = await getStorage();
          if (!s.resetSteps) throw new Error("factory storage lacks resetSteps");
          await seedCompleted(s, "reset-1");
          expect((await s.loadWorkflow("reset-1"))!.status).toBe("completed");

          await s.resetSteps({ workflowId: "reset-1", stepNames: ["s2", "s3"] });

          const state = (await s.loadWorkflow("reset-1"))!;
          expect(state.status).toBe("running");
          // Reset steps read back as never-run; the unlisted step is kept.
          expect(state.steps["s1"]?.result).toBe("s1-result");
          expect(state.steps["s2"]).toBeUndefined();
          expect(state.steps["s3"]).toBeUndefined();
          // Terminal fields are cleared.
          expect(state.result).toBeUndefined();
          expect(state.completedAt).toBeUndefined();
        });

        it("an empty step list is a no-op", async () => {
          const s = await getStorage();
          if (!s.resetSteps) throw new Error("factory storage lacks resetSteps");
          await seedCompleted(s, "reset-empty");
          await s.resetSteps({ workflowId: "reset-empty", stepNames: [] });
          const state = (await s.loadWorkflow("reset-empty"))!;
          expect(state.status).toBe("completed");
          expect(state.steps["s1"]?.result).toBe("s1-result");
        });

        it("leaves a non-terminal workflow's status untouched", async () => {
          const s = await getStorage();
          if (!s.resetSteps) throw new Error("factory storage lacks resetSteps");
          await s.createWorkflow({
            workflowId: "reset-running",
            workflowName: "reset-wf",
            input: {},
          });
          await s.saveStepResult({
            workflowId: "reset-running",
            stepName: "s1",
            result: "ok",
            durationMs: 5,
            startedAt: new Date(),
          });
          expect((await s.loadWorkflow("reset-running"))!.status).toBe("running");

          await s.resetSteps({ workflowId: "reset-running", stepNames: ["s1"] });

          const state = (await s.loadWorkflow("reset-running"))!;
          expect(state.status).toBe("running");
          expect(state.steps["s1"]).toBeUndefined();
        });

        it("is idempotent on step names that aren't present", async () => {
          const s = await getStorage();
          if (!s.resetSteps) throw new Error("factory storage lacks resetSteps");
          await seedCompleted(s, "reset-missing-step");
          await s.resetSteps({
            workflowId: "reset-missing-step",
            stepNames: ["s2", "never-existed"],
          });
          const state = (await s.loadWorkflow("reset-missing-step"))!;
          expect(state.steps["s2"]).toBeUndefined();
          expect(state.steps["s1"]?.result).toBe("s1-result");
        });

        it("throws when the workflow doesn't exist", async () => {
          const s = await getStorage();
          if (!s.resetSteps) throw new Error("factory storage lacks resetSteps");
          await expect(
            s.resetSteps({ workflowId: "ghost-workflow", stepNames: ["s1"] }),
          ).rejects.toThrow();
        });

        it("keeps the delivered signals: a re-run waiter sees the latest delivery", async () => {
          const s = await getStorage();
          if (!s.resetSteps) throw new Error("factory storage lacks resetSteps");
          await seedCompleted(s, "reset-signals");
          await s.deliverSignal({ workflowId: "reset-signals", signalName: "go", payload: 1 });
          await s.deliverSignal({ workflowId: "reset-signals", signalName: "go", payload: 2 });
          await s.resetSteps({ workflowId: "reset-signals", stepNames: ["s2"] });
          expect((await s.loadSignals("reset-signals")).map((x) => x.payload)).toEqual([2]);
        });
      });
    }

    // -------------------------------------------------------------------
    // JournalStore (opt-in)
    // -------------------------------------------------------------------

    if (options.hasJournal || options.hasJournaledSuspend) {
      describe("journal — JournalStore", () => {
        it("loadJournal returns empty for a non-existent (workflow, step)", async () => {
          const s = await getJournalStorage();
          expect(await s.loadJournal({ workflowId: "missing", stepName: "nope" })).toEqual([]);
        });

        it("appendEntry + loadJournal round-trips success and failure exits", async () => {
          const s = await getJournalStorage();
          await s.createWorkflow({ workflowId: "j-rt", workflowName: "test", input: {} });
          await s.appendEntry({
            workflowId: "j-rt",
            stepName: "calc",
            activityIndex: 0,
            activityName: "fetch",
            exit: { tag: "Success", value: { n: 42 } },
          });
          await s.appendEntry({
            workflowId: "j-rt",
            stepName: "calc",
            activityIndex: 1,
            activityName: "failover",
            exit: { tag: "Failure", error: "boom" },
          });

          const entries = await s.loadJournal({ workflowId: "j-rt", stepName: "calc" });
          expect(entries).toHaveLength(2);
          expect(entries[0]!.activityIndex).toBe(0);
          expect(entries[0]!.activityName).toBe("fetch");
          expect(entries[0]!.stepType ?? "activity").toBe("activity");
          expect(entries[0]!.phase ?? "completed").toBe("completed");
          expect(entries[0]!.exit).toEqual({ tag: "Success", value: { n: 42 } });
          expect(entries[1]!.exit).toEqual({ tag: "Failure", error: "boom" });
        });

        it("loadJournal returns entries ordered by activityIndex ascending", async () => {
          const s = await getJournalStorage();
          await s.createWorkflow({ workflowId: "j-ord", workflowName: "test", input: {} });
          // Insert out of order — storage must still return sorted.
          for (const idx of [2, 0, 1]) {
            await s.appendEntry({
              workflowId: "j-ord",
              stepName: "calc",
              activityIndex: idx,
              activityName: `a${idx}`,
              exit: { tag: "Success", value: idx },
            });
          }

          const entries = await s.loadJournal({ workflowId: "j-ord", stepName: "calc" });
          expect(entries.map((e) => e.activityIndex)).toEqual([0, 1, 2]);
        });

        it("appendEntry is idempotent on (workflowId, stepName, activityIndex)", async () => {
          const s = await getJournalStorage();
          await s.createWorkflow({ workflowId: "j-idem", workflowName: "test", input: {} });
          await s.appendEntry({
            workflowId: "j-idem",
            stepName: "calc",
            activityIndex: 0,
            activityName: "first",
            exit: { tag: "Success", value: "v1" },
          });
          // Second call on same PK — must not duplicate.
          await s.appendEntry({
            workflowId: "j-idem",
            stepName: "calc",
            activityIndex: 0,
            activityName: "first",
            exit: { tag: "Success", value: "v1" },
          });

          const entries = await s.loadJournal({ workflowId: "j-idem", stepName: "calc" });
          expect(entries).toHaveLength(1);
        });

        it("journal is scoped by (workflowId, stepName)", async () => {
          const s = await getJournalStorage();
          await s.createWorkflow({ workflowId: "j-scope-a", workflowName: "test", input: {} });
          await s.createWorkflow({ workflowId: "j-scope-b", workflowName: "test", input: {} });
          await s.appendEntry({
            workflowId: "j-scope-a",
            stepName: "calc",
            activityIndex: 0,
            activityName: "a",
            exit: { tag: "Success", value: "A" },
          });
          await s.appendEntry({
            workflowId: "j-scope-b",
            stepName: "calc",
            activityIndex: 0,
            activityName: "b",
            exit: { tag: "Success", value: "B" },
          });
          await s.appendEntry({
            workflowId: "j-scope-a",
            stepName: "other",
            activityIndex: 0,
            activityName: "c",
            exit: { tag: "Success", value: "C" },
          });

          expect(
            (await s.loadJournal({ workflowId: "j-scope-a", stepName: "calc" })).map((e) => e.exit),
          ).toEqual([{ tag: "Success", value: "A" }]);
          expect(
            (await s.loadJournal({ workflowId: "j-scope-b", stepName: "calc" })).map((e) => e.exit),
          ).toEqual([{ tag: "Success", value: "B" }]);
          expect(
            (await s.loadJournal({ workflowId: "j-scope-a", stepName: "other" })).map(
              (e) => e.exit,
            ),
          ).toEqual([{ tag: "Success", value: "C" }]);
        });

        it("startFreshRun clears the journal of every step", async () => {
          const s = await getJournalStorage();
          await s.createWorkflow({ workflowId: "j-fresh", workflowName: "test", input: {} });
          for (const stepName of ["calc", "other"]) {
            await s.appendEntry({
              workflowId: "j-fresh",
              stepName,
              activityIndex: 0,
              activityName: "fetch",
              exit: { tag: "Success", value: stepName },
            });
          }
          await s.completeWorkflow({ workflowId: "j-fresh", result: "done" });

          await s.startFreshRun({ workflowId: "j-fresh" });

          expect(await s.loadJournal({ workflowId: "j-fresh", stepName: "calc" })).toEqual([]);
          expect(await s.loadJournal({ workflowId: "j-fresh", stepName: "other" })).toEqual([]);
          // The new run journals from a clean slate.
          await s.appendEntry({
            workflowId: "j-fresh",
            stepName: "calc",
            activityIndex: 0,
            activityName: "fetch",
            exit: { tag: "Success", value: "run-2" },
          });
          expect(
            (await s.loadJournal({ workflowId: "j-fresh", stepName: "calc" })).map((e) => e.exit),
          ).toEqual([{ tag: "Success", value: "run-2" }]);
        });

        it("purgeCompleted removes the journal of purged runs", async () => {
          const s = await getJournalStorage();
          const before = new Date(Date.now() - 1_000);
          await s.createWorkflow({ workflowId: "j-purge", workflowName: "test", input: {} });
          await s.appendEntry({
            workflowId: "j-purge",
            stepName: "calc",
            activityIndex: 0,
            activityName: "fetch",
            exit: { tag: "Success", value: 1 },
          });
          await s.completeWorkflow({ workflowId: "j-purge", result: "done" });
          await sleep(10);
          await s.purgeCompleted({ from: before, to: new Date(), limit: 100 });
          expect(await s.loadJournal({ workflowId: "j-purge", stepName: "calc" })).toEqual([]);
        });

        it("startFreshRun leaves other workflows' journals alone", async () => {
          const s = await getJournalStorage();
          for (const id of ["j-keep-a", "j-keep-b"]) {
            await s.createWorkflow({ workflowId: id, workflowName: "test", input: {} });
            await s.appendEntry({
              workflowId: id,
              stepName: "calc",
              activityIndex: 0,
              activityName: "fetch",
              exit: { tag: "Success", value: id },
            });
          }
          await s.startFreshRun({ workflowId: "j-keep-a" });
          expect(await s.loadJournal({ workflowId: "j-keep-b", stepName: "calc" })).toHaveLength(1);
        });
      });
    }

    // -------------------------------------------------------------------
    // JournalStore pending entries (opt-in)
    // -------------------------------------------------------------------

    if (options.hasJournaledSuspend) {
      describe("journal — pending entries", () => {
        it("appendPendingEntry writes a pending sleep with wakeAt", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-sleep", workflowName: "test", input: {} });
          const wakeAt = new Date(Date.now() + 60_000);
          await s.appendPendingEntry({
            workflowId: "j-sleep",
            stepName: "wait",
            activityIndex: 0,
            activityName: "nap",
            stepType: "sleep",
            wakeAt,
          });

          const entries = await s.loadJournal({ workflowId: "j-sleep", stepName: "wait" });
          expect(entries).toHaveLength(1);
          const e = entries[0]!;
          expect(e.stepType).toBe("sleep");
          expect(e.phase).toBe("pending");
          expect(e.exit).toBeUndefined();
          expect(e.wakeAt?.getTime()).toBe(wakeAt.getTime());
        });

        it("completePendingEntry transitions a pending entry to completed", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-cp", workflowName: "test", input: {} });
          await s.appendPendingEntry({
            workflowId: "j-cp",
            stepName: "sig",
            activityIndex: 0,
            activityName: "approval",
            stepType: "signal",
          });

          await s.completePendingEntry({
            workflowId: "j-cp",
            stepName: "sig",
            activityIndex: 0,
            exit: { tag: "Success", value: { approved: true } },
          });

          const entries = await s.loadJournal({ workflowId: "j-cp", stepName: "sig" });
          expect(entries).toHaveLength(1);
          expect(entries[0]!.phase).toBe("completed");
          expect(entries[0]!.exit).toEqual({ tag: "Success", value: { approved: true } });
        });

        it("completePendingEntry is a no-op on an already-completed entry", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-cp2", workflowName: "test", input: {} });
          await s.appendPendingEntry({
            workflowId: "j-cp2",
            stepName: "sig",
            activityIndex: 0,
            activityName: "approval",
            stepType: "signal",
          });
          await s.completePendingEntry({
            workflowId: "j-cp2",
            stepName: "sig",
            activityIndex: 0,
            exit: { tag: "Success", value: "first" },
          });
          // Second delivery must not overwrite.
          await s.completePendingEntry({
            workflowId: "j-cp2",
            stepName: "sig",
            activityIndex: 0,
            exit: { tag: "Success", value: "second" },
          });

          const entries = await s.loadJournal({ workflowId: "j-cp2", stepName: "sig" });
          expect(entries[0]!.exit).toEqual({ tag: "Success", value: "first" });
        });

        it("appendPendingEntry is idempotent on (workflowId, stepName, activityIndex)", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-pidem", workflowName: "test", input: {} });
          const wakeAt = new Date(Date.now() + 60_000);
          await s.appendPendingEntry({
            workflowId: "j-pidem",
            stepName: "wait",
            activityIndex: 0,
            activityName: "nap",
            stepType: "sleep",
            wakeAt,
          });
          await s.appendPendingEntry({
            workflowId: "j-pidem",
            stepName: "wait",
            activityIndex: 0,
            activityName: "nap",
            stepType: "sleep",
            wakeAt,
          });

          expect(await s.loadJournal({ workflowId: "j-pidem", stepName: "wait" })).toHaveLength(1);
        });

        it("findDueSleeps returns pending sleep entries whose wakeAt <= now", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-due-1", workflowName: "test", input: {} });
          await s.createWorkflow({ workflowId: "j-due-2", workflowName: "test", input: {} });

          const past = new Date(Date.now() - 60_000);
          const future = new Date(Date.now() + 60_000);

          await s.appendPendingEntry({
            workflowId: "j-due-1",
            stepName: "wait",
            activityIndex: 0,
            activityName: "nap",
            stepType: "sleep",
            wakeAt: past,
          });
          await s.appendPendingEntry({
            workflowId: "j-due-2",
            stepName: "wait",
            activityIndex: 0,
            activityName: "nap",
            stepType: "sleep",
            wakeAt: future,
          });

          const due = await s.findDueSleeps({ now: new Date(), limit: 10 });
          const ids = due.map((d) => d.workflowId);
          expect(ids).toContain("j-due-1");
          expect(ids).not.toContain("j-due-2");
        });

        it("findDueSleeps ignores completed entries and respects limit", async () => {
          const s = await getSuspendStorage();
          const past = new Date(Date.now() - 60_000);

          for (const wid of ["j-lim-1", "j-lim-2", "j-lim-3"]) {
            await s.createWorkflow({ workflowId: wid, workflowName: "test", input: {} });
            await s.appendPendingEntry({
              workflowId: wid,
              stepName: "wait",
              activityIndex: 0,
              activityName: "nap",
              stepType: "sleep",
              wakeAt: past,
            });
          }
          // Mark one as completed — must not appear in due set.
          await s.completePendingEntry({
            workflowId: "j-lim-2",
            stepName: "wait",
            activityIndex: 0,
            exit: { tag: "Success", value: "woken" },
          });

          const due = await s.findDueSleeps({ now: new Date(), limit: 10 });
          const ids = due.map((d) => d.workflowId);
          expect(ids).toContain("j-lim-1");
          expect(ids).toContain("j-lim-3");
          expect(ids).not.toContain("j-lim-2");

          const capped = await s.findDueSleeps({ now: new Date(), limit: 1 });
          expect(capped).toHaveLength(1);
        });

        it("findPendingSignal returns pending signal by name, null otherwise", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-sig", workflowName: "test", input: {} });
          await s.appendPendingEntry({
            workflowId: "j-sig",
            stepName: "wait",
            activityIndex: 0,
            activityName: "approval",
            stepType: "signal",
          });

          const hit = await s.findPendingSignal({
            workflowId: "j-sig",
            stepName: "wait",
            signalName: "approval",
          });
          expect(hit).not.toBeNull();
          expect(hit!.activityName).toBe("approval");
          expect(hit!.stepType).toBe("signal");
          expect(hit!.phase).toBe("pending");

          const miss = await s.findPendingSignal({
            workflowId: "j-sig",
            stepName: "wait",
            signalName: "cancel",
          });
          expect(miss).toBeNull();
        });

        it("findPendingSignal returns null once the signal is completed", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-sigc", workflowName: "test", input: {} });
          await s.appendPendingEntry({
            workflowId: "j-sigc",
            stepName: "wait",
            activityIndex: 0,
            activityName: "approval",
            stepType: "signal",
          });
          await s.completePendingEntry({
            workflowId: "j-sigc",
            stepName: "wait",
            activityIndex: 0,
            exit: { tag: "Success", value: { approved: true } },
          });

          const hit = await s.findPendingSignal({
            workflowId: "j-sigc",
            stepName: "wait",
            signalName: "approval",
          });
          expect(hit).toBeNull();
        });

        it("completePendingEntry reports the winner, and the winner's exit to the loser", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-win", workflowName: "test", input: {} });
          await s.appendPendingEntry({
            workflowId: "j-win",
            stepName: "sig",
            activityIndex: 0,
            branchPath: "/1.0",
            activityName: "approval",
            stepType: "signal",
          });
          const delivered = { tag: "Success", value: { $signal: "delivered", value: 1 } } as const;
          const timedOut = { tag: "Success", value: { $signal: "timeout" } } as const;

          const first = await s.completePendingEntry({
            workflowId: "j-win",
            stepName: "sig",
            activityIndex: 0,
            branchPath: "/1.0",
            exit: delivered,
          });
          expect(first).toEqual({ completed: true, exit: delivered });

          const second = await s.completePendingEntry({
            workflowId: "j-win",
            stepName: "sig",
            activityIndex: 0,
            branchPath: "/1.0",
            exit: timedOut,
          });
          expect(second).toEqual({ completed: false, exit: delivered });
          expect((await s.loadJournal({ workflowId: "j-win", stepName: "sig" }))[0]!.exit).toEqual(
            delivered,
          );
        });

        it("a pending signal keeps its timeout deadline (wakeAt) and stays out of due sleeps", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-sig-wake", workflowName: "test", input: {} });
          const wakeAt = new Date(Date.now() - 60_000);
          await s.appendPendingEntry({
            workflowId: "j-sig-wake",
            stepName: "wait",
            activityIndex: 0,
            activityName: "approval",
            stepType: "signal",
            wakeAt,
          });
          const [entry] = await s.loadJournal({ workflowId: "j-sig-wake", stepName: "wait" });
          expect(entry!.wakeAt?.getTime()).toBe(wakeAt.getTime());
          const due = await s.findDueSleeps({ now: new Date(), limit: 1000 });
          expect(due.map((d) => d.workflowId)).not.toContain("j-sig-wake");
        });

        it("completePendingEntry on a missing entry completes nothing and reports no exit", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-miss", workflowName: "test", input: {} });
          const result = await s.completePendingEntry({
            workflowId: "j-miss",
            stepName: "sig",
            activityIndex: 3,
            exit: { tag: "Success", value: 1 },
          });
          expect(result).toEqual({ completed: false, exit: undefined });
          expect(await s.loadJournal({ workflowId: "j-miss", stepName: "sig" })).toEqual([]);
        });

        it("concurrent completePendingEntry calls have exactly one winner", async () => {
          const s = await getSuspendStorage();
          const peer = (await getPeer(s)) as WorkflowStorage & JournalStore;
          await s.createWorkflow({ workflowId: "j-race", workflowName: "test", input: {} });
          for (let round = 0; round < 5; round++) {
            await s.appendPendingEntry({
              workflowId: "j-race",
              stepName: "sig",
              activityIndex: round,
              activityName: `go-${round}`,
              stepType: "signal",
              wakeAt: new Date(Date.now() - 1_000),
            });
            const exits = Array.from({ length: 6 }, (_, i) => ({
              tag: "Success" as const,
              value: { $signal: "delivered", value: `writer-${i}` },
            }));
            const results = await Promise.all(
              exits.map((exit, i) =>
                (i % 2 === 0 ? s : peer).completePendingEntry({
                  workflowId: "j-race",
                  stepName: "sig",
                  activityIndex: round,
                  exit,
                }),
              ),
            );
            const winners = results.filter((r) => r.completed);
            expect(winners).toHaveLength(1);
            const stored = (await s.loadJournal({ workflowId: "j-race", stepName: "sig" })).find(
              (e) => e.activityIndex === round,
            )!;
            expect(stored.exit).toEqual(winners[0]!.exit!);
            for (const r of results) expect(r.exit).toEqual(stored.exit!);
          }
        });

        it("failure exits round-trip with tag, name and fields", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-fail", workflowName: "test", input: {} });
          const tagged = {
            tag: "Failure",
            error: "card declined",
            errorTag: "TerminalError",
            errorData: { code: "E42", attempts: 3, nested: { ok: false } },
          } as const;
          const named = { tag: "Failure", error: "bad input", errorName: "TypeError" } as const;
          for (const [i, exit] of [tagged, named].entries()) {
            await s.appendPendingEntry({
              workflowId: "j-fail",
              stepName: "body",
              activityIndex: i,
              activityName: `a${i}`,
              stepType: "activity",
            });
            await s.completePendingEntry({
              workflowId: "j-fail",
              stepName: "body",
              activityIndex: i,
              exit,
            });
          }
          await s.appendEntry({
            workflowId: "j-fail",
            stepName: "body",
            activityIndex: 2,
            activityName: "single-phase",
            exit: tagged,
          });
          const entries = await s.loadJournal({ workflowId: "j-fail", stepName: "body" });
          expect(entries.map((e) => e.exit)).toEqual([tagged, named, tagged]);
        });

        it("accepts a pending entry for every journal step type", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-types", workflowName: "test", input: {} });
          for (const [i, stepType] of JOURNAL_STEP_TYPES.entries()) {
            await s.appendPendingEntry({
              workflowId: "j-types",
              stepName: "body",
              activityIndex: i,
              activityName: `entry-${stepType}`,
              stepType,
              ...(stepType === "sleep" && { wakeAt: new Date(Date.now() + 60_000) }),
            });
          }
          const entries = await s.loadJournal({ workflowId: "j-types", stepName: "body" });
          expect(entries.map((e) => e.stepType)).toEqual([...JOURNAL_STEP_TYPES]);
          expect(entries.every((e) => e.phase === "pending")).toBe(true);
        });

        it("startFreshRun drops pending sleeps and signals of the old run", async () => {
          const s = await getSuspendStorage();
          await s.createWorkflow({ workflowId: "j-fresh-p", workflowName: "test", input: {} });
          await s.appendPendingEntry({
            workflowId: "j-fresh-p",
            stepName: "wait",
            activityIndex: 0,
            activityName: "nap",
            stepType: "sleep",
            wakeAt: new Date(Date.now() - 60_000),
          });
          await s.appendPendingEntry({
            workflowId: "j-fresh-p",
            stepName: "wait",
            activityIndex: 1,
            activityName: "approval",
            stepType: "signal",
          });

          await s.startFreshRun({ workflowId: "j-fresh-p" });

          const due = await s.findDueSleeps({ now: new Date(), limit: 100 });
          expect(due.map((d) => d.workflowId)).not.toContain("j-fresh-p");
          expect(
            await s.findPendingSignal({
              workflowId: "j-fresh-p",
              stepName: "wait",
              signalName: "approval",
            }),
          ).toBeNull();
          expect(await s.loadJournal({ workflowId: "j-fresh-p", stepName: "wait" })).toEqual([]);
        });
      });
    }

    if (options.hasJournaledSuspend) {
      describe("workflow updates over the journal and signals", () => {
        it("applies, journals, answers and replays an update, idempotently by update id", async () => {
          const s = await getSuspendStorage();
          const workflowId = "upd-e2e";
          await s.createWorkflow({ workflowId, workflowName: "upd", input: {} });
          const seen: number[] = [];
          const body = function* (ctx: JournaledContext<unknown, unknown>) {
            let total = 0;
            ctx.setUpdateHandler("add", (args) => {
              const { n } = args as { n: number };
              seen.push(n);
              total += n;
              return { total };
            });
            yield* ctx.signal<string>("go");
            return total;
          };
          const drive = () =>
            runJournaledStep<unknown, unknown, number>({
              input: {},
              prev: {},
              workflowId,
              stepName: "main",
              storage: s,
              workflowStorage: s,
              body: body as never,
            });
          await expect(drive()).rejects.toMatchObject({ _tag: "WorkflowSuspendedError" });

          await submitUpdate({
            storage: s,
            workflowId,
            update: "add",
            args: { n: 2 },
            updateId: "a",
          });
          await submitUpdate({
            storage: s,
            workflowId,
            update: "add",
            args: { n: 3 },
            updateId: "b",
          });
          await submitUpdate({
            storage: s,
            workflowId,
            update: "add",
            args: { n: 3 },
            updateId: "b",
          });
          await expect(drive()).rejects.toMatchObject({ _tag: "WorkflowSuspendedError" });
          expect(await awaitUpdate({ storage: s, workflowId, updateId: "a" })).toEqual({
            total: 2,
          });
          expect(await awaitUpdate({ storage: s, workflowId, updateId: "b" })).toEqual({
            total: 5,
          });
          expect(seen).toEqual([2, 3]);

          // Replay past the wait re-runs the handlers (state rebuilt), not the journal.
          await s.completePendingEntry({
            workflowId,
            stepName: "main",
            activityIndex: 0,
            branchPath: "",
            exit: { tag: "Success", value: { $signal: "delivered", value: "x" } },
          });
          seen.length = 0;
          expect(await drive()).toBe(5);
          expect(seen).toEqual([2, 3]);
          const names = (await s.loadJournal({ workflowId, stepName: "main" })).map(
            (e) => e.activityName,
          );
          expect(names).toEqual(["go", "workflow.update:a", "workflow.update:b"]);
        });
      });
    }

    if (options.hasJournaledSuspend) {
      describe("journal — discardJournalEntries", () => {
        async function getDiscardStorage() {
          const s = await getSuspendStorage();
          const discard = s.discardJournalEntries;
          return {
            s,
            discard: (p: Parameters<typeof discard>[0]) => discard.call(s, p),
          };
        }

        it("deletes exactly the listed slots, branch paths included", async () => {
          const { s, discard } = await getDiscardStorage();
          await s.createWorkflow({ workflowId: "j-disc", workflowName: "test", input: {} });
          const slots = [
            { activityIndex: 0, branchPath: "" },
            { activityIndex: 1, branchPath: "/0.0" },
            { activityIndex: 1, branchPath: "/1.0" },
            { activityIndex: 2, branchPath: "" },
          ];
          for (const slot of slots) {
            await s.appendPendingEntry({
              workflowId: "j-disc",
              stepName: "body",
              ...slot,
              activityName: `a${slot.activityIndex}${slot.branchPath}`,
              stepType: "activity",
            });
            await s.completePendingEntry({
              workflowId: "j-disc",
              stepName: "body",
              ...slot,
              exit: { tag: "Failure", error: "boom" },
            });
          }
          await s.appendEntry({
            workflowId: "j-disc",
            stepName: "other",
            activityIndex: 0,
            activityName: "kept",
            exit: { tag: "Success", value: 1 },
          });

          await discard({
            workflowId: "j-disc",
            stepName: "body",
            slots: [
              { activityIndex: 1, branchPath: "/1.0" },
              { activityIndex: 2, branchPath: "" },
              { activityIndex: 9, branchPath: "" },
            ],
          });

          const left = (await s.loadJournal({ workflowId: "j-disc", stepName: "body" })).map(
            (e) => `${e.activityIndex}|${e.branchPath}`,
          );
          expect(left).toEqual(["0|", "1|/0.0"]);
          expect(await s.loadJournal({ workflowId: "j-disc", stepName: "other" })).toHaveLength(1);
        });

        it("a discarded slot can be recorded again", async () => {
          const { s, discard } = await getDiscardStorage();
          await s.createWorkflow({ workflowId: "j-disc2", workflowName: "test", input: {} });
          const slot = { activityIndex: 0, branchPath: "" };
          await s.appendPendingEntry({
            workflowId: "j-disc2",
            stepName: "body",
            ...slot,
            activityName: "pay",
            stepType: "activity",
          });
          await s.completePendingEntry({
            workflowId: "j-disc2",
            stepName: "body",
            ...slot,
            exit: { tag: "Failure", error: "declined" },
          });
          await discard({ workflowId: "j-disc2", stepName: "body", slots: [slot] });

          await s.appendPendingEntry({
            workflowId: "j-disc2",
            stepName: "body",
            ...slot,
            activityName: "pay",
            stepType: "activity",
          });
          const result = await s.completePendingEntry({
            workflowId: "j-disc2",
            stepName: "body",
            ...slot,
            exit: { tag: "Success", value: "paid" },
          });
          expect(result.completed).toBe(true);
          const entries = await s.loadJournal({ workflowId: "j-disc2", stepName: "body" });
          expect(entries).toHaveLength(1);
          expect(entries[0]!.exit).toEqual({ tag: "Success", value: "paid" });
        });

        it("drops discarded pending sleeps and signals from the lookups", async () => {
          const { s, discard } = await getDiscardStorage();
          await s.createWorkflow({ workflowId: "j-disc3", workflowName: "test", input: {} });
          await s.appendPendingEntry({
            workflowId: "j-disc3",
            stepName: "wait",
            activityIndex: 0,
            activityName: "sleep",
            stepType: "sleep",
            wakeAt: new Date(Date.now() - 60_000),
          });
          await s.appendPendingEntry({
            workflowId: "j-disc3",
            stepName: "wait",
            activityIndex: 1,
            activityName: "approval",
            stepType: "signal",
          });
          await discard({
            workflowId: "j-disc3",
            stepName: "wait",
            slots: [
              { activityIndex: 0, branchPath: "" },
              { activityIndex: 1, branchPath: "" },
            ],
          });

          const due = await s.findDueSleeps({ now: new Date(), limit: 1000 });
          expect(due.map((d) => d.workflowId)).not.toContain("j-disc3");
          expect(
            await s.findPendingSignal({
              workflowId: "j-disc3",
              stepName: "wait",
              signalName: "approval",
            }),
          ).toBeNull();
          expect(await s.loadJournal({ workflowId: "j-disc3", stepName: "wait" })).toEqual([]);
        });
      });
    }
  });
}
