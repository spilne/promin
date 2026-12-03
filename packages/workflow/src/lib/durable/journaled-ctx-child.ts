// ---------------------------------------------------------------------------
// ctx.child — run another workflow inline as a journaled outcome. The
// child's result (or failure) is recorded like an activity's; a child that
// suspends parks this step until the child wakes or ends (`child-wake.ts`).
// ---------------------------------------------------------------------------

import type { JournalExit } from "./activity-journal.ts";
import { suspendOnChild } from "./child-wake.ts";
import type { Workflow } from "./durable-pipeline.ts";
import { WorkflowSuspendedError } from "./durable-pipeline-error.ts";
import { errorTag, rehydrateFailure } from "./journal-exit.ts";
import { journaledBodyScope } from "./journaled-body-scope.ts";
import { isTerminalWorkflowStatus } from "./workflow-state.ts";
import type {
  ActivityYield,
  JournaledContext,
  JournaledCtxEnv,
  LazyChildWorkflow,
} from "./journaled-context.ts";

/** How long a parent waits before loading a lazy child again after a transient error. */
export const CHILD_LOAD_RETRY_MS = 5_000;

/** A transient `LazyChildWorkflow.load` failure, kept out of the journal. */
class ChildLoadDeferred extends Error {
  constructor(override readonly cause: unknown) {
    super(describe(cause));
  }
}

function describe(err: unknown): string {
  return err instanceof Error ? err.message : String(err);
}

/** Build `ctx.child` for one body run. */
export function makeChild(env: JournaledCtxEnv): JournaledContext<unknown, unknown>["child"] {
  const { workflowId, stepName, cursor, workflowStorage, guard, stepCodec, runChild, clock } = env;

  /**
   * The child workflow suspended. Suspend this step too, as a wait that
   * ends with the child (see `suspendOnChild`): the sleep scanner re-drives
   * the parent at the child's earliest wake time, and the child's runner
   * wakes it when the child run ends. Either way the parent's `ctx.child`
   * then resumes the child or reads its outcome.
   */
  async function suspendForChild(params: {
    childWorkflowId: string;
    childError: unknown;
    retryAt?: Date | undefined;
    detail?: string;
  }): Promise<WorkflowSuspendedError> {
    const { childWorkflowId, childError } = params;
    if (workflowStorage) {
      return suspendOnChild({
        storage: workflowStorage,
        workflowId,
        stepName,
        childWorkflowId,
        childError,
        guard,
        ...(params.retryAt && { retryAt: params.retryAt }),
        ...(params.detail && { detail: params.detail }),
      });
    }
    const reason = (childError as { reason?: unknown }).reason === "sleep" ? "sleep" : "signal";
    return new WorkflowSuspendedError({
      workflowId,
      stepName,
      reason,
      message: `waiting for child workflow "${childWorkflowId}"`,
    });
  }

  return function* child<Output>(
    workflow: Workflow<unknown, Output> | LazyChildWorkflow<Output>,
    options?: { readonly input?: unknown; readonly workflowId?: string; readonly wakeBy?: Date },
  ): Generator<ActivityYield, Output, Output> {
    const wakeBy = options?.wakeBy;
    /** The earlier of `at` and the caller's `wakeBy`. */
    const wakeNoLaterThan = (at?: Date): Date | undefined =>
      wakeBy === undefined || (at !== undefined && at.getTime() < wakeBy.getTime()) ? at : wakeBy;
    const slot = cursor.allocateSlot();
    const { activityIndex, branchPath } = slot;
    // Inside a parallel branch the default id also carries the branch path
    // ("/" mapped to "~" so the id stays URL-safe); top-level ids keep the
    // `${workflowId}.${stepName}.${activityIndex}` shape.
    const childWorkflowId =
      options?.workflowId ??
      `${workflowId}.${stepName}.${activityIndex}${branchPath.replaceAll("/", "~")}`;
    const childInput = options?.input;
    const activityName = workflow.name;
    /**
     * The child's definition. A lazy child whose definition is gone for
     * good (`ChildWorkflowGoneError`) fails as the child's outcome, and a
     * run of it left in flight is cancelled with its descendants, so no
     * orphan keeps waiting for a driver that will never come. Any other
     * load error is transient: it is not journaled, and this step parks on
     * the child until `CHILD_LOAD_RETRY_MS` later, when the next run of the
     * parent loads it again and re-attaches.
     */
    const definition = async (): Promise<Workflow<unknown, Output>> => {
      if (!("load" in workflow)) return workflow;
      try {
        return await workflow.load();
      } catch (err) {
        if (errorTag(err) !== "ChildWorkflowGoneError") throw new ChildLoadDeferred(err);
        if (workflowStorage) {
          const orphan = await workflowStorage.loadWorkflow(childWorkflowId);
          if (orphan && !isTerminalWorkflowStatus(orphan.status)) {
            await workflowStorage.cancelWorkflow({ workflowId: childWorkflowId, cascade: true });
          }
        }
        throw err;
      }
    };

    /** Value of a completed exit: a failure rethrows, a success decodes. */
    const settle = (exit: JournalExit): Output => {
      if (exit.tag === "Failure") throw rehydrateFailure(exit);
      return stepCodec.decode(exit.value) as Output;
    };

    const promise = (async (): Promise<Output> => {
      const recorded = cursor.expectRecorded({ slot, kind: "child", name: activityName });
      if (recorded) {
        // Replay — return cached result without re-running the child.
        const phase = recorded.phase ?? "completed";
        if (phase === "completed") {
          if (!recorded.exit) {
            throw new Error(
              `journal entry ${activityIndex} for step "${stepName}" (child: ${activityName}) is completed but has no exit`,
            );
          }
          return settle(recorded.exit);
        }
        // Pending row — previous worker started the child but didn't record
        // the result. Re-running is safe: the child workflow has its own
        // storage row and idempotency, so calling runChild again just resumes
        // it from where it left off.
      }

      if (!runChild) {
        throw new Error(
          `ctx.child("${activityName}"): requires a \`runChild\` callback to be provided ` +
            `to runJournaledStep. When using WorkflowRunner, this is wired automatically. ` +
            `If you are calling runJournaledStep directly from tests, pass a stub runChild.`,
        );
      }

      const outcome = await cursor.recordOutcome({
        slot,
        kind: "child",
        name: activityName,
        run: async () =>
          (await journaledBodyScope.exit(async () =>
            runChild({
              workflow: (await definition()) as Workflow<unknown, unknown>,
              workflowId: childWorkflowId,
              input: childInput,
            }),
          )) as Output,
        encode: (result) => stepCodec.encode(result),
        passThrough: async (err) => {
          if (err instanceof ChildLoadDeferred) {
            // Not an outcome: the entry stays pending and the parent parks
            // until the retry time (or until the child ends).
            if (!workflowStorage) throw err.cause;
            throw await suspendForChild({
              childWorkflowId,
              childError: { reason: "sleep" },
              retryAt: wakeNoLaterThan(new Date(clock.currentTimeMs() + CHILD_LOAD_RETRY_MS)),
              detail: `its definition could not be loaded (${describe(err.cause)}); retrying`,
            });
          }
          const tag = errorTag(err);
          if (tag === "WorkflowSuspendedError") {
            // The child is parked on a sleep or signal: not an outcome. The
            // entry stays pending, so the parent's next run calls runChild
            // again, which resumes the child.
            throw await suspendForChild({
              childWorkflowId,
              childError: err,
              retryAt: wakeNoLaterThan(),
            });
          }
          // Another driver holds the child (a wake-up resumed it on its
          // own): park on it like on a suspended child — its end wakes
          // this run. Nothing happened that the journal should remember.
          if (tag === "WorkflowLockError") {
            throw await suspendForChild({
              childWorkflowId,
              childError: err,
              retryAt: wakeNoLaterThan(),
            });
          }
          if (tag === "FenceTokenMismatchError") throw err;
        },
      });
      if (outcome.kind === "failed") throw outcome.error;
      return settle(outcome.exit);
    })();

    return yield { _tag: "Activity", name: activityName, promise };
  };
}
