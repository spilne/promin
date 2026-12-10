// ---------------------------------------------------------------------------
// checkpointWrite — one durable write the run depends on (a step row, a
// journal row, a suspension), retried, and classified as a `CheckpointError`
// when it still fails: never as a failure of the user's code. The runner
// abandons a run on a `CheckpointError` (no compensation runs) and a later
// recovery resumes it from what storage holds.
// ---------------------------------------------------------------------------

import { retryAsync, type RetryPolicy } from "../shared/retry-policy.ts";
import type { WallClock } from "../shared/wall-clock.ts";
import { CheckpointError } from "./durable-pipeline-error.ts";
import { isControlFlowExit } from "./step-policy.ts";

/**
 * Retry policy for a durable write the run depends on: 3 retries, 250ms
 * base backoff (250, 500, 1000ms) on the run's clock. A fence rejection is
 * never retried: the lock moved on, and retrying cannot win it back.
 */
export const CHECKPOINT_RETRY_POLICY: RetryPolicy<unknown> = {
  maxRetries: 3,
  baseDelayMs: 250,
  when: (error) => !isControlFlowExit(error),
};

/**
 * Run one durable write under `CHECKPOINT_RETRY_POLICY` and return what it
 * returned. A write that still fails rejects with `CheckpointError` (the
 * storage error as `cause`); a fence rejection or other control-flow exit
 * rejects as itself.
 */
export async function checkpointWrite<T = void>(params: {
  readonly clock: WallClock;
  readonly workflowId: string;
  /** The storage call, for the error (`saveStepResult`, `completeWorkflow`, ...). */
  readonly operation: string;
  readonly stepName?: string;
  readonly write: () => Promise<T>;
}): Promise<T> {
  const { workflowId, operation, stepName } = params;
  try {
    return await retryAsync({
      policy: CHECKPOINT_RETRY_POLICY,
      clock: params.clock,
      run: params.write,
    });
  } catch (error) {
    if (isControlFlowExit(error)) throw error;
    const subject = stepName !== undefined ? ` for step "${stepName}"` : "";
    throw new CheckpointError({
      workflowId,
      operation,
      ...(stepName !== undefined && { stepName }),
      message:
        `Workflow "${workflowId}": ${operation}${subject} failed after ` +
        `${CHECKPOINT_RETRY_POLICY.maxRetries} retries: ${
          error instanceof Error ? error.message : String(error)
        }`,
      cause: error,
    });
  }
}
