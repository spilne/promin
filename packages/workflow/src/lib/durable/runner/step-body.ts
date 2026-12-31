// ---------------------------------------------------------------------------
// Step body — runs one step's body under its policies and settles it into a
// `StepBodyOutcome`: completed, failed, suspended or continue-as-new. Shared
// by the inline wave and `InProcessStepExecutor`, so both number attempts,
// report failed retry attempts and classify control flow the same way.
// ---------------------------------------------------------------------------

import type { Eff, Throws } from "@spilne/perfect-core";
import type { TaggedError } from "../../shared/tagged-error.ts";
import { runEffSafe } from "../../shared/eff.ts";
import type { WallClock } from "../../shared/wall-clock.ts";
import type { StepDefinition } from "../durable-pipeline.ts";
import { createAttemptSignal } from "../step-signal.ts";
import { applyStepPolicies } from "./step-policies.ts";

/** One attempt of a step body that failed with a typed error. */
export interface StepAttemptFailure {
  readonly attempt: number;
  readonly error: string;
  /** `_tag` of the attempt's error, when it had one (a trace attribute; not stored). */
  readonly errorTag?: string;
  readonly startedAt: Date;
  readonly durationMs: number;
  /** Who ran the attempt, when not the runner itself (a worker id). */
  readonly executorId?: string;
}

/** How a step body settled. `result` is codec-encoded. */
export type StepBodyOutcome =
  | {
      readonly kind: "completed";
      readonly result: unknown;
      readonly metadata?: Record<string, unknown>;
      /** Attempt number of the last invocation. */
      readonly attempt: number;
      /** Attempts that failed with a typed error, oldest first. */
      readonly failedAttempts: readonly StepAttemptFailure[];
    }
  | {
      readonly kind: "failed";
      /** The original error: a typed failure or a defect. */
      readonly error: unknown;
      readonly metadata?: Record<string, unknown>;
      readonly attempt: number;
      readonly failedAttempts: readonly StepAttemptFailure[];
    }
  | { readonly kind: "suspended"; readonly error: unknown; readonly attempt: number }
  | { readonly kind: "continue-as-new"; readonly error: unknown; readonly attempt: number };

const SUSPENDED_TAG = "WorkflowSuspendedError";
const CONTINUE_AS_NEW_TAG = "WorkflowContinueAsNewError";

/** True for the errors that carry control flow rather than a failure. */
export function isControlFlowError(error: unknown): boolean {
  const tag = (error as { _tag?: unknown } | null | undefined)?._tag;
  return tag === SUSPENDED_TAG || tag === CONTINUE_AS_NEW_TAG;
}

/** The message of an error, or its string form. */
export function errorMessage(error: unknown): string {
  return error instanceof globalThis.Error ? error.message : String(error);
}

/**
 * The `_tag` to store with a failure: a `StepError`'s reported `errorTag`
 * (the tag of the error the executor could not ship), otherwise the
 * error's own `_tag`. `undefined` for an untagged error (a defect).
 */
export function errorTagOf(error: unknown): string | undefined {
  if (typeof error !== "object" || error === null) return undefined;
  const { _tag, errorTag } = error as { readonly _tag?: unknown; readonly errorTag?: unknown };
  if (_tag === "StepError" && typeof errorTag === "string") return errorTag;
  return typeof _tag === "string" ? _tag : undefined;
}

/**
 * Run `stepDef`'s body under its timeout, retry and `onFailure` policies.
 * Attempts are numbered from `firstAttempt`, one per invocation. Every
 * attempt that fails with a typed error (other than suspension or
 * continue-as-new) is reported in `failedAttempts`, including a last
 * attempt that `onFailure` then absorbed. Defects (a rejected
 * step Promise, a synchronous throw) settle as `failed` too.
 */
export async function runStepBody(params: {
  readonly stepDef: StepDefinition;
  readonly workflowId: string;
  readonly clock: WallClock;
  readonly firstAttempt: number;
  readonly retrySignal?: AbortSignal;
  /** The run-level abort signal each attempt's own signal is linked to. */
  readonly signal?: AbortSignal;
  /** Called as each attempt begins (tracing). */
  readonly onAttemptStart?: (attempt: {
    readonly attempt: number;
    readonly startedAt: Date;
  }) => void;
  /**
   * Called when attempt `attempt` failed and a retry is scheduled, before the
   * backoff wait: `at` is when the next attempt starts.
   */
  readonly onRetryScheduled?: (retry: { readonly attempt: number; readonly at: Date }) => void;
  /** Invoke the step's `execute` for one attempt. */
  readonly execute: (attempt: {
    readonly attempt: number;
    readonly metadataRef: { current?: Record<string, unknown> };
    /** This attempt's signal: aborts on timeout, on the attempt's failure, or with the run-level signal. */
    readonly signal: AbortSignal;
  }) => Eff<unknown, Throws<TaggedError>>;
}): Promise<StepBodyOutcome> {
  const { stepDef, clock } = params;
  // Shared audit-metadata slot. `.match()` fills it at selector time, so it
  // is set even when the chosen branch then fails. One per step, not per
  // attempt: a retry overwrites it.
  const metadataRef: { current?: Record<string, unknown> } = { current: undefined };
  const failedAttempts: StepAttemptFailure[] = [];
  let attempt = params.firstAttempt - 1;
  let attemptStartedAt = clock.now();
  let current = createAttemptSignal(params.signal);

  const raw = applyStepPolicies({
    stepDef,
    workflowId: params.workflowId,
    clock,
    ...(params.retrySignal && { retrySignal: params.retrySignal }),
    invoke: () => {
      params.retrySignal?.throwIfAborted();
      attempt++;
      attemptStartedAt = clock.now();
      current = createAttemptSignal(params.signal);
      params.onAttemptStart?.({ attempt, startedAt: attemptStartedAt });
      return params.execute({ attempt, metadataRef, signal: current.signal });
    },
    onTimeout: (error) => current.abort(error),
    ...(params.onRetryScheduled !== undefined && {
      onRetryScheduled: ({ at }: { at: Date }) => params.onRetryScheduled!({ attempt, at }),
    }),
    onAttemptFailed: (error) => {
      // A failed attempt's leftover work must not overlap its retry.
      current.abort(error);
      if (isControlFlowError(error)) return;
      const tag = errorTagOf(error);
      failedAttempts.push({
        attempt,
        error: errorMessage(error),
        ...(tag !== undefined && { errorTag: tag }),
        startedAt: attemptStartedAt,
        durationMs: clock.currentTimeMs() - attemptStartedAt.getTime(),
      });
    },
  });

  const { data, error } = await runEffSafe(
    raw.map((result) => stepDef.codec.encode(result)),
    { catchDefects: true },
  );
  // A fallback belongs to the failed attempt. A genuine success can still be checkpointed.
  if (error !== null || failedAttempts.at(-1)?.attempt === attempt) {
    params.retrySignal?.throwIfAborted();
  }
  // `invoke` always runs at least once; the floor only guards the type.
  const lastAttempt = Math.max(attempt, params.firstAttempt);

  if (error === null) {
    return {
      kind: "completed",
      result: data,
      metadata: metadataRef.current,
      attempt: lastAttempt,
      failedAttempts,
    };
  }
  const tag = (error as { _tag?: unknown } | null | undefined)?._tag;
  if (tag === SUSPENDED_TAG) return { kind: "suspended", error, attempt: lastAttempt };
  if (tag === CONTINUE_AS_NEW_TAG) {
    return { kind: "continue-as-new", error, attempt: lastAttempt };
  }
  return {
    kind: "failed",
    error,
    metadata: metadataRef.current,
    attempt: lastAttempt,
    failedAttempts,
  };
}
