import type { ActivityYield } from "@promin/workflow";

import {
  addUsage,
  budgetAsUsage,
  EMPTY_USAGE,
  remainingBudget,
  type BudgetUsage,
} from "../../budget/budget.ts";
import { emptyDimension } from "../node-budget.ts";
import type { AgentNode, SubDagNode } from "../types.ts";
import type { AttemptOutcome, RunAttempt } from "./env.ts";

/**
 * Run an agent or sub-DAG attempt under the node's `retry` and `timeoutMs`:
 * each attempt gets its own child run and deadline, and the budget left
 * after the attempts before it.
 */
export function withAttempts<N extends AgentNode | SubDagNode>(
  attempt: RunAttempt<N>,
): RunAttempt<N> {
  return function* (env, params): Generator<ActivityYield, AttemptOutcome, any> {
    let spend: BudgetUsage = EMPTY_USAGE;
    let childRuns = 0;
    const maxAttempts = params.node.retry?.maxAttempts ?? 1;
    let lastFailure: Extract<AttemptOutcome, { ok: false }> | undefined;
    const counted = (attemptNumber: number) => ({
      spend,
      ...(childRuns > 0 && { childRuns }),
      ...(attemptNumber > 1 && { attempts: attemptNumber }),
    });

    for (let attemptNumber = 1; attemptNumber <= maxAttempts; attemptNumber++) {
      const budget = params.budget
        ? remainingBudget({ budget: params.budget, usage: spend })
        : undefined;
      if (lastFailure !== undefined) {
        // No retry when there is nothing left to spend or the run aborted.
        if ((budget !== undefined && emptyDimension(budget)) || params.signal.aborted) {
          return { ...lastFailure, ...counted(attemptNumber - 1) };
        }
        if ((params.node.retry?.backoffMs ?? 0) > 0) {
          yield* env.ctx.sleep(params.node.retry!.backoffMs!);
        }
      }

      const key = attemptNumber === 1 ? params.key : `${params.key}.try-${attemptNumber}`;
      const outcome = yield* runTimedAttempt(env, {
        attempt,
        params: { ...params, key, ...(budget !== undefined && { budget }) },
      });
      childRuns += outcome.childRuns ?? 0;
      const final = outcome.ok || !outcome.retryable || attemptNumber === maxAttempts;
      // A child that failed without reporting its spend is charged the
      // attempt's whole budget, but only once nothing will retry it.
      const charged =
        !outcome.ok && outcome.spendUnknown
          ? final && budget !== undefined
            ? budgetAsUsage(budget)
            : EMPTY_USAGE
          : outcome.spend;
      spend = addUsage(spend, charged);
      const observed = { ...outcome, ...counted(attemptNumber) };
      if (final) return observed;
      lastFailure = observed as Extract<AttemptOutcome, { ok: false }>;
    }
    return lastFailure!;
  };
}

/**
 * One attempt under the node's `timeoutMs`. The attempt's start is
 * journaled, so a recovered run keeps the original deadline, and the
 * deadline is the attempt's `wakeBy`, so a run parked on the attempt's
 * child wakes then. The attempt timed out only when the deadline passed
 * before it finished and it failed: an attempt whose child finished replays
 * that outcome, however late the replay runs.
 */
function* runTimedAttempt<N extends AgentNode | SubDagNode>(
  env: Parameters<RunAttempt<N>>[0],
  input: {
    readonly attempt: RunAttempt<N>;
    readonly params: Parameters<RunAttempt<N>>[1];
  },
): Generator<ActivityYield, AttemptOutcome, any> {
  const timeoutMs = input.params.node.timeoutMs;
  if (timeoutMs === undefined) return yield* input.attempt(env, input.params);

  const timing = yield* env.ctx.activity(
    `${input.params.key}-begin`,
    async () => ({ startedAt: env.clock.currentTimeMs() }),
    { idempotent: true },
  );
  const deadline = timing.startedAt + timeoutMs;
  const controller = new AbortController();
  let timedOut = false;
  const onParentAbort = (): void => controller.abort(input.params.signal.reason);
  if (input.params.signal.aborted) onParentAbort();
  else input.params.signal.addEventListener("abort", onParentAbort, { once: true });

  const expire = (): void => {
    timedOut = true;
    controller.abort(new Error(`node timeout after ${timeoutMs}ms`));
  };
  let timer: { clear(): void } | undefined;
  if (!controller.signal.aborted) {
    const remaining = deadline - env.clock.currentTimeMs();
    if (remaining <= 0) expire();
    else timer = env.clock.setTimeout(expire, remaining);
  }

  try {
    const outcome = yield* input.attempt(env, {
      ...input.params,
      signal: controller.signal,
      wakeBy: new Date(deadline),
    });
    // Journaled, so a replay after the deadline takes the outcome the live
    // run took. An attempt that succeeded is never a timeout.
    const expired = yield* env.ctx.activity(
      `${input.params.key}-deadline-result`,
      async () => timedOut && !outcome.ok,
      { idempotent: true },
    );
    if (!expired) return outcome;
    return {
      ok: false,
      error: `node_timeout: node "${input.params.node.id}" ran past ${timeoutMs}ms`,
      retryable: true,
      spend: outcome.spend,
      ...(!outcome.ok && outcome.spendUnknown && { spendUnknown: true }),
      ...(outcome.childRuns !== undefined && { childRuns: outcome.childRuns }),
    };
  } finally {
    timer?.clear();
    input.params.signal.removeEventListener("abort", onParentAbort);
  }
}
