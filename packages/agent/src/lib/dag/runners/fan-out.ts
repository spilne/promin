import type { ActivityYield } from "@promin/workflow";

import { isEngineControl } from "../../agent-shared.ts";
import { addUsage, EMPTY_USAGE, type BudgetUsage, type TurnBudget } from "../../budget/budget.ts";
import { splitShare } from "../node-budget.ts";
import type { DagNode, ForEach } from "../types.ts";
import { nodeKey, type AttemptOutcome, type NodeRunEnv, type RunAttempt } from "./env.ts";

/** A queued item's turn to start: released to run, or parked with the items ahead of it. */
interface Gate {
  readonly promise: Promise<void>;
  open(): void;
  park(reason: unknown): void;
}

function gate(): Gate {
  let open!: () => void;
  let park!: (reason: unknown) => void;
  const promise = new Promise<void>((resolve, reject) => {
    open = resolve;
    park = reject;
  });
  promise.catch(() => undefined);
  return { promise, open, park };
}

function isSuspension(error: unknown): boolean {
  return (error as { _tag?: unknown } | null)?._tag === "WorkflowSuspendedError";
}

function cancelled(nodeId: string, index: number): AttemptOutcome {
  return {
    ok: false,
    error: `node "${nodeId}" item ${index} was cancelled`,
    retryable: false,
    cancelled: true,
    spend: EMPTY_USAGE,
  };
}

/**
 * Run one node attempt for every item, at most `concurrency` at a time.
 *
 * An item that finishes hands its slot to the next queued item. An item
 * that parks (its child waits on an approval) keeps its slot; once every
 * slot is held by a parked item, the queued items park too, so the run
 * suspends with nothing left running and starts them when a slot frees on
 * a later run.
 */
export function* runFanOut<N extends DagNode>(
  env: NodeRunEnv,
  params: {
    readonly node: N;
    readonly forEach: ForEach;
    readonly items: ReadonlyArray<unknown>;
    readonly nodeInput: Record<string, unknown>;
    readonly share?: TurnBudget;
    readonly attempt: RunAttempt<N>;
  },
): Generator<
  ActivityYield,
  AttemptOutcome & { readonly itemErrors: Readonly<Record<number, string>> },
  any
> {
  if (params.items.length === 0) {
    return { ok: true, output: [], spend: EMPTY_USAGE, itemErrors: {} };
  }

  const controller = new AbortController();
  const abort = (): void => controller.abort();
  if (env.runSignal.aborted) abort();
  else env.runSignal.addEventListener("abort", abort, { once: true });

  const concurrency = Math.min(params.forEach.concurrency ?? 4, params.items.length);
  const gates = params.items.map(() => gate());
  for (let index = 0; index < concurrency; index++) gates[index]!.open();
  const queued = gates.slice(concurrency);
  let liveSlots = concurrency;
  controller.signal.addEventListener(
    "abort",
    () => {
      for (const waiting of queued.splice(0)) waiting.open();
    },
    { once: true },
  );
  /** The item holding a slot finished: the next queued item takes it. */
  const handOn = (): void => {
    const next = queued.shift();
    if (next) next.open();
    else liveSlots--;
  };
  /** The item holding a slot parked: it keeps the slot. */
  const holdParked = (reason: unknown): void => {
    liveSlots--;
    if (liveSlots > 0) return;
    for (const waiting of queued.splice(0)) waiting.park(reason);
  };

  const itemBudget = params.share
    ? splitShare({ share: params.share, parts: params.items.length })
    : undefined;
  const runItem = (index: number): Generator<ActivityYield, AttemptOutcome, any> =>
    (function* () {
      if (index >= concurrency) {
        yield {
          _tag: "Activity",
          name: `${nodeKey(params.node.id)}-item-${index}-wait`,
          promise: gates[index]!.promise,
        };
      }
      if (controller.signal.aborted) return cancelled(params.node.id, index);
      let outcome: AttemptOutcome;
      try {
        outcome = yield* params.attempt(env, {
          node: params.node,
          nodeInput: {
            ...params.nodeInput,
            [params.forEach.as]: params.items[index],
            index,
          },
          key: `${nodeKey(params.node.id)}.item-${index}`,
          ...(itemBudget && { budget: itemBudget }),
          signal: controller.signal,
        });
      } catch (error) {
        if (isSuspension(error)) holdParked(error);
        else handOn();
        throw error;
      }
      handOn();
      if (!outcome.ok && (params.forEach.onItemError ?? "null") === "fail") abort();
      return outcome;
    })();

  let outcomes: AttemptOutcome[];
  try {
    outcomes = yield* env.ctx.parallel(params.items.map((_, index) => runItem(index)));
  } catch (error) {
    if (!isEngineControl(error)) abort();
    throw error;
  } finally {
    env.runSignal.removeEventListener("abort", abort);
  }

  let spend: BudgetUsage = EMPTY_USAGE;
  let attempts = 0;
  let retried = false;
  const itemErrors: Record<number, string> = {};
  const output: unknown[] = [];
  for (const [index, outcome] of outcomes.entries()) {
    spend = addUsage(spend, outcome.spend);
    attempts += outcome.attempts ?? 1;
    retried ||= outcome.attempts !== undefined;
    if (outcome.ok) output[index] = outcome.output;
    else {
      output[index] = null;
      itemErrors[index] = outcome.error;
    }
  }

  const failures = outcomes
    .map((outcome, index) => ({ outcome, index }))
    .filter(
      (entry): entry is { outcome: Extract<AttemptOutcome, { ok: false }>; index: number } =>
        !entry.outcome.ok,
    );
  if (failures.length === 0)
    return { ok: true, output, spend, itemErrors, ...(retried && { attempts }) };

  // The node fails with the item that failed, not with the siblings its
  // failure stopped.
  const substantive = failures.filter(({ outcome }) => outcome.cancelled !== true);
  const first = (substantive[0] ?? failures[0])!;
  if ((params.forEach.onItemError ?? "null") === "fail") {
    return {
      ok: false,
      error: first.outcome.error,
      retryable: first.outcome.retryable,
      spend,
      itemErrors,
      ...(retried && { attempts }),
    };
  }
  if (failures.length === params.items.length) {
    return {
      ok: false,
      error: `all_items_failed: ${first.outcome.error}`,
      retryable: first.outcome.retryable,
      spend,
      itemErrors,
      ...(retried && { attempts }),
    };
  }
  return { ok: true, output, spend, itemErrors, ...(retried && { attempts }) };
}
