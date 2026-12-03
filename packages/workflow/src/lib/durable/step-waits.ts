// ---------------------------------------------------------------------------
// Step waits — what a suspended journaled step is parked on.
//
// A journaled step parks on a sleep, a signal (approval, event, child end)
// or several of them at once: every `ctx.parallel` branch can park on its
// own wait. The step row keeps one wait in its own fields (`status`,
// `wakeAt`, `signalName`, `signalTimeoutAt`), the one with the earliest
// deadline, so a scanner that reads only those fields still wakes the step
// on time; `waits` lists every wait, so the signal scanner wakes the step on
// any of its signals and inboxes list them all.
//
// A wait reached inside a `ctx.parallel` branch is not written when the
// branch parks: the parallel waits for its other branches to complete or
// park, then writes the step row once, with all of them.
// ---------------------------------------------------------------------------

import type { FenceGuard, WorkflowStorage } from "./workflow-storage.ts";
import { activityScope } from "./journaled-body-scope.ts";

/** One thing a suspended step is parked on. */
export interface StepWait {
  readonly status: "sleeping" | "waiting_for_signal";
  /** Sleep waits: when the step wakes. */
  readonly wakeAt?: Date;
  /** Signal waits: the signal that wakes the step. */
  readonly signalName?: string;
  /** Signal waits: when the wait times out. */
  readonly signalTimeoutAt?: Date;
  /** Signal waits: the payload schema the wait declared. */
  readonly signalJsonSchema?: unknown;
}

/** When `wait` wakes the step without outside help, if ever. */
export function waitDeadline(wait: StepWait): Date | undefined {
  return wait.status === "sleeping" ? wait.wakeAt : wait.signalTimeoutAt;
}

function waitKey(wait: StepWait): string {
  return [wait.status, wait.signalName ?? "", waitDeadline(wait)?.getTime() ?? ""].join("|");
}

/** `waits` without repeats, in first-seen order. */
export function uniqueWaits(waits: ReadonlyArray<StepWait>): StepWait[] {
  const seen = new Set<string>();
  const out: StepWait[] = [];
  for (const wait of waits) {
    const key = waitKey(wait);
    if (seen.has(key)) continue;
    seen.add(key);
    out.push(wait);
  }
  return out;
}

/**
 * The step-row update for a step parked on `waits`: the earliest-deadline
 * wait in the row's own fields (the first wait when none has a deadline),
 * every wait in `waits`. Fields the primary wait does not use are cleared,
 * so a row never keeps a deadline or signal from an earlier park.
 */
export function stepUpdateForWaits(waits: ReadonlyArray<StepWait>): Record<string, unknown> {
  const all = uniqueWaits(waits);
  if (all.length === 0) throw new Error("stepUpdateForWaits: no waits");
  let primary = all[0]!;
  for (const wait of all) {
    const at = waitDeadline(wait);
    const best = waitDeadline(primary);
    if (at !== undefined && (best === undefined || at.getTime() < best.getTime())) primary = wait;
  }
  return {
    status: primary.status,
    wakeAt: primary.status === "sleeping" ? primary.wakeAt : undefined,
    signalName: primary.signalName,
    signalTimeoutAt: primary.signalTimeoutAt,
    signalJsonSchema: primary.signalJsonSchema,
    waits: all,
  };
}

/**
 * Every signal name a stored step row waits on: the row's own signal plus
 * every signal wait in its `waits`.
 */
export function stepSignalNames(step: {
  readonly status: string;
  readonly signalName?: string;
  readonly waits?: ReadonlyArray<StepWait>;
}): string[] {
  const names = new Set<string>();
  if (step.status === "waiting_for_signal" && step.signalName !== undefined) {
    names.add(step.signalName);
  }
  // A row keeps its `waits` after it settles; only a parked step waits.
  if (step.status !== "waiting_for_signal" && step.status !== "sleeping") return [...names];
  for (const wait of step.waits ?? []) {
    if (wait.status === "waiting_for_signal" && wait.signalName !== undefined) {
      names.add(wait.signalName);
    }
  }
  return [...names];
}

function dateOf(value: unknown): Date | undefined {
  if (value === undefined || value === null) return undefined;
  const date = value instanceof Date ? value : new Date(value as string | number);
  return Number.isNaN(date.getTime()) ? undefined : date;
}

/**
 * `waits` as read back from a JSON column: dates revived, anything that is
 * not a wait dropped. `undefined` for a missing or empty list.
 */
export function reviveWaits(raw: unknown): StepWait[] | undefined {
  if (!Array.isArray(raw) || raw.length === 0) return undefined;
  const out: StepWait[] = [];
  for (const item of raw) {
    if (item === null || typeof item !== "object") continue;
    const wait = item as Record<string, unknown>;
    if (wait.status !== "sleeping" && wait.status !== "waiting_for_signal") continue;
    const wakeAt = dateOf(wait.wakeAt);
    const signalTimeoutAt = dateOf(wait.signalTimeoutAt);
    out.push({
      status: wait.status,
      ...(wakeAt && { wakeAt }),
      ...(typeof wait.signalName === "string" && { signalName: wait.signalName }),
      ...(signalTimeoutAt && { signalTimeoutAt }),
      ...(wait.signalJsonSchema !== undefined && { signalJsonSchema: wait.signalJsonSchema }),
    });
  }
  return out.length > 0 ? out : undefined;
}

/** Whether code is running inside a `ctx.parallel` branch. */
export function inParallelBranch(): boolean {
  return activityScope.getStore() !== undefined;
}

/**
 * Park step `stepName` on `wait`. At the top of a step body the step row is
 * written now; inside a `ctx.parallel` branch it is left to the parallel,
 * which writes all its branches' waits together. Returns the waits the
 * caller attaches to its `WorkflowSuspendedError`.
 */
export async function parkStep(params: {
  readonly storage: WorkflowStorage | undefined;
  readonly workflowId: string;
  readonly stepName: string;
  readonly wait: StepWait;
  readonly guard: FenceGuard | undefined;
}): Promise<ReadonlyArray<StepWait>> {
  const waits = [params.wait];
  if (params.storage === undefined || inParallelBranch()) return waits;
  await params.storage.suspendWorkflow({
    workflowId: params.workflowId,
    stepName: params.stepName,
    stepUpdate: stepUpdateForWaits(waits),
    guard: params.guard,
  });
  return waits;
}
