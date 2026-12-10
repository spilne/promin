// The currently executing journaled context. Unlike journaledBodyScope,
// this scope deliberately remains active inside activity callbacks so
// integrations can attach fenced observer writes to the run that emitted
// them without threading ctx through every callback.

import { AsyncContext } from "../shared/async-context.ts";
import type { JournaledContext } from "./journaled-context.ts";

const executionScope = new AsyncContext<JournaledContext<unknown, unknown>>();

export function runInJournaledExecution<R>(
  ctx: JournaledContext<unknown, unknown>,
  run: () => R,
): R {
  return executionScope.run(ctx, run);
}

/** The run context enclosing this callback, including inside activities. */
export function currentJournaledContext(): JournaledContext<unknown, unknown> | undefined {
  return executionScope.getStore();
}
