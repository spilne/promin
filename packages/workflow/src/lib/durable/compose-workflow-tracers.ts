// ---------------------------------------------------------------------------
// composeWorkflowTracers — one `WorkflowTracer` that fans every lifecycle
// event out to several (spans to OpenTelemetry, metrics to a meter, a log
// sink, ...).
// ---------------------------------------------------------------------------

import {
  emitTrace,
  tracerTraceparent,
  type WorkflowTracer,
  type WorkflowTracerCallbacks,
} from "./workflow-tracer.ts";

const CALLBACKS: ReadonlyArray<keyof WorkflowTracerCallbacks> = [
  "runStart",
  "runEnd",
  "stepAttemptStart",
  "stepAttemptEnd",
  "waitStart",
  "waitEnd",
  "update",
  "stepThrottled",
  "stepThrottleEnd",
  "lockAcquired",
  "lockLost",
  "compensationStart",
  "compensationStep",
  "compensationEnd",
  "recoveryReclaim",
  "retentionSweep",
  "workerTaskStart",
  "workerTaskEnd",
];

/**
 * Combine tracers into one. Each event reaches every tracer that has the
 * callback, in order; a tracer that throws reports to its own
 * `onTracerError` and never stops the others. `traceparent` comes from the
 * first tracer that returns one. `undefined` entries are skipped, so
 * optional tracers can be passed as they are.
 */
export function composeWorkflowTracers(
  tracers: ReadonlyArray<WorkflowTracer | undefined>,
): WorkflowTracer {
  const present = tracers.filter((t): t is WorkflowTracer => t !== undefined);
  if (present.length === 1) return present[0]!;
  const composed: WorkflowTracer = {
    // Child failures are reported through each child's own `onTracerError`.
    onTracerError: () => {},
  };
  const mutable = composed as Record<string, unknown>;
  for (const callback of CALLBACKS) {
    const targets = present.filter((t) => t[callback] !== undefined);
    if (targets.length === 0) continue;
    mutable[callback] = (event: never) => {
      for (const tracer of targets) emitTrace(tracer, callback, event);
    };
  }
  const withTraceparent = present.filter((t) => t.traceparent !== undefined);
  if (withTraceparent.length > 0) {
    composed.traceparent = (ref) => {
      for (const tracer of withTraceparent) {
        const value = tracerTraceparent(tracer, ref);
        if (value !== undefined) return value;
      }
      return undefined;
    };
  }
  return composed;
}
