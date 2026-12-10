// ---------------------------------------------------------------------------
// OpenTelemetry metrics for the workflow engine, derived from its
// `WorkflowTracer` lifecycle events: runs started / completed / failed, run
// and step durations, retries, worker task durations and — with a step
// queue — queue depth and wait (lag) gauges.
//
// Structural types only (`OtelMeterLike`): pass `metrics.getMeter(...)` from
// `@opentelemetry/api`. Compose with the span tracer through
// `composeWorkflowTracers` to get both from one runner.
// ---------------------------------------------------------------------------

import type { StepQueue } from "../distributed/step-queue.ts";
import type {
  WorkflowStartQueue,
  WorkflowStartQueueMetrics,
} from "../distributed/workflow-start-queue.ts";
import type { WorkflowTracer } from "../durable/workflow-tracer.ts";
import { SystemWallClock, type WallClock } from "../shared/wall-clock.ts";
import type {
  OtelMeterLike,
  OtelMetricAttributes,
  OtelMetricOptions,
  OtelObservableCallback,
} from "./otel-metrics.ts";

/** Bucket boundaries (seconds) for run, step and task durations. */
export const WORKFLOW_DURATION_BUCKETS_S: ReadonlyArray<number> = [
  0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 300, 900, 3600,
];

/**
 * Names, units and descriptions of the workflow metrics. One place to read
 * or change what a dashboard queries.
 */
export const PROMIN_WORKFLOW_METRICS = {
  runsStarted: {
    name: "promin.workflow.runs.started",
    unit: "{run}",
    description: "Workflow runs started (resumes not counted).",
  },
  runsCompleted: {
    name: "promin.workflow.runs.completed",
    unit: "{run}",
    description: "Workflow runs that completed.",
  },
  runsFailed: {
    name: "promin.workflow.runs.failed",
    unit: "{run}",
    description: "Workflow runs that failed.",
  },
  runDuration: {
    name: "promin.workflow.run.duration",
    unit: "s",
    description: "Duration of one orchestration of a run, by outcome.",
  },
  stepDuration: {
    name: "promin.workflow.step.duration",
    unit: "s",
    description: "Duration of one step attempt, by outcome.",
  },
  stepRetries: {
    name: "promin.workflow.step.retries",
    unit: "{attempt}",
    description: "Step attempts that failed and were retried.",
  },
  workerTaskDuration: {
    name: "promin.workflow.worker.task.duration",
    unit: "s",
    description: "Duration of a queued step task on a worker, by outcome.",
  },
  queuePending: {
    name: "promin.workflow.queue.pending",
    unit: "{task}",
    description: "Step-queue tasks waiting to be claimed (created within the window).",
  },
  queueRunning: {
    name: "promin.workflow.queue.running",
    unit: "{task}",
    description: "Step-queue tasks claimed and running (claimed within the window).",
  },
  queueWait: {
    name: "promin.workflow.queue.wait",
    unit: "s",
    description:
      "Mean time a finished task waited in the step queue before a claim, over the window.",
  },
  startsPending: {
    name: "promin.workflow.starts.pending",
    unit: "{start}",
    description: "Run starts waiting for a worker, by workflow and version.",
  },
  startsClaimed: {
    name: "promin.workflow.starts.claimed",
    unit: "{start}",
    description: "Run starts a worker holds, by workflow and version.",
  },
  startsParked: {
    name: "promin.workflow.starts.parked",
    unit: "{start}",
    description: "Run starts parked after too many failed claims, by workflow and version.",
  },
  startsOldestPendingAge: {
    name: "promin.workflow.starts.oldest_pending_age",
    unit: "s",
    description: "Age of the oldest run start waiting for a worker, by workflow and version.",
  },
} as const;

/** Attribute keys of the workflow metrics. */
export const PROMIN_WORKFLOW_METRIC_ATTRIBUTES = {
  workflowName: "promin.workflow.name",
  workflowVersion: "promin.workflow.version",
  namespace: "promin.workflow.namespace",
  stepName: "promin.workflow.step.name",
  outcome: "promin.workflow.outcome",
  errorType: "error.type",
} as const;

export interface OpenTelemetryWorkflowMetricsOptions {
  /** `metrics.getMeter("@promin/workflow")` from `@opentelemetry/api`. */
  readonly meter: OtelMeterLike;
  /**
   * Add `promin.workflow.namespace` to every point. Off by default: one
   * series per tenant can outgrow a metrics backend.
   */
  readonly includeNamespace?: boolean;
  /** Observe this step queue's depth and wait as gauges (`StepQueue.metrics`). */
  readonly stepQueue?: Pick<StepQueue, "metrics">;
  /**
   * Observe this start queue's depth per workflow and version as gauges
   * (`WorkflowStartQueue.metrics`): what a worker autoscaler reads.
   */
  readonly startQueue?: Pick<WorkflowStartQueue, "metrics">;
  /** Window the queue gauges look back over (ms). Default: 15 minutes. */
  readonly queueWindowMs?: number;
  /** Time source for the queue window. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
  /** A queue gauge read failed. Default: ignored (the gauge reports nothing). */
  readonly onError?: (error: unknown) => void;
}

/** A metrics `WorkflowTracer` that can release its gauge callbacks. */
export interface OpenTelemetryWorkflowMetrics extends WorkflowTracer {
  /** Stop observing the step queue. */
  shutdown(): void;
}

const DEFAULT_QUEUE_WINDOW_MS = 15 * 60_000;
/** Gauge callbacks of one collection share one `metrics()` read. */
const QUEUE_READ_REUSE_MS = 1_000;

function instrumentOptions(params: {
  readonly unit: string;
  readonly description: string;
  readonly buckets?: ReadonlyArray<number>;
}): OtelMetricOptions {
  return {
    unit: params.unit,
    description: params.description,
    ...(params.buckets && { advice: { explicitBucketBoundaries: [...params.buckets] } }),
  };
}

/**
 * Build a `WorkflowTracer` that records workflow metrics on `meter`. Pass it
 * as `tracer` (alone, or with the span tracer through
 * `composeWorkflowTracers`) to `createWorkflowRunner`,
 * `createDistributedWorkflowRunner` or `createWorker`.
 */
export function createOpenTelemetryWorkflowMetrics(
  options: OpenTelemetryWorkflowMetricsOptions,
): OpenTelemetryWorkflowMetrics {
  const { meter } = options;
  const M = PROMIN_WORKFLOW_METRICS;
  const A = PROMIN_WORKFLOW_METRIC_ATTRIBUTES;
  const runsStarted = meter.createCounter(M.runsStarted.name, instrumentOptions(M.runsStarted));
  const runsCompleted = meter.createCounter(
    M.runsCompleted.name,
    instrumentOptions(M.runsCompleted),
  );
  const runsFailed = meter.createCounter(M.runsFailed.name, instrumentOptions(M.runsFailed));
  const runDuration = meter.createHistogram(
    M.runDuration.name,
    instrumentOptions({ ...M.runDuration, buckets: WORKFLOW_DURATION_BUCKETS_S }),
  );
  const stepDuration = meter.createHistogram(
    M.stepDuration.name,
    instrumentOptions({ ...M.stepDuration, buckets: WORKFLOW_DURATION_BUCKETS_S }),
  );
  const stepRetries = meter.createCounter(M.stepRetries.name, instrumentOptions(M.stepRetries));
  const workerTaskDuration = meter.createHistogram(
    M.workerTaskDuration.name,
    instrumentOptions({ ...M.workerTaskDuration, buckets: WORKFLOW_DURATION_BUCKETS_S }),
  );

  const base = (ref: { workflowName: string; namespace?: string }): OtelMetricAttributes => ({
    [A.workflowName]: ref.workflowName,
    ...(options.includeNamespace &&
      ref.namespace !== undefined && { [A.namespace]: ref.namespace }),
  });

  const release: Array<() => void> = [];
  const queue = options.stepQueue;
  if (queue) {
    const clock = options.clock ?? SystemWallClock;
    const windowMs = options.queueWindowMs ?? DEFAULT_QUEUE_WINDOW_MS;
    let last: { readonly at: number; readonly read: ReturnType<StepQueue["metrics"]> } | undefined;
    const read = (): ReturnType<StepQueue["metrics"]> => {
      const now = clock.currentTimeMs();
      if (last && now - last.at < QUEUE_READ_REUSE_MS) return last.read;
      const pending = queue.metrics({ since: new Date(now - windowMs), until: new Date(now) });
      last = { at: now, read: pending };
      return pending;
    };
    const gauge = (params: {
      readonly spec: { readonly name: string; readonly unit: string; readonly description: string };
      readonly value: (m: Awaited<ReturnType<StepQueue["metrics"]>>) => number;
    }): void => {
      const instrument = meter.createObservableGauge(
        params.spec.name,
        instrumentOptions(params.spec),
      );
      const callback: OtelObservableCallback = async (result) => {
        try {
          result.observe(params.value(await read()));
        } catch (error) {
          options.onError?.(error);
        }
      };
      instrument.addCallback(callback);
      release.push(() => instrument.removeCallback(callback));
    };
    gauge({ spec: M.queuePending, value: (m) => m.pending });
    gauge({ spec: M.queueRunning, value: (m) => m.running });
    gauge({ spec: M.queueWait, value: (m) => m.avgWaitMs / 1000 });
  }

  const starts = options.startQueue;
  if (starts) {
    const clock = options.clock ?? SystemWallClock;
    let last:
      | { readonly at: number; readonly read: Promise<WorkflowStartQueueMetrics[]> }
      | undefined;
    const read = (): Promise<WorkflowStartQueueMetrics[]> => {
      const now = clock.currentTimeMs();
      if (last && now - last.at < QUEUE_READ_REUSE_MS) return last.read;
      last = { at: now, read: starts.metrics() };
      return last.read;
    };
    const gauge = (params: {
      readonly spec: { readonly name: string; readonly unit: string; readonly description: string };
      readonly value: (m: WorkflowStartQueueMetrics) => number;
    }): void => {
      const instrument = meter.createObservableGauge(
        params.spec.name,
        instrumentOptions(params.spec),
      );
      const callback: OtelObservableCallback = async (result) => {
        try {
          for (const m of await read()) {
            result.observe(params.value(m), {
              [A.workflowName]: m.workflowName,
              ...(m.version !== undefined && { [A.workflowVersion]: m.version }),
            });
          }
        } catch (error) {
          options.onError?.(error);
        }
      };
      instrument.addCallback(callback);
      release.push(() => instrument.removeCallback(callback));
    };
    gauge({ spec: M.startsPending, value: (m) => m.pending });
    gauge({ spec: M.startsClaimed, value: (m) => m.claimed });
    gauge({ spec: M.startsParked, value: (m) => m.parked });
    gauge({ spec: M.startsOldestPendingAge, value: (m) => m.oldestPendingAgeMs / 1000 });
  }

  return {
    onTracerError: () => {},
    runStart(e) {
      if (!e.resumed) runsStarted.add(1, base(e));
    },
    runEnd(e) {
      const attrs = base(e);
      runDuration.record(e.durationMs / 1000, { ...attrs, [A.outcome]: e.outcome });
      if (e.outcome === "completed") runsCompleted.add(1, attrs);
      else if (e.outcome === "failed") {
        runsFailed.add(1, {
          ...attrs,
          ...(e.failure?.tag !== undefined && { [A.errorType]: e.failure.tag }),
        });
      }
    },
    stepAttemptEnd(e) {
      const attrs = { ...base(e), [A.stepName]: e.stepName };
      stepDuration.record(e.durationMs / 1000, { ...attrs, [A.outcome]: e.outcome });
      if (e.willRetry) stepRetries.add(1, attrs);
    },
    workerTaskEnd(e) {
      workerTaskDuration.record(e.durationMs / 1000, {
        [A.stepName]: e.stepName,
        [A.outcome]: e.outcome,
      });
    },
    shutdown() {
      for (const fn of release.splice(0)) fn();
    },
  };
}
