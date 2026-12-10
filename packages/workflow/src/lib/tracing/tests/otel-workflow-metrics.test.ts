// ---------------------------------------------------------------------------
// Workflow metrics against the real OpenTelemetry metrics SDK (an in-memory
// reader), composed with the span tracer through `composeWorkflowTracers`.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import {
  AggregationTemporality,
  DataPointType,
  InMemoryMetricExporter,
  MeterProvider,
  PeriodicExportingMetricReader,
  type MetricData,
} from "@opentelemetry/sdk-metrics";
import { MetricReader } from "@opentelemetry/sdk-metrics";
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import * as api from "@opentelemetry/api";
import { TaggedError, fail, succeed } from "@spilne/perfect-core";
import { composeWorkflowTracers } from "../../durable/compose-workflow-tracers.ts";
import { InMemoryWorkflowStorage } from "../../durable/in-memory-storage.ts";
import { workflow } from "../../durable/workflow-builder.ts";
import { createWorkflowRunner } from "../../durable/workflow-runner.ts";
import type { WorkflowTracer } from "../../durable/workflow-tracer.ts";
import { FakeWallClock } from "../../shared/wall-clock.ts";
import {
  createOpenTelemetryWorkflowMetrics,
  PROMIN_WORKFLOW_METRICS,
} from "../otel-workflow-metrics.ts";
import { createOpenTelemetryWorkflowTracer } from "../otel-workflow-tracer.ts";

class TestError extends TaggedError("TestError")<{ readonly message: string }>() {}

/** A pull reader: `collect()` on demand, no export interval. */
class TestReader extends MetricReader {
  protected override async onShutdown(): Promise<void> {}
  protected override async onForceFlush(): Promise<void> {}
}

async function collect(reader: TestReader): Promise<Map<string, MetricData>> {
  const { resourceMetrics } = await reader.collect();
  const out = new Map<string, MetricData>();
  for (const scope of resourceMetrics.scopeMetrics) {
    for (const metric of scope.metrics) out.set(metric.descriptor.name, metric);
  }
  return out;
}

function sumOf(metric: MetricData | undefined): number {
  if (!metric || metric.dataPointType !== DataPointType.SUM) return 0;
  return metric.dataPoints.reduce((total, p) => total + p.value, 0);
}

function harness() {
  const reader = new TestReader();
  const provider = new MeterProvider({ readers: [reader] });
  const clock = FakeWallClock.create("2026-01-01T00:00:00Z");
  const metrics = createOpenTelemetryWorkflowMetrics({ meter: provider.getMeter("test") });
  return { reader, provider, clock, metrics };
}

describe("OpenTelemetry workflow metrics", () => {
  it("counts started, completed and failed runs and records step durations by outcome", async () => {
    const h = harness();
    const storage = new InMemoryWorkflowStorage({ clock: h.clock });
    const runner = createWorkflowRunner({ storage, clock: h.clock, tracer: h.metrics });
    const ok = workflow<number>({ name: "ok" })
      .step("slow", () => {
        h.clock.advance(1500);
        return succeed(1);
      })
      .build();
    const bad = workflow<number>({ name: "bad" })
      .step("boom", () => fail(new TestError({ message: "no" })))
      .build();
    await runner.run({ workflow: ok, workflowId: "w1", input: 0 });
    await runner.runSafe({ workflow: bad, workflowId: "w2", input: 0 });

    const m = await collect(h.reader);
    expect(sumOf(m.get(PROMIN_WORKFLOW_METRICS.runsStarted.name))).toBe(2);
    expect(sumOf(m.get(PROMIN_WORKFLOW_METRICS.runsCompleted.name))).toBe(1);
    const failed = m.get(PROMIN_WORKFLOW_METRICS.runsFailed.name)!;
    expect(sumOf(failed)).toBe(1);
    expect(failed.dataPoints[0]!.attributes).toEqual({
      "promin.workflow.name": "bad",
      "error.type": "TestError",
    });

    const steps = m.get(PROMIN_WORKFLOW_METRICS.stepDuration.name)!;
    expect(steps.descriptor.unit).toBe("s");
    expect(steps.dataPointType).toBe(DataPointType.HISTOGRAM);
    const slow = steps.dataPoints.find(
      (p) => p.attributes["promin.workflow.step.name"] === "slow",
    )!;
    expect(slow.attributes["promin.workflow.outcome"]).toBe("completed");
    expect((slow.value as { sum: number }).sum).toBe(1.5);
  });

  it("does not count a resume as a new run", async () => {
    const h = harness();
    const storage = new InMemoryWorkflowStorage({ clock: h.clock });
    const runner = createWorkflowRunner({ storage, clock: h.clock, tracer: h.metrics });
    const wf = workflow<number>({ name: "ok" })
      .step("a", () => succeed(1))
      .build();
    await runner.run({ workflow: wf, workflowId: "w1", input: 0 });
    await runner.run({ workflow: wf, workflowId: "w1", input: 0 });
    const m = await collect(h.reader);
    expect(sumOf(m.get(PROMIN_WORKFLOW_METRICS.runsStarted.name))).toBe(1);
  });

  it("observes step-queue depth and wait as gauges, and stops after shutdown", async () => {
    const reader = new TestReader();
    const provider = new MeterProvider({ readers: [reader] });
    const clock = FakeWallClock.create(10_000_000);
    const windows: Array<{ since: number; until: number | undefined }> = [];
    const metrics = createOpenTelemetryWorkflowMetrics({
      meter: provider.getMeter("test"),
      clock,
      queueWindowMs: 60_000,
      stepQueue: {
        async metrics(params) {
          windows.push({ since: params.since.getTime(), until: params.until?.getTime() });
          return {
            pending: 7,
            running: 2,
            completed: 0,
            failed: 0,
            avgWaitMs: 2500,
            avgExecMs: 0,
            p95ExecMs: 0,
          };
        },
      },
    });
    const m = await collect(reader);
    const value = (name: string) => {
      const metric = m.get(name)!;
      expect(metric.dataPointType).toBe(DataPointType.GAUGE);
      return metric.dataPoints[0]!.value;
    };
    expect(value(PROMIN_WORKFLOW_METRICS.queuePending.name)).toBe(7);
    expect(value(PROMIN_WORKFLOW_METRICS.queueRunning.name)).toBe(2);
    expect(value(PROMIN_WORKFLOW_METRICS.queueWait.name)).toBe(2.5);
    // One storage read serves the three gauges of a collection.
    expect(windows).toEqual([{ since: 10_000_000 - 60_000, until: 10_000_000 }]);

    metrics.shutdown();
    clock.advance(5_000);
    await collect(reader);
    // No callback left: the queue is not read again.
    expect(windows).toHaveLength(1);
  });

  it("observes start-queue depth per workflow and version, one read per collection", async () => {
    const reader = new TestReader();
    const provider = new MeterProvider({ readers: [reader] });
    let reads = 0;
    const metrics = createOpenTelemetryWorkflowMetrics({
      meter: provider.getMeter("test"),
      clock: FakeWallClock.create(10_000_000),
      startQueue: {
        async metrics() {
          reads++;
          return [
            { workflowName: "a", pending: 3, claimed: 1, parked: 0, oldestPendingAgeMs: 4_500 },
            {
              workflowName: "a",
              version: "2",
              pending: 0,
              claimed: 2,
              parked: 1,
              oldestPendingAgeMs: 0,
            },
          ];
        },
      },
    });
    const m = await collect(reader);
    const points = (name: string) =>
      m.get(name)!.dataPoints.map((p) => ({ attrs: p.attributes, value: p.value }));
    expect(points(PROMIN_WORKFLOW_METRICS.startsPending.name)).toEqual([
      { attrs: { "promin.workflow.name": "a" }, value: 3 },
      { attrs: { "promin.workflow.name": "a", "promin.workflow.version": "2" }, value: 0 },
    ]);
    expect(points(PROMIN_WORKFLOW_METRICS.startsParked.name)[1]?.value).toBe(1);
    expect(points(PROMIN_WORKFLOW_METRICS.startsOldestPendingAge.name)[0]?.value).toBe(4.5);
    expect(reads).toBe(1);
    metrics.shutdown();
  });

  it("composes with the span tracer: one runner, spans and metrics", async () => {
    const h = harness();
    const spans = new InMemorySpanExporter();
    const tracerProvider = new BasicTracerProvider({
      spanProcessors: [new SimpleSpanProcessor(spans)],
    });
    const errors: string[] = [];
    const exploding: WorkflowTracer = {
      runStart: () => {
        throw new Error("boom");
      },
      onTracerError: (e) => errors.push(e.callback),
    };
    const tracer = composeWorkflowTracers([
      createOpenTelemetryWorkflowTracer({ tracer: tracerProvider.getTracer("t"), api }),
      exploding,
      undefined,
      h.metrics,
    ]);
    const storage = new InMemoryWorkflowStorage({ clock: h.clock });
    const runner = createWorkflowRunner({ storage, clock: h.clock, tracer });
    const wf = workflow<number>({ name: "ok" })
      .step("a", () => succeed(1))
      .build();
    await runner.run({ workflow: wf, workflowId: "w1", input: 0 });

    expect(spans.getFinishedSpans().map((s) => s.name)).toEqual([
      "workflow.step a",
      "workflow.run ok",
    ]);
    expect(sumOf((await collect(h.reader)).get(PROMIN_WORKFLOW_METRICS.runsCompleted.name))).toBe(
      1,
    );
    expect(errors).toEqual(["runStart"]);
  });

  it("accepts an @opentelemetry/api meter from a periodic exporting reader", async () => {
    const exporter = new InMemoryMetricExporter(AggregationTemporality.CUMULATIVE);
    const reader = new PeriodicExportingMetricReader({ exporter, exportIntervalMillis: 60_000 });
    const provider = new MeterProvider({ readers: [reader] });
    const meter: api.Meter = provider.getMeter("test");
    const metrics = createOpenTelemetryWorkflowMetrics({ meter });
    metrics.runStart?.({
      workflowId: "w",
      workflowName: "n",
      startedAt: new Date(0),
      resumed: false,
    });
    await reader.forceFlush();
    const names = exporter
      .getMetrics()
      .flatMap((r) => r.scopeMetrics.flatMap((s) => s.metrics.map((x) => x.descriptor.name)));
    expect(names).toContain(PROMIN_WORKFLOW_METRICS.runsStarted.name);
    await provider.shutdown();
  });
});
