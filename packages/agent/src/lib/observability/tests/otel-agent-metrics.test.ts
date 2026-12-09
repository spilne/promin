// ---------------------------------------------------------------------------
// createOpenTelemetryAgentMetrics against the real metrics SDK with an
// in-memory (pull) reader: GenAI client metrics with their units, buckets
// and attributes, and promin's own llm.* / tool.* metrics.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import {
  DataPointType,
  MeterProvider,
  MetricReader,
  type HistogramMetricData,
  type MetricData,
} from "@opentelemetry/sdk-metrics";
import { recordChat, recordTool } from "../../metrics/instrument.ts";
import { GEN_AI_METRICS, GEN_AI_TOKEN_USAGE_BUCKETS } from "../gen-ai-conventions.ts";
import { createOpenTelemetryAgentMetrics } from "../otel-agent-metrics.ts";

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

function setup() {
  const reader = new TestReader();
  const provider = new MeterProvider({ readers: [reader] });
  const metrics = createOpenTelemetryAgentMetrics({ meter: provider.getMeter("test") });
  return { reader, metrics };
}

describe("createOpenTelemetryAgentMetrics", () => {
  it("records gen_ai.client.token.usage and gen_ai.client.operation.duration per the conventions", async () => {
    const { reader, metrics } = setup();
    recordChat({
      metrics,
      provider: "gemini",
      model: "gemini-test",
      response: {
        content: "hi",
        finishReason: "stop",
        usage: { inputTokens: 100, outputTokens: 20, cacheReadTokens: 28 },
      },
      durationMs: 1250,
    });
    const m = await collect(reader);

    const tokens = m.get(GEN_AI_METRICS.tokenUsage.name) as HistogramMetricData;
    expect(tokens.descriptor.unit).toBe("{token}");
    expect(tokens.dataPointType).toBe(DataPointType.HISTOGRAM);
    const byType = Object.fromEntries(
      tokens.dataPoints.map((p) => [p.attributes["gen_ai.token.type"], p]),
    );
    expect(byType.input!.value.sum).toBe(128);
    expect(byType.output!.value.sum).toBe(20);
    expect(byType.input!.attributes).toEqual({
      "gen_ai.operation.name": "chat",
      "gen_ai.provider.name": "gcp.gemini",
      "gen_ai.request.model": "gemini-test",
      "gen_ai.token.type": "input",
    });
    expect(byType.input!.value.buckets.boundaries).toEqual([...GEN_AI_TOKEN_USAGE_BUCKETS]);

    const duration = m.get(GEN_AI_METRICS.operationDuration.name) as HistogramMetricData;
    expect(duration.descriptor.unit).toBe("s");
    expect(duration.dataPoints[0]!.value.sum).toBe(1.25);

    const calls = m.get("llm.calls")!;
    expect(calls.dataPointType).toBe(DataPointType.SUM);
    expect(calls.dataPoints[0]!.attributes).toMatchObject({
      provider: "gemini",
      finish_reason: "stop",
    });
  });

  it("reuses one instrument per name and carries labels as attributes", async () => {
    const { reader, metrics } = setup();
    recordTool({ metrics, tool: "search", durationMs: 12, ok: false });
    recordTool({ metrics, tool: "search", durationMs: 8, ok: true });
    const m = await collect(reader);
    const calls = m.get("tool.calls")!;
    expect(calls.dataPoints).toHaveLength(1);
    expect(calls.dataPoints[0]!.value).toBe(2);
    expect(calls.dataPoints[0]!.attributes).toEqual({ tool: "search" });
    expect(m.get("tool.errors")!.dataPoints[0]!.value).toBe(1);
    expect(m.get("tool.latency.ms")!.descriptor.unit).toBe("ms");
  });
});
