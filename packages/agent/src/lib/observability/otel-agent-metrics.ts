// ---------------------------------------------------------------------------
// `AgentMetrics` over an OpenTelemetry meter. Every counter and histogram the
// agent runtime records (`llm.*`, `tool.*`, `approval.*` and the GenAI
// `gen_ai.client.*` metrics) becomes an instrument on the meter, with its
// unit, description and bucket boundaries from `PROMIN_AGENT_METRICS`.
//
// Structural types only: pass `metrics.getMeter("@promin/agent")` from
// `@opentelemetry/api`.
// ---------------------------------------------------------------------------

import type { OtelCounterLike, OtelHistogramLike, OtelMeterLike } from "@promin/workflow/otel";
import type { AgentMetrics, Counter, Histogram } from "../metrics/types.ts";
import { PROMIN_AGENT_METRICS, type MetricSpec } from "./gen-ai-conventions.ts";

export interface OpenTelemetryAgentMetricsOptions {
  /** `metrics.getMeter("@promin/agent")` from `@opentelemetry/api`. */
  readonly meter: OtelMeterLike;
  /** Units, descriptions and buckets for names beyond `PROMIN_AGENT_METRICS`. */
  readonly specs?: Readonly<Record<string, MetricSpec>>;
}

/** Build an `AgentMetrics` that records on an OpenTelemetry meter. */
export function createOpenTelemetryAgentMetrics(
  options: OpenTelemetryAgentMetricsOptions,
): AgentMetrics {
  const counters = new Map<string, Counter>();
  const histograms = new Map<string, Histogram>();
  const optionsFor = (name: string) => {
    const spec = options.specs?.[name] ?? PROMIN_AGENT_METRICS[name];
    if (!spec) return undefined;
    return {
      unit: spec.unit,
      description: spec.description,
      ...(spec.buckets && { advice: { explicitBucketBoundaries: [...spec.buckets] } }),
    };
  };
  return {
    counter(name) {
      let counter = counters.get(name);
      if (!counter) {
        const instrument: OtelCounterLike = options.meter.createCounter(name, optionsFor(name));
        counter = { inc: (value = 1, labels) => instrument.add(value, labels && { ...labels }) };
        counters.set(name, counter);
      }
      return counter;
    },
    histogram(name) {
      let histogram = histograms.get(name);
      if (!histogram) {
        const instrument: OtelHistogramLike = options.meter.createHistogram(name, optionsFor(name));
        histogram = {
          observe: (value, labels) => instrument.record(value, labels && { ...labels }),
        };
        histograms.set(name, histogram);
      }
      return histogram;
    },
  };
}
