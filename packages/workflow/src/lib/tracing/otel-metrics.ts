// ---------------------------------------------------------------------------
// The OpenTelemetry metrics surface promin's adapters use, as structural
// types: an `@opentelemetry/api` `Meter` satisfies `OtelMeterLike`, so no
// package here depends on OpenTelemetry. Hosts pass
// `metrics.getMeter("…")` from `@opentelemetry/api` (backed by whatever SDK
// they registered), or any other meter of the same shape.
// ---------------------------------------------------------------------------

/** Attribute values a metric point may carry. */
export type OtelMetricAttributes = Record<string, string | number | boolean>;

/** Instrument metadata. `advice.explicitBucketBoundaries` sets histogram buckets. */
export interface OtelMetricOptions {
  readonly description?: string;
  readonly unit?: string;
  readonly advice?: { explicitBucketBoundaries?: number[] };
}

export interface OtelCounterLike {
  add(value: number, attributes?: OtelMetricAttributes): void;
}

export interface OtelHistogramLike {
  record(value: number, attributes?: OtelMetricAttributes): void;
}

export interface OtelObservableResultLike {
  observe(value: number, attributes?: OtelMetricAttributes): void;
}

export type OtelObservableCallback = (result: OtelObservableResultLike) => void | Promise<void>;

export interface OtelObservableGaugeLike {
  addCallback(callback: OtelObservableCallback): void;
  removeCallback(callback: OtelObservableCallback): void;
}

/** An `@opentelemetry/api` `Meter` satisfies this interface. */
export interface OtelMeterLike {
  createCounter(name: string, options?: OtelMetricOptions): OtelCounterLike;
  createHistogram(name: string, options?: OtelMetricOptions): OtelHistogramLike;
  createObservableGauge(name: string, options?: OtelMetricOptions): OtelObservableGaugeLike;
}
