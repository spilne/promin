// ---------------------------------------------------------------------------
// @promin/workflow/otel — OpenTelemetry adapters: spans for `WorkflowTracer`
// and workflow metrics on a meter.
//
// Structural types only: no `@opentelemetry/*` import, so the package has no
// OpenTelemetry dependency. Pass `@opentelemetry/api`'s tracer, meter and
// namespace.
// ---------------------------------------------------------------------------

export {
  createOpenTelemetryWorkflowTracer,
  type OpenTelemetryWorkflowTracerOptions,
  type OtelApiLike,
  type OtelAttributeValue,
  type OtelSpanLike,
  type OtelTracerLike,
} from "./lib/tracing/otel-workflow-tracer.ts";
export {
  createOpenTelemetryWorkflowMetrics,
  PROMIN_WORKFLOW_METRICS,
  PROMIN_WORKFLOW_METRIC_ATTRIBUTES,
  WORKFLOW_DURATION_BUCKETS_S,
  type OpenTelemetryWorkflowMetrics,
  type OpenTelemetryWorkflowMetricsOptions,
} from "./lib/tracing/otel-workflow-metrics.ts";
export type {
  OtelCounterLike,
  OtelHistogramLike,
  OtelMeterLike,
  OtelMetricAttributes,
  OtelMetricOptions,
  OtelObservableCallback,
  OtelObservableGaugeLike,
  OtelObservableResultLike,
} from "./lib/tracing/otel-metrics.ts";
export { composeWorkflowTracers } from "./lib/durable/compose-workflow-tracers.ts";
