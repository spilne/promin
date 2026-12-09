// ---------------------------------------------------------------------------
// A Zorya host that sends traces and metrics to any OTLP backend.
//
// promin's packages only use `@opentelemetry/api`; the host registers the
// SDK. This file does it with the OTLP/HTTP exporters, which read the
// standard environment:
//
//   OTEL_SERVICE_NAME=zorya
//   OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4318      # collector, Tempo, Phoenix, ...
//   OTEL_EXPORTER_OTLP_HEADERS="Authorization=Basic ..."   # e.g. a Langfuse key pair
//   OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=true # opt in to prompts / responses
//
//   bun --conditions=@promin/source packages/zorya/examples/otel-host.ts
//
// Prometheus can scrape `GET /metrics` with the operator key as well.
// ---------------------------------------------------------------------------

import { context, metrics, propagation, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import { OTLPMetricExporter } from "@opentelemetry/exporter-metrics-otlp-http";
import { OTLPTraceExporter } from "@opentelemetry/exporter-trace-otlp-http";
import { detectResources, envDetector, resourceFromAttributes } from "@opentelemetry/resources";
import { MeterProvider, PeriodicExportingMetricReader } from "@opentelemetry/sdk-metrics";
import { BasicTracerProvider, BatchSpanProcessor } from "@opentelemetry/sdk-trace-base";
import {
  LocalWorkflows,
  ZoryaServer,
  createJsonLogger,
  createZoryaObservability,
} from "../src/index.ts";
import { createSqliteZoryaStack } from "../src/sqlite.ts";

// 1. The SDK: resource from OTEL_SERVICE_NAME / OTEL_RESOURCE_ATTRIBUTES,
//    async context (so request spans parent agent and workflow spans), W3C
//    propagation, OTLP exporters for spans and metrics.
const resource = resourceFromAttributes({ "service.name": "zorya" }).merge(
  detectResources({ detectors: [envDetector] }),
);
context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
propagation.setGlobalPropagator(new W3CTraceContextPropagator());
const tracerProvider = new BasicTracerProvider({
  resource,
  spanProcessors: [new BatchSpanProcessor(new OTLPTraceExporter())],
});
trace.setGlobalTracerProvider(tracerProvider);
const meterProvider = new MeterProvider({
  resource,
  readers: [new PeriodicExportingMetricReader({ exporter: new OTLPMetricExporter() })],
});
metrics.setGlobalMeterProvider(meterProvider);

// 2. One observability switch for the server, its agents and workflows.
const observability = createZoryaObservability({
  tracing: true,
  metrics: { prometheus: true },
  // captureContent: { redact: ({ text }) => text.replace(/\b\d{16}\b/g, "[card]") },
});

// 3. The runner gets the workflow tracer (spans + workflow metrics).
const stack = createSqliteZoryaStack({
  path: process.env.ZORYA_DB ?? ":memory:",
  ...(observability.workflowTracer && { tracer: observability.workflowTracer }),
});
const workflows = new LocalWorkflows({
  storage: stack.storage,
  runner: stack.runner,
  definitions: {},
});

const apiKey = process.env.ZORYA_API_KEY ?? "dev-operator-key";
const server = ZoryaServer.builder()
  .workflows(workflows)
  .apiKeys([apiKey])
  .logger(createJsonLogger())
  .observability(observability)
  .build();
const listening = server.listen({ port: Number(process.env.PORT ?? 4100) });
console.log(`zorya on :${listening.port}; metrics at /metrics (Bearer ${apiKey})`);

process.on("SIGTERM", () => {
  void (async () => {
    await server.stop();
    await Promise.all([tracerProvider.shutdown(), meterProvider.shutdown()]);
    process.exit(0);
  })();
});
