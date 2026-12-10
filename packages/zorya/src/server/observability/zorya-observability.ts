// ---------------------------------------------------------------------------
// Zorya observability — one place to turn on OpenTelemetry tracing and
// metrics for the server, its agents and its workflows.
//
// Only `@opentelemetry/api` is used: spans and metrics go to whatever SDK
// the host registered globally (`NodeSDK`, or a `BasicTracerProvider` /
// `MeterProvider` it set up), so the OTLP endpoint, sampling, resource and
// the rest of the standard `OTEL_*` environment are the host SDK's. Without
// a registered SDK the API is a no-op. `metrics.prometheus` adds an
// in-process registry served at `/metrics` that needs no SDK at all.
//
// What it wires:
//   - an HTTP server span per request (W3C `traceparent` extracted through
//     the global propagator), with `x-request-id` correlation;
//   - `http.server.request.duration`;
//   - a GenAI trace exporter and an OTel `AgentMetrics` for every resolved
//     agent (`ZoryaAgents`);
//   - `workflowTracer`: spans plus workflow metrics, for the host to pass as
//     the runner's `tracer` (the runner is built before the server);
//   - trace / span ids on the server's log lines.
// ---------------------------------------------------------------------------

import {
  ROOT_CONTEXT,
  SpanKind,
  SpanStatusCode,
  context,
  createContextKey,
  metrics as otelMetrics,
  propagation,
  trace,
  type Meter,
  type MeterProvider,
  type Span,
  type TracerProvider,
} from "@opentelemetry/api";
import {
  createOpenTelemetryAgentMetrics,
  createOpenTelemetryAgentTraceExporter,
  type AgentContentCaptureOptions,
  type AgentMetrics,
  type AgentTraceExporter,
} from "@promin/agent";
import { SystemWallClock, type WallClock, type WorkflowTracer } from "@promin/workflow";
import type { StepQueue, WorkflowStartQueue } from "@promin/workflow/distributed";
import {
  composeWorkflowTracers,
  createOpenTelemetryWorkflowMetrics,
  createOpenTelemetryWorkflowTracer,
  type OpenTelemetryWorkflowMetrics,
  type OtelCounterLike,
  type OtelHistogramLike,
  type OtelMeterLike,
  type OtelObservableCallback,
} from "@promin/workflow/otel";
import type { Logger } from "../server-config.ts";
import { PrometheusRegistry } from "./prometheus-registry.ts";
import { REQUEST_ID_HEADER, assignRequestId, matchedRouteOf } from "./request-context.ts";

/** Instrumentation scope name of Zorya's own spans and metrics. */
export const ZORYA_INSTRUMENTATION_SCOPE = "@promin/zorya";

/** Path of the Prometheus exposition. */
export const PROMETHEUS_METRICS_PATH = "/metrics";

/** Context key under which the request id travels with the active context. */
export const REQUEST_ID_CONTEXT_KEY = createContextKey("promin.request.id");

/** Bucket boundaries (seconds) of `http.server.request.duration`, per the HTTP conventions. */
const HTTP_DURATION_BUCKETS_S = [
  0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5, 10,
];

export interface ZoryaMetricsOptions {
  /**
   * Serve the metrics in Prometheus text format at `/metrics` (operator
   * plane, `usage:read`), from an in-process registry. Default false.
   */
  readonly prometheus?: boolean;
}

export interface ZoryaObservabilityOptions {
  /**
   * Trace HTTP requests, agent turns (GenAI semantic conventions) and —
   * through `workflowTracer` — workflow runs, to the global tracer provider.
   * Default false.
   */
  readonly tracing?: boolean;
  /**
   * Record HTTP, agent (GenAI) and — through `workflowTracer` — workflow
   * metrics on the global meter provider, and optionally serve them at
   * `/metrics`. Default false.
   */
  readonly metrics?: boolean | ZoryaMetricsOptions;
  /**
   * Record prompts, responses and tool payloads on agent spans. Default:
   * `OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=true`, else off.
   * Results of tools that read vault secrets are never recorded.
   */
  readonly captureContent?: boolean | AgentContentCaptureOptions;
  /** Raw thread, resource and workflow ids on spans instead of salted hashes. */
  readonly includeIdentifiers?: boolean;
  readonly identifierSalt?: string;
  /** Observe this step queue's depth and wait as workflow metrics. */
  readonly stepQueue?: Pick<StepQueue, "metrics">;
  /**
   * Observe this start queue's depth per workflow and version (worker-
   * driven runs). `ZoryaServer` passes its `QueuedWorkflows` queue.
   */
  readonly startQueue?: Pick<WorkflowStartQueue, "metrics">;
  /** Default: the global provider of `@opentelemetry/api`. */
  readonly tracerProvider?: TracerProvider;
  /** Default: the global provider of `@opentelemetry/api`. */
  readonly meterProvider?: MeterProvider;
  /**
   * Environment for `OTEL_SDK_DISABLED` (turns tracing and metrics off) and
   * `OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT`. Default: `process.env`.
   */
  readonly env?: Readonly<Record<string, string | undefined>>;
  /** Time source for request durations and the queue window. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
}

/** What `createZoryaObservability` builds; pass it to `ZoryaServer.builder().observability()`. */
export interface ZoryaObservability {
  readonly tracing: boolean;
  readonly metrics: boolean;
  readonly captureContent: boolean;
  /**
   * Spans and metrics for workflow runs. Pass it as `tracer` to the
   * runner(s) behind the server (`createWorkflowRunner`,
   * `createSqliteZoryaStack({ tracer })`, workers). Undefined when both
   * tracing and metrics are off.
   */
  readonly workflowTracer?: WorkflowTracer;
  /** Applied to every agent `ZoryaAgents` resolves that has none of its own. */
  readonly agentTraceExporter?: AgentTraceExporter;
  /** Applied to every agent `ZoryaAgents` resolves that has none of its own. */
  readonly agentMetrics?: AgentMetrics;
  /** The registry behind `/metrics`, with `metrics.prometheus`. */
  readonly prometheus?: PrometheusRegistry;
  /** Answer one request inside a server span, with request-id correlation and metrics. */
  traceRequest(params: {
    readonly request: Request;
    readonly handle: () => Promise<Response>;
  }): Promise<Response>;
  /** A logger whose lines carry the active trace and span ids. */
  correlateLogger(logger: Logger): Logger;
  /** Release gauge callbacks (the step-queue observer). */
  shutdown(): void;
}

/** True for a built `ZoryaObservability` (as opposed to its options). */
export function isZoryaObservability(
  value: ZoryaObservability | ZoryaObservabilityOptions,
): value is ZoryaObservability {
  return typeof (value as { traceRequest?: unknown }).traceRequest === "function";
}

/** The active span's ids, when a valid span is active. */
export function activeTraceIds(): { trace_id: string; span_id: string } | undefined {
  const span = trace.getActiveSpan();
  const ids = span?.spanContext();
  if (!ids || !trace.isSpanContextValid(ids)) return undefined;
  return { trace_id: ids.traceId, span_id: ids.spanId };
}

/** The request id of the active context, when a request span set one. */
export function activeRequestId(): string | undefined {
  const value = context.active().getValue(REQUEST_ID_CONTEXT_KEY);
  return typeof value === "string" ? value : undefined;
}

/** Marks a logger that adds trace ids itself (`createJsonLogger`). */
export const TRACE_AWARE_LOGGER = Symbol.for("promin.zorya.trace-aware-logger");

const HEADERS_GETTER = {
  keys: (carrier: Headers) => {
    const keys: string[] = [];
    carrier.forEach((_value, key) => keys.push(key));
    return keys;
  },
  get: (carrier: Headers, key: string) => carrier.get(key) ?? undefined,
};

function fanOutMeter(meters: ReadonlyArray<OtelMeterLike>): OtelMeterLike {
  if (meters.length === 1) return meters[0]!;
  return {
    createCounter(name, options) {
      const all: OtelCounterLike[] = meters.map((m) => m.createCounter(name, options));
      return { add: (value, attrs) => all.forEach((c) => c.add(value, attrs)) };
    },
    createHistogram(name, options) {
      const all: OtelHistogramLike[] = meters.map((m) => m.createHistogram(name, options));
      return { record: (value, attrs) => all.forEach((h) => h.record(value, attrs)) };
    },
    createObservableGauge(name, options) {
      const all = meters.map((m) => m.createObservableGauge(name, options));
      return {
        addCallback: (cb: OtelObservableCallback) => all.forEach((g) => g.addCallback(cb)),
        removeCallback: (cb: OtelObservableCallback) => all.forEach((g) => g.removeCallback(cb)),
      };
    },
  };
}

/** Build the server's observability wiring from options. */
export function createZoryaObservability(
  options: ZoryaObservabilityOptions = {},
): ZoryaObservability {
  const env = options.env ?? process.env;
  const disabled = env.OTEL_SDK_DISABLED?.toLowerCase() === "true";
  const tracingOn = options.tracing === true && !disabled;
  const metricsOn = options.metrics !== undefined && options.metrics !== false && !disabled;
  const prometheusOn =
    metricsOn && typeof options.metrics === "object" && options.metrics.prometheus === true;
  const capture =
    options.captureContent ??
    env.OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT?.toLowerCase() === "true";
  const clock = options.clock ?? SystemWallClock;
  const identity = {
    ...(options.includeIdentifiers !== undefined && {
      includeIdentifiers: options.includeIdentifiers,
    }),
    ...(options.identifierSalt !== undefined && { identifierSalt: options.identifierSalt }),
  };

  const tracerProvider = options.tracerProvider ?? trace.getTracerProvider();
  const tracer = tracingOn ? tracerProvider.getTracer(ZORYA_INSTRUMENTATION_SCOPE) : undefined;
  const prometheus = prometheusOn ? new PrometheusRegistry() : undefined;
  const meterFor = (scope: string): OtelMeterLike => {
    const meter: Meter = (options.meterProvider ?? otelMetrics.getMeterProvider()).getMeter(scope);
    return prometheus ? fanOutMeter([meter, prometheus]) : meter;
  };

  const agentTraceExporter = tracingOn
    ? createOpenTelemetryAgentTraceExporter({
        tracer: tracerProvider.getTracer("@promin/agent"),
        ...identity,
        ...(capture !== false && { captureContent: capture }),
        parentContext: (ctx) =>
          ctx.traceparent === undefined
            ? undefined
            : propagation.extract(ROOT_CONTEXT, { traceparent: ctx.traceparent }),
      })
    : undefined;
  const agentMetrics = metricsOn
    ? createOpenTelemetryAgentMetrics({ meter: meterFor("@promin/agent") })
    : undefined;

  let workflowMetrics: OpenTelemetryWorkflowMetrics | undefined;
  if (metricsOn) {
    workflowMetrics = createOpenTelemetryWorkflowMetrics({
      meter: meterFor("@promin/workflow"),
      clock,
      ...(options.stepQueue && { stepQueue: options.stepQueue }),
      ...(options.startQueue && { startQueue: options.startQueue }),
    });
  }
  const workflowSpans = tracingOn
    ? createOpenTelemetryWorkflowTracer({
        tracer: tracerProvider.getTracer("@promin/workflow"),
        api: { trace, context, propagation, ROOT_CONTEXT },
        ...identity,
      })
    : undefined;
  const workflowTracer =
    workflowSpans || workflowMetrics
      ? composeWorkflowTracers([workflowSpans, workflowMetrics])
      : undefined;

  const requestDuration = metricsOn
    ? meterFor(ZORYA_INSTRUMENTATION_SCOPE).createHistogram("http.server.request.duration", {
        unit: "s",
        description: "Duration of HTTP server requests.",
        advice: { explicitBucketBoundaries: HTTP_DURATION_BUCKETS_S },
      })
    : undefined;

  const finish = (params: {
    readonly request: Request;
    readonly requestId: string;
    readonly startedAt: number;
    readonly status: number;
    readonly span?: Span;
  }): void => {
    const route = matchedRouteOf(params.request);
    if (params.span) {
      params.span.setAttribute("http.response.status_code", params.status);
      if (route !== undefined) {
        params.span.setAttribute("http.route", route);
        params.span.updateName(`${params.request.method} ${route}`);
      }
      if (params.status >= 500) params.span.setStatus({ code: SpanStatusCode.ERROR });
    }
    requestDuration?.record((clock.currentTimeMs() - params.startedAt) / 1000, {
      "http.request.method": params.request.method,
      "http.response.status_code": params.status,
      ...(route !== undefined && { "http.route": route }),
    });
  };

  const echo = (response: Response, requestId: string): Response => {
    try {
      response.headers.set(REQUEST_ID_HEADER, requestId);
    } catch {
      // Immutable headers (a redirect, a proxied response): keep it as is.
    }
    return response;
  };

  return {
    tracing: tracingOn,
    metrics: metricsOn,
    captureContent: capture !== false,
    ...(workflowTracer && { workflowTracer }),
    ...(agentTraceExporter && { agentTraceExporter }),
    ...(agentMetrics && { agentMetrics }),
    ...(prometheus && { prometheus }),

    async traceRequest({ request, handle }) {
      const requestId = assignRequestId(request);
      const startedAt = clock.currentTimeMs();
      if (!tracer) {
        const response = await handle();
        finish({ request, requestId, startedAt, status: response.status });
        return echo(response, requestId);
      }
      const parent = propagation
        .extract(context.active(), request.headers, HEADERS_GETTER)
        .setValue(REQUEST_ID_CONTEXT_KEY, requestId);
      let path = request.url;
      try {
        path = new URL(request.url).pathname;
      } catch {
        // keep the raw url
      }
      return tracer.startActiveSpan(
        request.method,
        {
          kind: SpanKind.SERVER,
          attributes: {
            "http.request.method": request.method,
            "url.path": path,
            "promin.request.id": requestId,
          },
        },
        parent,
        async (span) => {
          try {
            const response = await handle();
            finish({ request, requestId, startedAt, status: response.status, span });
            return echo(response, requestId);
          } catch (error) {
            span.recordException(error instanceof Error ? error : String(error));
            finish({ request, requestId, startedAt, status: 500, span });
            throw error;
          } finally {
            span.end();
          }
        },
      );
    },

    correlateLogger(logger) {
      if (!tracingOn || (logger as { [TRACE_AWARE_LOGGER]?: true })[TRACE_AWARE_LOGGER]) {
        return logger;
      }
      const withIds = (args: unknown[]): unknown[] => {
        const ids = activeTraceIds();
        if (!ids) return args;
        const requestId = activeRequestId();
        return [...args, { ...ids, ...(requestId !== undefined && { request_id: requestId }) }];
      };
      return {
        log: (message, ...args) => logger.log(message, ...withIds(args)),
        warn: (message, ...args) => logger.warn(message, ...withIds(args)),
        error: (message, ...args) => logger.error(message, ...withIds(args)),
      };
    },

    shutdown() {
      workflowMetrics?.shutdown();
    },
  };
}

/**
 * A `Logger` that writes one JSON object per line: `time`, `level`, `msg`,
 * extra `args` (errors as name / message / stack), and `trace_id`,
 * `span_id` and `request_id` when a request span is active.
 */
export function createJsonLogger(
  params: {
    /** Line sink. Default: `process.stdout` (warn / error to `process.stderr`). */
    readonly write?: (line: string, level: "info" | "warn" | "error") => void;
    readonly clock?: WallClock;
  } = {},
): Logger {
  const clock = params.clock ?? SystemWallClock;
  const write =
    params.write ??
    ((line: string, level: "info" | "warn" | "error") =>
      void (level === "info" ? process.stdout : process.stderr).write(`${line}\n`));
  const serialize = (value: unknown): unknown =>
    value instanceof Error
      ? { name: value.name, message: value.message, stack: value.stack }
      : value;
  const emit = (level: "info" | "warn" | "error", message: string, args: unknown[]) => {
    const ids = activeTraceIds();
    const requestId = activeRequestId();
    const entry = {
      time: new Date(clock.currentTimeMs()).toISOString(),
      level,
      msg: message,
      ...(args.length > 0 && { args: args.map(serialize) }),
      ...ids,
      ...(requestId !== undefined && { request_id: requestId }),
    };
    let line: string;
    try {
      line = JSON.stringify(entry);
    } catch {
      line = JSON.stringify({ ...entry, args: args.map((a) => String(a)) });
    }
    write(line, level);
  };
  return Object.assign(
    {
      log: (message: string, ...args: unknown[]) => emit("info", message, args),
      warn: (message: string, ...args: unknown[]) => emit("warn", message, args),
      error: (message: string, ...args: unknown[]) => emit("error", message, args),
    },
    { [TRACE_AWARE_LOGGER]: true as const },
  );
}
