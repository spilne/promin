// ---------------------------------------------------------------------------
// Zorya observability end to end: request spans with traceparent and
// x-request-id correlation, the auth-gated Prometheus endpoint, workflow
// metrics through `workflowTracer`, agent wiring, env switches, and trace
// ids on log lines.
// ---------------------------------------------------------------------------

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { SpanKind, context, propagation, trace } from "@opentelemetry/api";
import { AsyncLocalStorageContextManager } from "@opentelemetry/context-async-hooks";
import { W3CTraceContextPropagator } from "@opentelemetry/core";
import {
  BasicTracerProvider,
  InMemorySpanExporter,
  SimpleSpanProcessor,
} from "@opentelemetry/sdk-trace-base";
import { MeterProvider } from "@opentelemetry/sdk-metrics";
import { InMemoryWorkflowStorage, createWorkflowRunner, workflow } from "@promin/workflow";
import { succeed } from "@spilne/perfect-core";
import { errorResponse } from "../../router.ts";
import type { Logger } from "../../server-config.ts";
import { ZoryaServer } from "../../server.ts";
import { LocalWorkflows } from "../../services/workflows/local-workflows.ts";
import { assignRequestId } from "../request-context.ts";
import {
  createJsonLogger,
  createZoryaObservability,
  type ZoryaObservabilityOptions,
} from "../zorya-observability.ts";

const API_KEY = "operator-key";
const TRACE_ID = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT_SPAN_ID = "00f067aa0ba902b7";

const quietLogger: Logger = { log: () => {}, warn: () => {}, error: () => {} };

beforeAll(() => {
  context.setGlobalContextManager(new AsyncLocalStorageContextManager().enable());
  propagation.setGlobalPropagator(new W3CTraceContextPropagator());
});
afterAll(() => {
  context.disable();
  propagation.disable();
});

function setup(options: ZoryaObservabilityOptions = {}) {
  const spans = new InMemorySpanExporter();
  const tracerProvider = new BasicTracerProvider({
    spanProcessors: [new SimpleSpanProcessor(spans)],
  });
  const observability = createZoryaObservability({
    tracing: true,
    metrics: { prometheus: true },
    tracerProvider,
    meterProvider: new MeterProvider(),
    env: {},
    ...options,
  });
  const storage = new InMemoryWorkflowStorage();
  const runner = createWorkflowRunner({
    storage,
    ...(observability.workflowTracer && { tracer: observability.workflowTracer }),
  });
  const server = ZoryaServer.builder()
    .workflows(
      new LocalWorkflows({
        storage,
        runner,
        definitions: {},
        sleepScanIntervalMs: 0,
        signalScanIntervalMs: 0,
      }),
    )
    .apiKeys([API_KEY])
    .logger(quietLogger)
    .observability(observability)
    .build();
  return { spans, observability, server, runner };
}

describe("Zorya observability — requests", () => {
  it("wraps a request in a SERVER span that joins the caller's trace and carries the request id", async () => {
    const { server, spans } = setup();
    const response = await server.handle(
      new Request("http://zorya.test/api/health", {
        headers: {
          traceparent: `00-${TRACE_ID}-${PARENT_SPAN_ID}-01`,
          "x-request-id": "req-123",
        },
      }),
    );
    expect(response.status).toBe(200);
    expect(response.headers.get("x-request-id")).toBe("req-123");

    const [span] = spans.getFinishedSpans();
    expect(span!.name).toBe("GET /api/health");
    expect(span!.kind).toBe(SpanKind.SERVER);
    expect(span!.spanContext().traceId).toBe(TRACE_ID);
    expect(span!.parentSpanContext?.spanId).toBe(PARENT_SPAN_ID);
    expect(span!.attributes).toMatchObject({
      "http.request.method": "GET",
      "http.route": "/api/health",
      "url.path": "/api/health",
      "http.response.status_code": 200,
      "promin.request.id": "req-123",
    });
  });

  it("mints a request id when the caller sends none or a malformed one", async () => {
    const { server } = setup();
    const response = await server.handle(
      new Request("http://zorya.test/api/health", { headers: { "x-request-id": "bad id\n" } }),
    );
    expect(response.headers.get("x-request-id")).toMatch(/^[0-9a-f-]{36}$/);
  });

  it("logs an unhandled error under the request's correlation id", async () => {
    const request = new Request("http://zorya.test/x", { headers: { "x-request-id": "req-9" } });
    assignRequestId(request);
    const lines: string[] = [];
    const response = errorResponse({
      err: new Error("boom"),
      req: request,
      logger: { error: (message) => lines.push(message) },
    });
    expect(await response.json()).toEqual({ error: "internal_error", requestId: "req-9" });
    expect(lines[0]).toContain("requestId=req-9");
  });
});

describe("Zorya observability — metrics", () => {
  it("serves /metrics on the operator plane only", async () => {
    const { server } = setup();
    const anonymous = await server.handle(new Request("http://zorya.test/metrics"));
    expect(anonymous.status).toBe(401);
    const scraped = await server.handle(
      new Request("http://zorya.test/metrics", {
        headers: { authorization: `Bearer ${API_KEY}` },
      }),
    );
    expect(scraped.status).toBe(200);
    expect(scraped.headers.get("content-type")).toBe("text/plain; version=0.0.4; charset=utf-8");
    // The 401 above was itself a request.
    expect(await scraped.text()).toContain(
      'http_server_request_duration_seconds_count{http_request_method="GET",http_response_status_code="401"} 1',
    );
  });

  it("records workflow runs through workflowTracer", async () => {
    const { server, runner, spans } = setup();
    const wf = workflow<number>({ name: "nightly" })
      .step("a", () => succeed(1))
      .build();
    await runner.run({ workflow: wf, workflowId: "w1", input: 0 });
    const body = await (
      await server.handle(
        new Request("http://zorya.test/metrics", {
          headers: { authorization: `Bearer ${API_KEY}` },
        }),
      )
    ).text();
    expect(body).toContain('promin_workflow_runs_started_total{promin_workflow_name="nightly"} 1');
    expect(body).toContain(
      'promin_workflow_runs_completed_total{promin_workflow_name="nightly"} 1',
    );
    expect(body).toContain("# TYPE promin_workflow_step_duration_seconds histogram");
    expect(spans.getFinishedSpans().map((s) => s.name)).toContain("workflow.run nightly");
  });

  it("is not mounted without prometheus", async () => {
    const { server } = setup({ metrics: true });
    const response = await server.handle(
      new Request("http://zorya.test/metrics", {
        headers: { authorization: `Bearer ${API_KEY}` },
      }),
    );
    expect(response.status).toBe(404);
  });
});

describe("Zorya observability — switches", () => {
  it("is off unless asked, and OTEL_SDK_DISABLED turns everything off", () => {
    const none = createZoryaObservability({ env: {} });
    expect([none.tracing, none.metrics, none.workflowTracer, none.agentTraceExporter]).toEqual([
      false,
      false,
      undefined,
      undefined,
    ]);
    const disabled = createZoryaObservability({
      tracing: true,
      metrics: true,
      env: { OTEL_SDK_DISABLED: "true" },
    });
    expect([disabled.tracing, disabled.metrics]).toEqual([false, false]);
  });

  it("captures agent content only on request, honoring the GenAI capture env var", () => {
    expect(
      createZoryaObservability({ tracing: true, env: {} }).agentTraceExporter?.captureContent,
    ).toBe(undefined);
    const fromEnv = createZoryaObservability({
      tracing: true,
      env: { OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT: "true" },
    });
    expect(fromEnv.captureContent).toBe(true);
    expect(fromEnv.agentTraceExporter?.captureContent).toBe(true);
    const explicitOff = createZoryaObservability({
      tracing: true,
      captureContent: false,
      env: { OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT: "true" },
    });
    expect(explicitOff.captureContent).toBe(false);
  });

  it("gives agents a GenAI trace exporter and an OTel metrics sink", () => {
    const { observability } = setup();
    expect(observability.agentTraceExporter).toBeDefined();
    expect(observability.agentMetrics).toBeDefined();
  });
});

describe("Zorya observability — log correlation", () => {
  it("adds trace and span ids (and the request id) to log lines inside a request span", async () => {
    const tracerProvider = new BasicTracerProvider();
    const observability = createZoryaObservability({ tracing: true, tracerProvider, env: {} });
    const seen: unknown[][] = [];
    const logger = observability.correlateLogger({
      log: (...args) => seen.push(args),
      warn: () => {},
      error: () => {},
    });
    const jsonLines: string[] = [];
    const json = createJsonLogger({ write: (line) => jsonLines.push(line) });
    // A JSON logger already adds the ids: it is not wrapped.
    expect(observability.correlateLogger(json)).toBe(json);

    logger.log("outside");
    await observability.traceRequest({
      request: new Request("http://zorya.test/api/x", { headers: { "x-request-id": "r-1" } }),
      handle: async () => {
        logger.log("inside", 1);
        json.log("inside json");
        return new Response("ok");
      },
    });
    expect(seen[0]).toEqual(["outside"]);
    const [message, arg, ids] = seen[1] as [string, number, Record<string, string>];
    expect([message, arg]).toEqual(["inside", 1]);
    expect(ids.trace_id).toMatch(/^[0-9a-f]{32}$/);
    expect(ids.span_id).toMatch(/^[0-9a-f]{16}$/);
    expect(ids.request_id).toBe("r-1");
    const entry = JSON.parse(jsonLines[0]!);
    expect(entry).toMatchObject({ level: "info", msg: "inside json", request_id: "r-1" });
    expect(entry.trace_id).toBe(ids.trace_id);
    expect(trace.getActiveSpan()).toBeUndefined();
  });
});
