import { describe, expect, it } from "bun:test";
import { PrometheusRegistry, prometheusMetricName } from "../prometheus-registry.ts";

describe("prometheusMetricName", () => {
  it("maps OpenTelemetry names and units to Prometheus conventions", () => {
    expect(prometheusMetricName({ name: "gen_ai.client.operation.duration", unit: "s" })).toBe(
      "gen_ai_client_operation_duration_seconds",
    );
    expect(prometheusMetricName({ name: "gen_ai.client.token.usage", unit: "{token}" })).toBe(
      "gen_ai_client_token_usage",
    );
    expect(
      prometheusMetricName({ name: "promin.workflow.runs.started", unit: "{run}", counter: true }),
    ).toBe("promin_workflow_runs_started_total");
    // A name that already ends in its unit is not suffixed again.
    expect(prometheusMetricName({ name: "llm.latency.ms", unit: "ms" })).toBe("llm_latency_ms");
  });
});

describe("PrometheusRegistry — text exposition", () => {
  it("renders counters, histograms and gauges in the 0.0.4 text format", async () => {
    const registry = new PrometheusRegistry();
    const calls = registry.createCounter("tool.calls", {
      unit: "{call}",
      description: "Tool calls.",
    });
    calls.add(2, { tool: "search", "gen_ai.provider.name": "openai" });
    calls.add(1, { "gen_ai.provider.name": "openai", tool: "search" });
    calls.add(-5, { tool: "search" }); // counters never go down

    const duration = registry.createHistogram("http.server.request.duration", {
      unit: "s",
      description: "Duration of HTTP server requests.",
      advice: { explicitBucketBoundaries: [0.1, 1] },
    });
    duration.record(0.05, { "http.route": "/api/runs/:id" });
    duration.record(0.5, { "http.route": "/api/runs/:id" });
    duration.record(3, { "http.route": "/api/runs/:id" });

    const depth = registry.createObservableGauge("promin.workflow.queue.pending", {
      unit: "{task}",
    });
    depth.addCallback(async (result) => result.observe(7));

    expect(await registry.render()).toBe(
      [
        "# HELP tool_calls_total Tool calls.",
        "# TYPE tool_calls_total counter",
        'tool_calls_total{tool="search",gen_ai_provider_name="openai"} 3',
        "# HELP http_server_request_duration_seconds Duration of HTTP server requests.",
        "# TYPE http_server_request_duration_seconds histogram",
        'http_server_request_duration_seconds_bucket{http_route="/api/runs/:id",le="0.1"} 1',
        'http_server_request_duration_seconds_bucket{http_route="/api/runs/:id",le="1"} 2',
        'http_server_request_duration_seconds_bucket{http_route="/api/runs/:id",le="+Inf"} 3',
        'http_server_request_duration_seconds_sum{http_route="/api/runs/:id"} 3.55',
        'http_server_request_duration_seconds_count{http_route="/api/runs/:id"} 3',
        "# TYPE promin_workflow_queue_pending gauge",
        "promin_workflow_queue_pending 7",
        "",
      ].join("\n"),
    );
  });

  it("escapes label values and help text, and skips instruments with no data", async () => {
    const registry = new PrometheusRegistry();
    registry.createCounter("unused");
    registry
      .createCounter("events", { description: 'multi\nline \\ "help"' })
      .add(1, { reason: 'a "quoted"\nvalue \\' });
    expect(await registry.render()).toBe(
      [
        '# HELP events_total multi\\nline \\\\ "help"',
        "# TYPE events_total counter",
        'events_total{reason="a \\"quoted\\"\\nvalue \\\\"} 1',
        "",
      ].join("\n"),
    );
  });

  it("returns the same instrument for a repeated name and reports failing gauges", async () => {
    const errors: unknown[] = [];
    const registry = new PrometheusRegistry({ onError: (e) => errors.push(e) });
    registry.createCounter("hits").add(1);
    registry.createCounter("hits").add(2);
    const gauge = registry.createObservableGauge("broken");
    gauge.addCallback(() => {
      throw new Error("storage down");
    });
    expect(await registry.render()).toBe("# TYPE hits_total counter\nhits_total 3\n");
    expect(errors).toHaveLength(1);
  });
});
