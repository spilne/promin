// ---------------------------------------------------------------------------
// PrometheusRegistry — a dependency-free, in-process meter that renders the
// Prometheus text exposition format (version 0.0.4).
//
// It implements the structural `OtelMeterLike`, so every promin metrics
// adapter (agent GenAI / llm / tool metrics, workflow metrics, Zorya's HTTP
// metrics) records into it directly. Names follow the OpenTelemetry →
// Prometheus mapping: dots become underscores, the unit becomes a suffix
// (`s` → `_seconds`, `{token}` is dropped), counters end in `_total`.
// Counters and histograms are cumulative since process start; gauges are
// read from their callbacks at scrape time.
// ---------------------------------------------------------------------------

import type {
  OtelCounterLike,
  OtelHistogramLike,
  OtelMeterLike,
  OtelMetricAttributes,
  OtelMetricOptions,
  OtelObservableCallback,
  OtelObservableGaugeLike,
} from "@promin/workflow/otel";

/** `Content-Type` of the exposition. */
export const PROMETHEUS_CONTENT_TYPE = "text/plain; version=0.0.4; charset=utf-8";

/** The OpenTelemetry SDK's default explicit histogram buckets. */
const DEFAULT_BUCKETS: ReadonlyArray<number> = [
  0, 5, 10, 25, 50, 75, 100, 250, 500, 750, 1000, 2500, 5000, 7500, 10000,
];

const UNIT_SUFFIXES: Readonly<Record<string, string>> = {
  s: "seconds",
  ms: "milliseconds",
  us: "microseconds",
  ns: "nanoseconds",
  min: "minutes",
  h: "hours",
  By: "bytes",
  KiBy: "kibibytes",
  MiBy: "mebibytes",
  "1": "ratio",
  "%": "percent",
};

interface Series<V> {
  readonly labels: OtelMetricAttributes;
  value: V;
}

interface HistogramValue {
  readonly counts: number[];
  sum: number;
  count: number;
}

type Instrument =
  | { readonly kind: "counter"; readonly meta: Meta; readonly series: Map<string, Series<number>> }
  | {
      readonly kind: "histogram";
      readonly meta: Meta;
      readonly buckets: ReadonlyArray<number>;
      readonly series: Map<string, Series<HistogramValue>>;
    }
  | {
      readonly kind: "gauge";
      readonly meta: Meta;
      readonly callbacks: Set<OtelObservableCallback>;
    };

interface Meta {
  readonly name: string;
  readonly help?: string;
}

/** Prometheus metric name for an OpenTelemetry instrument name and unit. */
export function prometheusMetricName(params: {
  readonly name: string;
  readonly unit?: string;
  readonly counter?: boolean;
}): string {
  let name = sanitizeName(params.name);
  const unit = params.unit;
  if (unit && !(unit.startsWith("{") && unit.endsWith("}"))) {
    const suffix = UNIT_SUFFIXES[unit] ?? sanitizeName(unit).toLowerCase();
    const raw = sanitizeName(unit).toLowerCase();
    if (suffix && !name.endsWith(`_${suffix}`) && !name.endsWith(`_${raw}`)) {
      name = `${name}_${suffix}`;
    }
  }
  if (params.counter && !name.endsWith("_total")) name = `${name}_total`;
  return name;
}

function sanitizeName(name: string): string {
  const cleaned = name.replace(/[^a-zA-Z0-9_:]/g, "_").replace(/_{2,}/g, "_");
  return /^[0-9]/.test(cleaned) ? `_${cleaned}` : cleaned;
}

function sanitizeLabel(name: string): string {
  const cleaned = name.replace(/[^a-zA-Z0-9_]/g, "_");
  return /^[0-9]/.test(cleaned) ? `_${cleaned}` : cleaned;
}

function escapeLabelValue(value: string): string {
  return value.replace(/\\/g, "\\\\").replace(/\n/g, "\\n").replace(/"/g, '\\"');
}

function escapeHelp(value: string): string {
  return value.replace(/\\/g, "\\\\").replace(/\n/g, "\\n");
}

function formatValue(value: number): string {
  if (Number.isNaN(value)) return "NaN";
  if (value === Number.POSITIVE_INFINITY) return "+Inf";
  if (value === Number.NEGATIVE_INFINITY) return "-Inf";
  return String(value);
}

function labelKey(labels: OtelMetricAttributes | undefined): string {
  if (!labels) return "";
  return JSON.stringify(Object.entries(labels).sort(([a], [b]) => (a < b ? -1 : a > b ? 1 : 0)));
}

function formatLabels(labels: OtelMetricAttributes, extra?: readonly [string, string]): string {
  const parts = Object.entries(labels).map(
    ([k, v]) => `${sanitizeLabel(k)}="${escapeLabelValue(String(v))}"`,
  );
  if (extra) parts.push(`${extra[0]}="${escapeLabelValue(extra[1])}"`);
  return parts.length === 0 ? "" : `{${parts.join(",")}}`;
}

export interface PrometheusRegistryOptions {
  /** A gauge callback failed during a scrape. Default: ignored (the gauge reports nothing). */
  readonly onError?: (error: unknown) => void;
}

/** An in-process meter whose state `render()` exposes in Prometheus text format. */
export class PrometheusRegistry implements OtelMeterLike {
  private readonly instruments = new Map<string, Instrument>();
  private readonly onError?: (error: unknown) => void;

  constructor(options: PrometheusRegistryOptions = {}) {
    if (options.onError) this.onError = options.onError;
  }

  createCounter(name: string, options?: OtelMetricOptions): OtelCounterLike {
    const instrument = this.register(name, () => ({
      kind: "counter",
      meta: this.meta({ name, options, counter: true }),
      series: new Map(),
    }));
    if (instrument.kind !== "counter") return { add: () => {} };
    return {
      add: (value, labels) => {
        if (!(value >= 0)) return; // counters only go up
        const key = labelKey(labels);
        const series = instrument.series.get(key);
        if (series) series.value += value;
        else instrument.series.set(key, { labels: { ...labels }, value });
      },
    };
  }

  createHistogram(name: string, options?: OtelMetricOptions): OtelHistogramLike {
    const buckets = [...(options?.advice?.explicitBucketBoundaries ?? DEFAULT_BUCKETS)].sort(
      (a, b) => a - b,
    );
    const instrument = this.register(name, () => ({
      kind: "histogram",
      meta: this.meta({ name, options }),
      buckets,
      series: new Map(),
    }));
    if (instrument.kind !== "histogram") return { record: () => {} };
    return {
      record: (value, labels) => {
        if (Number.isNaN(value)) return;
        const key = labelKey(labels);
        let series = instrument.series.get(key);
        if (!series) {
          series = {
            labels: { ...labels },
            value: { counts: instrument.buckets.map(() => 0), sum: 0, count: 0 },
          };
          instrument.series.set(key, series);
        }
        const index = instrument.buckets.findIndex((bound) => value <= bound);
        if (index >= 0) series.value.counts[index]! += 1;
        series.value.sum += value;
        series.value.count += 1;
      },
    };
  }

  createObservableGauge(name: string, options?: OtelMetricOptions): OtelObservableGaugeLike {
    const instrument = this.register(name, () => ({
      kind: "gauge",
      meta: this.meta({ name, options }),
      callbacks: new Set(),
    }));
    if (instrument.kind !== "gauge") return { addCallback: () => {}, removeCallback: () => {} };
    return {
      addCallback: (callback) => void instrument.callbacks.add(callback),
      removeCallback: (callback) => void instrument.callbacks.delete(callback),
    };
  }

  /** The exposition: every instrument with at least one series, gauges read now. */
  async render(): Promise<string> {
    const lines: string[] = [];
    for (const instrument of this.instruments.values()) {
      const { name, help } = instrument.meta;
      const header = (type: string) => {
        if (help) lines.push(`# HELP ${name} ${escapeHelp(help)}`);
        lines.push(`# TYPE ${name} ${type}`);
      };
      if (instrument.kind === "counter") {
        if (instrument.series.size === 0) continue;
        header("counter");
        for (const s of instrument.series.values()) {
          lines.push(`${name}${formatLabels(s.labels)} ${formatValue(s.value)}`);
        }
      } else if (instrument.kind === "histogram") {
        if (instrument.series.size === 0) continue;
        header("histogram");
        for (const s of instrument.series.values()) {
          let cumulative = 0;
          instrument.buckets.forEach((bound, i) => {
            cumulative += s.value.counts[i]!;
            lines.push(
              `${name}_bucket${formatLabels(s.labels, ["le", formatValue(bound)])} ${cumulative}`,
            );
          });
          lines.push(`${name}_bucket${formatLabels(s.labels, ["le", "+Inf"])} ${s.value.count}`);
          lines.push(`${name}_sum${formatLabels(s.labels)} ${formatValue(s.value.sum)}`);
          lines.push(`${name}_count${formatLabels(s.labels)} ${s.value.count}`);
        }
      } else {
        const observed = new Map<string, Series<number>>();
        for (const callback of instrument.callbacks) {
          try {
            await callback({
              observe: (value, labels) => {
                observed.set(labelKey(labels), { labels: { ...labels }, value });
              },
            });
          } catch (error) {
            this.onError?.(error);
          }
        }
        if (observed.size === 0) continue;
        header("gauge");
        for (const s of observed.values()) {
          lines.push(`${name}${formatLabels(s.labels)} ${formatValue(s.value)}`);
        }
      }
    }
    return lines.length === 0 ? "" : `${lines.join("\n")}\n`;
  }

  private meta(params: {
    readonly name: string;
    readonly options: OtelMetricOptions | undefined;
    readonly counter?: boolean;
  }): Meta {
    const description = params.options?.description;
    return {
      name: prometheusMetricName({
        name: params.name,
        ...(params.options?.unit !== undefined && { unit: params.options.unit }),
        ...(params.counter && { counter: true }),
      }),
      ...(description && { help: description }),
    };
  }

  private register(name: string, create: () => Instrument): Instrument {
    const existing = this.instruments.get(name);
    if (existing) return existing;
    const created = create();
    this.instruments.set(name, created);
    return created;
  }
}
