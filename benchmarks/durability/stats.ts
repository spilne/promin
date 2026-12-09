// ---------------------------------------------------------------------------
// Latency summaries for the durability benchmark.
// ---------------------------------------------------------------------------

/** Summary of a latency sample set, in milliseconds. */
export interface LatencySummary {
  readonly n: number;
  readonly p50: number;
  readonly p95: number;
  readonly p99: number;
  readonly mean: number;
  readonly min: number;
  readonly max: number;
}

/** Nearest-rank percentile of an ascending array. */
export function percentile(params: { sorted: readonly number[]; p: number }): number {
  const { sorted, p } = params;
  if (sorted.length === 0) return Number.NaN;
  const rank = Math.ceil((p / 100) * sorted.length) - 1;
  return sorted[Math.min(sorted.length - 1, Math.max(0, rank))]!;
}

const round = (n: number): number => Math.round(n * 1000) / 1000;

export function summarize(samples: readonly number[]): LatencySummary {
  const sorted = [...samples].sort((a, b) => a - b);
  const mean = sorted.reduce((sum, x) => sum + x, 0) / Math.max(1, sorted.length);
  return {
    n: sorted.length,
    p50: round(percentile({ sorted, p: 50 })),
    p95: round(percentile({ sorted, p: 95 })),
    p99: round(percentile({ sorted, p: 99 })),
    mean: round(mean),
    min: round(sorted[0] ?? Number.NaN),
    max: round(sorted[sorted.length - 1] ?? Number.NaN),
  };
}

/** Times `fn` `samples` times after `warmup` untimed calls; `fn(i)` gets the sample index. */
export async function sampleLatency(params: {
  readonly samples: number;
  readonly warmup: number;
  readonly fn: (i: number) => Promise<number | void>;
}): Promise<LatencySummary> {
  for (let i = 0; i < params.warmup; i++) await params.fn(-1 - i);
  const out: number[] = [];
  for (let i = 0; i < params.samples; i++) {
    const start = performance.now();
    const reported = await params.fn(i);
    // A scenario that has untimed setup inside `fn` reports its own duration.
    out.push(typeof reported === "number" ? reported : performance.now() - start);
  }
  return summarize(out);
}
