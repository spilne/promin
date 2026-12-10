// ---------------------------------------------------------------------------
// Metrics route — /api/metrics
//
// Computes counts per status and (if available) percentile durations across
// the currently loaded workflows. Backends with dedicated metrics stores
// (e.g. PgWorkflowMetrics) can override via ZoryaServerConfig.metrics.
// ---------------------------------------------------------------------------

import {
  WORKFLOW_STATUSES,
  hasCapability,
  type WorkflowStatus,
  type ListWorkflowsParams,
  type WorkflowStorage,
  type WorkflowSummary,
} from "@promin/workflow";
import { json } from "../router.ts";
import { NamespaceQuerySchema, type MetricsDto, type StartQueueMetricsDto } from "../api-types.ts";
import type { WorkflowStartQueue } from "@promin/workflow/distributed";
import { parseQuery } from "../request-validation.ts";

export interface MetricsProvider {
  /** Metrics over every run, or over one namespace's runs. */
  getMetrics(params?: { namespace?: string }): Promise<MetricsDto>;
}

const ALL_STATUSES = WORKFLOW_STATUSES;

export class StorageMetricsProvider implements MetricsProvider {
  private readonly storage: WorkflowStorage;

  constructor(storage: WorkflowStorage, _opts?: { pageSize?: number }) {
    this.storage = storage;
  }

  /** The lean list (`listWorkflowSummaries`) when the storage has it, else `listWorkflows`. */
  private summaryLister(): (params?: ListWorkflowsParams) => Promise<WorkflowSummary[]> {
    const storage = this.storage;
    return hasCapability(storage, "summaries")
      ? storage.listWorkflowSummaries.bind(storage)
      : storage.listWorkflows.bind(storage);
  }

  async getMetrics(params?: { namespace?: string }): Promise<MetricsDto> {
    const namespace = params?.namespace;
    const scope = namespace !== undefined ? { namespace } : {};
    const byStatus: Record<WorkflowStatus, number> = {
      pending: 0,
      running: 0,
      suspended: 0,
      completed: 0,
      failed: 0,
      compensating: 0,
      tripwire: 0,
    };

    const storage = this.storage;
    if (hasCapability(storage, "countWorkflows")) {
      // Fast path: one COUNT(*) query per status, each hitting the status index.
      const counts = await Promise.all(
        ALL_STATUSES.map((s) => storage.countWorkflows({ ...scope, status: s })),
      );
      for (let i = 0; i < ALL_STATUSES.length; i++) {
        byStatus[ALL_STATUSES[i]] = counts[i];
      }
    } else {
      // Fallback: lean scan without blob columns.
      const lister = this.summaryLister();
      let offset = 0;
      while (true) {
        const page = await lister({ ...scope, limit: 500, offset });
        if (page.length === 0) break;
        for (const w of page) byStatus[w.status] = (byStatus[w.status] ?? 0) + 1;
        if (page.length < 500) break;
        offset += page.length;
        if (offset >= 5000) break;
      }
    }

    const total = ALL_STATUSES.reduce((s, k) => s + byStatus[k], 0);

    // Duration percentiles: lean scan of completed rows only, no blob columns.
    const lister = this.summaryLister();
    // Anchored on `startedAt`: a re-run keeps the row's `createdAt` from
    // its first run, which would count the gap between runs as duration.
    const completedPage = await lister({ ...scope, status: "completed", limit: 2000 });
    const durations = completedPage
      .filter((w) => w.completedAt != null)
      .map((w) => w.completedAt!.getTime() - (w.startedAt ?? w.createdAt).getTime());

    return {
      total,
      byStatus,
      avgDurationMs: avg(durations),
      p95DurationMs: percentile(durations, 0.95),
      p99DurationMs: percentile(durations, 0.99),
    };
  }
}

/** GET /api/metrics/starts — start-queue depth per workflow and version (empty without one). */
export function getStartQueueMetrics(queue: Pick<WorkflowStartQueue, "metrics"> | undefined) {
  return async (): Promise<Response> => {
    const body: StartQueueMetricsDto = { starts: queue ? await queue.metrics() : [] };
    return json(200, body);
  };
}

export function getMetrics(provider: MetricsProvider) {
  return async (req: Request): Promise<Response> => {
    const { namespace } = parseQuery({ req, schema: NamespaceQuerySchema });
    const m = await provider.getMetrics(namespace !== undefined ? { namespace } : undefined);
    return json(200, m);
  };
}

function avg(xs: number[]): number | undefined {
  if (xs.length === 0) return undefined;
  let sum = 0;
  for (const x of xs) sum += x;
  return Math.round(sum / xs.length);
}

function percentile(xs: number[], p: number): number | undefined {
  if (xs.length === 0) return undefined;
  const sorted = [...xs].sort((a, b) => a - b);
  const idx = Math.min(sorted.length - 1, Math.floor(p * sorted.length));
  return sorted[idx];
}
