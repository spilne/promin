// ---------------------------------------------------------------------------
// Live scoring API — the scorer catalog and live scores of production turns.
//
//   GET /api/evals/scorers          — every scorer kind, host judges and models, and the
//                                     live scorers agent recipes may reference
//   GET /api/evals/live/scores      — records newest first (?namespaceId ?agentId
//                                     ?agentVersion ?scorerId ?threadId ?runId ?from
//                                     ?to ?maxValue ?passed ?limit ?cursor)
//   GET /api/evals/live/aggregates  — mean / pass rate / count per bucket and scorer
//                                     (same filters, ?bucketMs)
//   GET /api/evals/live/summary     — per scorer, this week against last, with a
//                                     failing-rate alert (same filters)
//
// Which agents are scored, by which scorers and how often is the agent
// recipe's `backend.liveScoring`, written through the agent routes.
//
// Authorization (with an `authorizeScope` hook), like eval runs: reading
// scores needs `?namespaceId=` the caller may act in (and the agent, when
// it names one).
// ---------------------------------------------------------------------------

import type { SerializedModelCatalogItem } from "@promin/agent";
import {
  SCORER_CATALOG,
  type LiveScoreBucket,
  type LiveScoreFilter,
  type LiveScoreRecord,
  type ScorerCatalogEntry,
} from "@promin/evals";
import { json, jsonError, parseIntParam } from "../router.ts";
import { RATE_ALERT_WINDOW_MS, rateRose } from "../services/evals/feedback-datasets.ts";
import type { ZoryaEvals } from "../services/evals/index.ts";
import type { LiveScorerRef, ZoryaLiveScoring } from "../services/evals/live-scoring.ts";
import type { ScopeAuthorizer } from "./agent-gateway-kit.ts";

export type { LiveScoreBucket, LiveScoreRecord, LiveScorerRef, ScorerCatalogEntry };

export interface EvalsLiveRouteDeps {
  readonly evals: ZoryaEvals;
  readonly authorizeScope?: ScopeAuthorizer;
}

export interface ScorerCatalogResponse {
  readonly scorers: ReadonlyArray<ScorerCatalogEntry>;
  /** Host judges a judge scorer may name by `judgeRef`. */
  readonly judges: ReadonlyArray<string>;
  /** Models a judge scorer may name by `model`. */
  readonly models: ReadonlyArray<SerializedModelCatalogItem>;
  /**
   * The live scorers a recipe's `backend.liveScoring.scorerRefs` may name,
   * or null when this server does not score live traffic.
   */
  readonly live: { readonly refs: ReadonlyArray<LiveScorerRef> } | null;
}

export interface LiveScoresResponse {
  readonly records: ReadonlyArray<LiveScoreRecord>;
  readonly nextCursor: string | null;
}

export interface LiveAggregatesResponse {
  readonly buckets: ReadonlyArray<LiveScoreBucket>;
}

/** One scorer over one window. */
export interface LiveWindowSummary {
  readonly count: number;
  readonly meanValue: number | null;
  /** Scores that had a threshold (the failing rate's denominator). */
  readonly thresholded: number;
  /** Failing share of `thresholded`; null when none had a threshold. */
  readonly failRate: number | null;
}

export interface LiveScorerSummary {
  readonly scorerId: string;
  readonly recent: LiveWindowSummary;
  readonly previous: LiveWindowSummary;
  readonly alert: { readonly kind: "fail-rate-rise" } | null;
}

export interface LiveSummaryResponse {
  /** Length of each window, ms. */
  readonly windowMs: number;
  readonly scorers: ReadonlyArray<LiveScorerSummary>;
}

/** Most buckets one aggregate query may span (window / bucketMs). */
export const MAX_LIVE_BUCKETS = 2_000;

/** `GET /api/evals/scorers` — the scorer catalog and the judges this host offers. */
export function getScorerCatalog(deps: EvalsLiveRouteDeps) {
  return async (): Promise<Response> =>
    json(200, {
      scorers: SCORER_CATALOG,
      judges: deps.evals.judgeRefs,
      models: deps.evals.agents.models?.serialize() ?? [],
      live: deps.evals.live !== undefined ? { refs: deps.evals.live.refs() } : null,
    } satisfies ScorerCatalogResponse);
}

/**
 * The filter a read asks for, after the scope check: with an
 * `authorizeScope` hook a read names one namespace the caller may act in.
 */
async function readFilter(params: {
  readonly deps: EvalsLiveRouteDeps;
  readonly req: Request;
  readonly url: URL;
}): Promise<LiveScoreFilter | Response> {
  const { deps, req, url } = params;
  const get = (name: string) => {
    const value = url.searchParams.get(name);
    return value !== null && value.length > 0 ? value : undefined;
  };
  const namespaceId = get("namespaceId");
  const agentId = get("agentId");
  if (deps.authorizeScope) {
    if (namespaceId === undefined) return jsonError(400, "missing_namespace_id");
    const allowed = await deps.authorizeScope({
      req,
      scope: { namespaceId, ...(agentId !== undefined && { agentId }) },
    });
    if (!allowed) return jsonError(403, "scope_forbidden");
  }
  const from = timeParam(get("from"));
  const to = timeParam(get("to"));
  if (from === null || to === null) return jsonError(400, "invalid_time_window");
  const filter: LiveScoreFilter = {
    ...(namespaceId !== undefined && { namespaceId }),
    ...(agentId !== undefined && { agentId }),
    ...(get("agentVersion") !== undefined && { agentVersion: get("agentVersion") }),
    ...(get("scorerId") !== undefined && { scorerId: get("scorerId") }),
    ...(get("threadId") !== undefined && { threadId: get("threadId") }),
    ...(get("runId") !== undefined && { runId: get("runId") }),
    ...(from !== undefined && { from }),
    ...(to !== undefined && { to }),
  };
  return filter;
}

/** Epoch ms from a query value; undefined when absent, null when malformed. */
function timeParam(raw: string | undefined): number | undefined | null {
  if (raw === undefined) return undefined;
  const n = Number(raw);
  return Number.isFinite(n) && n >= 0 ? Math.floor(n) : null;
}

function requireLive(deps: EvalsLiveRouteDeps): ZoryaLiveScoring | Response {
  return (
    deps.evals.live ??
    jsonError(404, "live_scoring_not_configured", "This server does not score live traffic.")
  );
}

/** `GET /api/evals/live/scores` — live score records, newest first, a page at a time. */
export function listLiveScores(deps: EvalsLiveRouteDeps) {
  return async (req: Request): Promise<Response> => {
    const live = requireLive(deps);
    if (live instanceof Response) return live;
    const url = new URL(req.url);
    const filter = await readFilter({ deps, req, url });
    if (filter instanceof Response) return filter;
    const passedRaw = url.searchParams.get("passed");
    if (passedRaw !== null && passedRaw !== "true" && passedRaw !== "false") {
      return jsonError(400, "invalid_passed");
    }
    const maxValueRaw = url.searchParams.get("maxValue");
    const maxValue = maxValueRaw !== null ? Number(maxValueRaw) : undefined;
    if (maxValue !== undefined && !Number.isFinite(maxValue)) {
      return jsonError(400, "invalid_max_value");
    }
    const limit = parseIntParam({ raw: url.searchParams.get("limit"), min: 1, max: 500 });
    const cursor = url.searchParams.get("cursor") ?? undefined;
    try {
      const page = await live.store.query({
        ...filter,
        ...(passedRaw !== null && { passed: passedRaw === "true" }),
        ...(maxValue !== undefined && { maxValue }),
        ...(limit !== undefined && { limit }),
        ...(cursor !== undefined && { cursor }),
      });
      return json(200, {
        records: page.records,
        nextCursor: page.nextCursor,
      } satisfies LiveScoresResponse);
    } catch (err) {
      if (err instanceof RangeError) return jsonError(400, "invalid_cursor", err.message);
      throw err;
    }
  };
}

/** `GET /api/evals/live/aggregates` — roll-ups per (bucket, scorer). */
export function liveAggregates(deps: EvalsLiveRouteDeps) {
  return async (req: Request): Promise<Response> => {
    const live = requireLive(deps);
    if (live instanceof Response) return live;
    const url = new URL(req.url);
    const filter = await readFilter({ deps, req, url });
    if (filter instanceof Response) return filter;
    const bucketRaw = url.searchParams.get("bucketMs");
    let bucketMs: number | undefined;
    if (bucketRaw !== null) {
      bucketMs = Number(bucketRaw);
      if (!Number.isInteger(bucketMs) || bucketMs <= 0) return jsonError(400, "invalid_bucket_ms");
      // Bound the work: a bucketed window names both ends and a sane bucket count.
      if (filter.from === undefined || filter.to === undefined) {
        return jsonError(400, "missing_time_window", "Bucketed aggregates need from and to.");
      }
      if ((filter.to - filter.from) / bucketMs > MAX_LIVE_BUCKETS) {
        return jsonError(400, "too_many_buckets", `At most ${MAX_LIVE_BUCKETS} buckets.`);
      }
    }
    const buckets = await live.store.aggregate({
      ...filter,
      ...(bucketMs !== undefined && { bucketMs }),
    });
    return json(200, { buckets } satisfies LiveAggregatesResponse);
  };
}

/**
 * `GET /api/evals/live/summary` — per scorer, the last week against the one
 * before: scored count, mean and failing rate, with the alert the operator
 * feedback trend raises (`rateRose`) when the failing rate jumps.
 */
export function liveSummary(deps: EvalsLiveRouteDeps) {
  return async (req: Request): Promise<Response> => {
    const live = requireLive(deps);
    if (live instanceof Response) return live;
    const url = new URL(req.url);
    const filter = await readFilter({ deps, req, url });
    if (filter instanceof Response) return filter;
    const now = live.now();
    const window = (params: { from: number; to?: number }) =>
      live.store.aggregate({ ...filter, from: params.from, to: params.to });
    const [recent, previous] = await Promise.all([
      // Open-ended: a score sampled in this same millisecond belongs to
      // this week, and `to` is exclusive.
      window({ from: now - RATE_ALERT_WINDOW_MS }),
      window({ from: now - 2 * RATE_ALERT_WINDOW_MS, to: now - RATE_ALERT_WINDOW_MS }),
    ]);
    const scorerIds = [...new Set([...recent, ...previous].map((b) => b.scorerId))].sort();
    const scorers = scorerIds.map((scorerId): LiveScorerSummary => {
      const thisWeek = summarizeWindow(recent.find((b) => b.scorerId === scorerId));
      const lastWeek = summarizeWindow(previous.find((b) => b.scorerId === scorerId));
      const rose =
        thisWeek.failRate !== null &&
        lastWeek.failRate !== null &&
        rateRose({
          recent: { count: thisWeek.thresholded, rate: thisWeek.failRate },
          previous: { count: lastWeek.thresholded, rate: lastWeek.failRate },
        });
      return {
        scorerId,
        recent: thisWeek,
        previous: lastWeek,
        alert: rose ? { kind: "fail-rate-rise" } : null,
      };
    });
    return json(200, {
      windowMs: RATE_ALERT_WINDOW_MS,
      scorers,
    } satisfies LiveSummaryResponse);
  };
}

function summarizeWindow(bucket: LiveScoreBucket | undefined): LiveWindowSummary {
  if (bucket === undefined) return { count: 0, meanValue: null, thresholded: 0, failRate: null };
  return {
    count: bucket.count,
    meanValue: bucket.meanValue,
    thresholded: bucket.thresholded,
    failRate: bucket.passRate === null ? null : 1 - bucket.passRate,
  };
}
