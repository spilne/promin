// ---------------------------------------------------------------------------
// LiveScoresPanel — the Evals page's Live tab: scores of a sample of each
// agent's production turns.
//
// Which agents are scored, by which scorers and how often, is the agent
// recipe's `backend.liveScoring` (edited in the agent Designer); this tab
// reads what it produced. For the picked agent: a week-over-week summary
// per scorer with the failing-rate alert next to the operator feedback
// trend (the same rule), the per-scorer trend over the window, and the
// recent failing scores with links to the thread and the run. "Add to
// dataset" rates the turn negative through the operator feedback route, so
// it lands in the agent's feedback dataset like a rating from the trace.
// ---------------------------------------------------------------------------

import { useEffect, useMemo, useState } from "preact/hooks";
import {
  api,
  type AgentsListResponse,
  type LiveScoreBucket,
  type LiveScoreRecord,
} from "../../api/client.ts";
import { useFetch } from "../../hooks/use-fetch.ts";
import { useNamespace } from "../../hooks/use-namespace.ts";
import { prompt, toast } from "../../lib/dialogs.ts";
import { formatRelative } from "../../lib/format.ts";

const HOUR = 3_600_000;
const WINDOWS = [
  { id: "24h", label: "Last 24 hours", spanMs: 24 * HOUR, bucketMs: HOUR },
  { id: "7d", label: "Last 7 days", spanMs: 7 * 24 * HOUR, bucketMs: 6 * HOUR },
  { id: "30d", label: "Last 30 days", spanMs: 30 * 24 * HOUR, bucketMs: 24 * HOUR },
] as const;
type WindowId = (typeof WINDOWS)[number]["id"];

const LOW_SCORES_PAGE = 25;

/** The recipe's live-scoring field, for a local backend that sets one. */
function liveScoringOf(agent: AgentsListResponse["agents"][number] | undefined) {
  return agent?.backend.type === "local" ? agent.backend.liveScoring : undefined;
}

export function LiveScoresPanel({ initialAgent }: { initialAgent?: string }) {
  const [globalNamespace] = useNamespace();
  const namespaceId = globalNamespace || "default";
  const catalog = useFetch(() => api.getScorerCatalog(), [], 0);
  const agents = useFetch(() => api.listAgents({ limit: 500 }), [], 0);
  const [agentId, setAgentId] = useState(initialAgent ?? "");
  const [windowId, setWindowId] = useState<WindowId>("7d");

  // Agents whose recipe sets live scoring first, then the rest.
  const sorted = useMemo(
    () =>
      [...(agents.data?.agents ?? [])].sort(
        (a, b) =>
          Number(liveScoringOf(b) !== undefined) - Number(liveScoringOf(a) !== undefined) ||
          a.id.localeCompare(b.id),
      ),
    [agents.data],
  );
  useEffect(() => {
    if (!agentId && sorted.length > 0) setAgentId(sorted[0]!.id);
  }, [sorted, agentId]);

  if (catalog.data && catalog.data.live === null) {
    return (
      <div class="card bg-base-100 shadow p-6 text-sm text-base-content/60">
        Live scoring is not configured on this server. Pass{" "}
        <code>live: {"{ store, scorers }"}</code> to <code>ZoryaEvals</code>, then pick scorers in
        an agent's Live scoring section to score a sample of its production turns.
      </div>
    );
  }

  const agent = sorted.find((a) => a.id === agentId);
  const config = liveScoringOf(agent);
  return (
    <div class="space-y-4">
      <div class="card bg-base-100 shadow p-4 flex flex-wrap items-end gap-3">
        <label class="form-control">
          <span class="text-[10px] text-base-content/50 mb-1">Agent</span>
          <select
            class="select select-bordered select-sm font-mono"
            value={agentId}
            onChange={(e) => setAgentId((e.target as HTMLSelectElement).value)}
          >
            {sorted.map((a) => (
              <option value={a.id}>
                {a.id}
                {liveScoringOf(a) !== undefined ? " ●" : ""}
              </option>
            ))}
          </select>
        </label>
        <label class="form-control">
          <span class="text-[10px] text-base-content/50 mb-1">Window</span>
          <select
            class="select select-bordered select-sm"
            value={windowId}
            onChange={(e) => setWindowId((e.target as HTMLSelectElement).value as WindowId)}
          >
            {WINDOWS.map((w) => (
              <option value={w.id}>{w.label}</option>
            ))}
          </select>
        </label>
        <div class="text-[11px] text-base-content/50 ml-auto text-right">
          <div>
            Namespace <span class="font-mono">{namespaceId}</span>
            {config !== undefined ? (
              <>
                {" "}
                · scoring {pct(config.sampling?.rate ?? 1)} of turns with{" "}
                <span class="font-mono">{config.scorerRefs.join(", ")}</span>
              </>
            ) : (
              " · this agent's recipe sets no live scoring"
            )}
          </div>
          {agentId && (
            <a class="link" href={`#/agents/${encodeURIComponent(agentId)}`}>
              Change in the agent's Live scoring section
            </a>
          )}
        </div>
      </div>

      {agentId && (
        <>
          <WeekOverWeek
            key={`week:${agentId}:${namespaceId}`}
            agentId={agentId}
            namespaceId={namespaceId}
          />
          <ScoreTrends
            key={`${agentId}:${windowId}:${namespaceId}`}
            agentId={agentId}
            namespaceId={namespaceId}
            windowId={windowId}
          />
          <LowScores
            key={`low:${agentId}:${windowId}:${namespaceId}`}
            agentId={agentId}
            namespaceId={namespaceId}
            windowId={windowId}
          />
        </>
      )}
    </div>
  );
}

/**
 * This week against last, per scorer, beside the operator feedback trend:
 * both raise an alert by the same rule (a bad-outcome rate up 20 points on
 * at least 5 samples a week).
 */
function WeekOverWeek(props: { agentId: string; namespaceId: string }) {
  const summary = useFetch(
    () => api.liveSummary({ namespaceId: props.namespaceId, agentId: props.agentId }),
    [],
    60_000,
  );
  const feedback = useFetch(
    () =>
      api
        .getAgentFeedbackTrend(props.agentId, { namespaceId: props.namespaceId })
        // The feedback trend is optional (a server without datasets has none).
        .catch(() => null),
    [],
    0,
  );
  const scorers = summary.data?.scorers ?? [];
  const alerts = scorers.filter((s) => s.alert !== null);
  const latest = feedback.data?.trend[0];
  return (
    <div class="card bg-base-100 shadow p-4 space-y-2">
      <div class="text-xs uppercase tracking-wider text-base-content/60">This week vs last</div>
      {alerts.length > 0 && (
        <div class="alert alert-warning text-xs">
          Failing rate up sharply this week for{" "}
          <span class="font-mono">{alerts.map((a) => a.scorerId).join(", ")}</span>.
        </div>
      )}
      {feedback.data?.alert && (
        <div class="alert alert-warning text-xs">
          Operator feedback: the share of "needs work" ratings rose sharply this week.
        </div>
      )}
      {scorers.length === 0 ? (
        <div class="text-xs text-base-content/40">No live scores in the last two weeks.</div>
      ) : (
        <table class="table table-xs">
          <thead>
            <tr class="text-[10px] uppercase tracking-wider text-base-content/50">
              <th>Scorer</th>
              <th class="text-right">Scored</th>
              <th class="text-right">Mean</th>
              <th class="text-right">Failing</th>
              <th class="text-right">Last week failing</th>
            </tr>
          </thead>
          <tbody>
            {scorers.map((s) => (
              <tr>
                <td class="font-mono">
                  {s.scorerId}
                  {s.alert && <span class="badge badge-xs badge-warning ml-1">rising</span>}
                </td>
                <td class="text-right font-mono">{s.recent.count}</td>
                <td class="text-right font-mono">
                  {s.recent.meanValue === null ? "—" : s.recent.meanValue.toFixed(2)}
                </td>
                <td class="text-right font-mono">
                  {s.recent.failRate === null ? "—" : pct(s.recent.failRate)}
                </td>
                <td class="text-right font-mono text-base-content/60">
                  {s.previous.failRate === null ? "—" : pct(s.previous.failRate)}
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {latest && (
        <div class="text-[11px] text-base-content/60">
          Operator feedback ({latest.day}): {latest.positive} helpful · {latest.negative} needs work
          · {feedback.data?.total ?? 0} rated turns in the feedback dataset
        </div>
      )}
    </div>
  );
}

function windowOf(id: WindowId): (typeof WINDOWS)[number] {
  return WINDOWS.find((w) => w.id === id) ?? WINDOWS[1];
}

function ScoreTrends(props: { agentId: string; namespaceId: string; windowId: WindowId }) {
  const window = windowOf(props.windowId);
  const [range] = useState(() => {
    const to = Math.ceil(Date.now() / window.bucketMs) * window.bucketMs;
    return { from: to - window.spanMs, to };
  });
  const { data, error } = useFetch(
    () =>
      api.liveAggregates({
        namespaceId: props.namespaceId,
        agentId: props.agentId,
        from: range.from,
        to: range.to,
        bucketMs: window.bucketMs,
      }),
    [],
    30_000,
  );
  const rows = useMemo(() => summarize(data?.buckets ?? []), [data]);
  const bucketStarts = useMemo(() => {
    const starts: number[] = [];
    for (let at = range.from; at < range.to; at += window.bucketMs) starts.push(at);
    return starts;
  }, [range, window.bucketMs]);

  return (
    <div class="card bg-base-100 shadow p-4 space-y-2">
      <div class="text-xs uppercase tracking-wider text-base-content/60">Scores by scorer</div>
      {error && <div class="alert alert-error text-xs">{error.message}</div>}
      {rows.length === 0 ? (
        <div class="text-xs text-base-content/40">No live scores in this window.</div>
      ) : (
        <table class="table table-xs">
          <thead>
            <tr class="text-[10px] uppercase tracking-wider text-base-content/50">
              <th>Scorer</th>
              <th class="text-right">Scored</th>
              <th class="text-right">Mean</th>
              <th class="text-right">Pass rate</th>
              <th>Mean per {formatSpan(window.bucketMs)}</th>
            </tr>
          </thead>
          <tbody>
            {rows.map((row) => (
              <tr>
                <td class="font-mono">{row.scorerId}</td>
                <td class="text-right font-mono">{row.count}</td>
                <td class="text-right font-mono">{row.meanValue.toFixed(2)}</td>
                <td class="text-right font-mono">
                  {row.passRate === null ? "—" : pct(row.passRate)}
                </td>
                <td>
                  <Sparkline starts={bucketStarts} byStart={row.byStart} spanMs={window.bucketMs} />
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

interface ScorerRow {
  readonly scorerId: string;
  readonly count: number;
  readonly meanValue: number;
  readonly passRate: number | null;
  readonly byStart: ReadonlyMap<number, LiveScoreBucket>;
}

/** Per-scorer totals over the window, with each bucket by its start. */
function summarize(buckets: ReadonlyArray<LiveScoreBucket>): ScorerRow[] {
  const byScorer = new Map<string, LiveScoreBucket[]>();
  for (const b of buckets) byScorer.set(b.scorerId, [...(byScorer.get(b.scorerId) ?? []), b]);
  return [...byScorer.entries()]
    .sort(([a], [b]) => a.localeCompare(b))
    .map(([scorerId, list]) => {
      const count = list.reduce((n, b) => n + b.count, 0);
      const thresholded = list.reduce((n, b) => n + b.thresholded, 0);
      const passed = list.reduce((n, b) => n + b.passed, 0);
      return {
        scorerId,
        count,
        meanValue: list.reduce((sum, b) => sum + b.meanValue * b.count, 0) / Math.max(1, count),
        passRate: thresholded > 0 ? passed / thresholded : null,
        byStart: new Map(list.map((b) => [b.bucketStart, b])),
      };
    });
}

/** One bar per bucket, height = mean score; empty buckets stay blank. */
function Sparkline(props: {
  starts: ReadonlyArray<number>;
  byStart: ReadonlyMap<number, LiveScoreBucket>;
  spanMs: number;
}) {
  return (
    <div class="flex items-end gap-px h-6" aria-label="mean score per bucket">
      {props.starts.map((start) => {
        const b = props.byStart.get(start);
        const title = b
          ? `${new Date(start).toLocaleString()}: mean ${b.meanValue.toFixed(2)}, ${b.count} scored${
              b.passRate !== null ? `, pass ${pct(b.passRate)}` : ""
            }`
          : `${new Date(start).toLocaleString()}: no scores`;
        return (
          <div
            class={`w-1 rounded-sm ${b ? (b.passRate !== null && b.passRate < 0.5 ? "bg-error" : "bg-primary") : "bg-base-300"}`}
            style={{ height: b ? `${Math.max(8, b.meanValue * 100)}%` : "2px" }}
            title={title}
          />
        );
      })}
    </div>
  );
}

function LowScores(props: { agentId: string; namespaceId: string; windowId: WindowId }) {
  const window = windowOf(props.windowId);
  const [from] = useState(() => Date.now() - window.spanMs);
  const [records, setRecords] = useState<LiveScoreRecord[]>([]);
  const [cursor, setCursor] = useState<string | null>(null);
  const [error, setError] = useState<string | null>(null);
  const [added, setAdded] = useState<Set<string>>(new Set());

  const load = async (after?: string) => {
    try {
      const page = await api.listLiveScores({
        namespaceId: props.namespaceId,
        agentId: props.agentId,
        from,
        passed: false,
        limit: LOW_SCORES_PAGE,
        ...(after !== undefined && { cursor: after }),
      });
      setRecords((prev) => (after === undefined ? [...page.records] : [...prev, ...page.records]));
      setCursor(page.nextCursor);
    } catch (e) {
      setError(e instanceof Error ? e.message : String(e));
    }
  };
  useEffect(() => {
    void load();
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, []);

  const addToDataset = async (r: LiveScoreRecord) => {
    if (r.threadId === undefined) return;
    // The same path as a "needs work" rating in the trace: the turn joins the
    // agent's feedback dataset, and with an expected answer its regression
    // dataset too (what candidate-version eval runs replay).
    const expected = await prompt({
      title: "Add this turn to the agent's dataset",
      label: "Expected answer (optional — with one, the turn also becomes a regression case)",
      placeholder: "Leave blank to only record the negative rating",
      confirmLabel: "Add to dataset",
    });
    if (expected === null) return;
    try {
      const saved = await api.postThreadFeedback(r.agentId, r.threadId, {
        namespaceId: r.namespaceId,
        ...(r.resourceId !== undefined && { resourceId: r.resourceId }),
        workflowId: r.runId,
        rating: "negative",
        comment:
          `live score ${r.scorerId} ${r.value.toFixed(2)}${r.reason ? `: ${r.reason}` : ""}`.slice(
            0,
            2_000,
          ),
        ...(expected.trim() && { expected: expected.trim() }),
      });
      setAdded((prev) => new Set(prev).add(r.scoreId));
      toast(`Added to dataset ${saved.datasetId}`, { variant: "success" });
    } catch (e) {
      toast(e instanceof Error ? e.message : String(e), { variant: "error" });
    }
  };

  return (
    <div class="card bg-base-100 shadow p-4 space-y-2">
      <div class="text-xs uppercase tracking-wider text-base-content/60">Recent failing scores</div>
      {error && <div class="alert alert-error text-xs">{error}</div>}
      {records.length === 0 ? (
        <div class="text-xs text-base-content/40">No failing scores in this window.</div>
      ) : (
        <table class="table table-xs">
          <thead>
            <tr class="text-[10px] uppercase tracking-wider text-base-content/50">
              <th>Sampled</th>
              <th>Scorer</th>
              <th class="text-right">Score</th>
              <th>Why</th>
              <th>Turn</th>
              <th>Version</th>
              <th />
            </tr>
          </thead>
          <tbody>
            {records.map((r) => (
              <tr>
                <td class="text-[10px] whitespace-nowrap">
                  {formatRelative(new Date(r.sampledAt).toISOString())}
                </td>
                <td class="font-mono">{r.scorerId}</td>
                <td class="text-right font-mono text-error">
                  {r.value.toFixed(2)}
                  {r.threshold !== undefined && (
                    <span class="text-base-content/40"> / {r.threshold}</span>
                  )}
                </td>
                <td class="max-w-sm text-[11px]">
                  {r.label && <span class="badge badge-xs badge-ghost mr-1">{r.label}</span>}
                  {r.reason}
                </td>
                <td class="max-w-xs text-[11px]">
                  <div class="truncate" title={metaText(r, "input")}>
                    Q: {metaText(r, "input")}
                  </div>
                  <div class="truncate text-base-content/60" title={metaText(r, "output")}>
                    A: {metaText(r, "output")}
                  </div>
                  <div class="flex gap-2 text-[10px]">
                    {r.threadId !== undefined && (
                      <a class="link" href={threadHref(r)}>
                        thread
                      </a>
                    )}
                    {isLocalRunId(r.runId) && (
                      <a class="link" href={`#/runs/${encodeURIComponent(r.runId)}`}>
                        run
                      </a>
                    )}
                  </div>
                </td>
                <td class="font-mono text-[10px]">{r.agentVersion ?? "—"}</td>
                <td>
                  <button
                    class="btn btn-xs btn-outline"
                    disabled={r.threadId === undefined || added.has(r.scoreId)}
                    title={
                      r.threadId === undefined
                        ? "Only thread turns can be added (one-shot invocations keep no transcript)"
                        : "Copy this turn into the agent's feedback dataset as a negative case"
                    }
                    onClick={() => void addToDataset(r)}
                  >
                    {added.has(r.scoreId) ? "Added" : "Add to dataset"}
                  </button>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
      {cursor !== null && (
        <button class="btn btn-xs btn-ghost" onClick={() => void load(cursor)}>
          Load more
        </button>
      )}
    </div>
  );
}

function metaText(r: LiveScoreRecord, key: "input" | "output"): string {
  const value = r.metadata?.[key];
  return typeof value === "string" ? value : "";
}

function threadHref(r: LiveScoreRecord): string {
  const qp = new URLSearchParams({ thread: r.threadId ?? "" });
  if (r.resourceId !== undefined) qp.set("resourceId", r.resourceId);
  return `#/agents/${encodeURIComponent(r.agentId)}?${qp}`;
}

/** Whether a run id names a workflow run on this server (local backends). */
function isLocalRunId(runId: string): boolean {
  return runId.startsWith("thread-turn-") || runId.startsWith("agent-invoke-");
}

function pct(value: number): string {
  return `${Math.round(value * 1000) / 10}%`;
}

function formatSpan(ms: number): string {
  return ms % (24 * HOUR) === 0 ? `${ms / (24 * HOUR)}d` : `${ms / HOUR}h`;
}
