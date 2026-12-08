// ---------------------------------------------------------------------------
// BenchmarkPanel — how well models use an MCP endpoint. Pick an eval suite
// (the endpoint's own suites first) and models from the model catalog, run
// it against the endpoint's active version in the selected namespace, and
// compare the models: pass rate, mean latency, tokens and cost per run,
// newest benchmark first. A row expands to the cases a model failed, with
// the scorer's reason (missing call, wrong arguments, forbidden tool…).
// ---------------------------------------------------------------------------

import { useMemo, useState } from "preact/hooks";
import { api, type EvalRunRecord, type StoredEvalRun } from "../../api/client.ts";
import { useFetch } from "../../hooks/use-fetch.ts";
import { useNamespace } from "../../hooks/use-namespace.ts";

interface ModelKey {
  provider: string;
  id: string;
}

const modelKey = (m: ModelKey) => `${m.provider}/${m.id}`;

export function BenchmarkPanel({ endpointId }: { endpointId: string }) {
  const [namespace] = useNamespace();
  const [suiteId, setSuiteId] = useState("");
  const [picked, setPicked] = useState<ReadonlySet<string>>(new Set());
  const [busy, setBusy] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [reload, setReload] = useState(0);

  const { data: own } = useFetch(() => api.listEvalSuites({ mcpEndpointId: endpointId }), [], 0);
  const { data: all } = useFetch(() => api.listEvalSuites(), [], 0);
  const { data: catalog } = useFetch(() => api.listCatalogModels(), [], 0);
  const { data: history } = useFetch(
    () =>
      namespace
        ? api.listMcpBenchmarks(endpointId, namespace)
        : Promise.resolve({ runs: [] as EvalRunRecord[] }),
    [namespace, reload],
    5_000,
  );

  const suites = useMemo(() => {
    const ownIds = new Set((own?.suites ?? []).map((s) => s.id));
    const rest = (all?.suites ?? []).filter((s) => !ownIds.has(s.id));
    return [...(own?.suites ?? []), ...rest];
  }, [own, all]);
  const models = catalog?.models ?? [];
  const batches = useMemo(() => groupByBatch(history?.runs ?? []), [history]);

  const run = async () => {
    if (!namespace || !suiteId || picked.size === 0) return;
    setBusy(true);
    setError(null);
    try {
      await api.startMcpBenchmark(endpointId, {
        suiteId,
        namespaceId: namespace,
        models: [...picked].map((key) => {
          const [provider, ...rest] = key.split("/");
          return { provider: provider ?? "", id: rest.join("/") };
        }),
      });
      setReload((n) => n + 1);
    } catch (err) {
      setError(err instanceof Error ? err.message : String(err));
    } finally {
      setBusy(false);
    }
  };

  return (
    <section class="space-y-2">
      <div class="text-xs text-base-content/60 uppercase tracking-wider">Benchmark</div>
      <div class="text-[10px] text-base-content/50">
        Runs an eval suite against the active version, once per model. Cases call the endpoint's
        real tools in the selected namespace, under a resource of their own.
      </div>
      {!namespace && (
        <div class="text-[11px] text-warning">Pick a namespace in the switcher to benchmark.</div>
      )}
      <div class="grid grid-cols-[minmax(0,1fr)_auto] gap-2">
        <select
          class="select select-bordered select-sm w-full min-w-0"
          value={suiteId}
          onChange={(e) => setSuiteId((e.target as HTMLSelectElement).value)}
        >
          <option value="">Choose a suite…</option>
          {suites.map((s) => (
            <option value={s.id}>
              {s.id}
              {s.description ? ` — ${s.description}` : ""}
            </option>
          ))}
        </select>
        <button
          type="button"
          class="btn btn-sm btn-primary"
          disabled={busy || !namespace || !suiteId || picked.size === 0}
          onClick={() => void run()}
        >
          {busy ? "Starting…" : `Run (${picked.size})`}
        </button>
      </div>
      <div class="flex flex-wrap gap-x-4 gap-y-1">
        {models.length === 0 && (
          <span class="text-xs text-base-content/40">No models in the catalog.</span>
        )}
        {models.map((m) => {
          const key = modelKey(m);
          return (
            <label class="flex items-center gap-1 cursor-pointer text-xs">
              <input
                type="checkbox"
                class="checkbox checkbox-xs"
                checked={picked.has(key)}
                onChange={() =>
                  setPicked((prev) => {
                    const next = new Set(prev);
                    if (next.has(key)) next.delete(key);
                    else next.add(key);
                    return next;
                  })
                }
              />
              <span class="font-mono">{m.displayName ?? key}</span>
            </label>
          );
        })}
      </div>
      {error && <div class="alert alert-error text-xs">{error}</div>}
      {batches.map((batch) => (
        <BatchTable batch={batch} />
      ))}
    </section>
  );
}

interface Batch {
  readonly id: string;
  readonly startedAt: number;
  readonly runs: EvalRunRecord[];
}

function groupByBatch(runs: ReadonlyArray<EvalRunRecord>): Batch[] {
  const byId = new Map<string, Batch>();
  for (const run of runs) {
    const id = typeof run.metadata?.batchId === "string" ? run.metadata.batchId : run.runId;
    const batch = byId.get(id) ?? { id, startedAt: run.startedAt, runs: [] };
    batch.runs.push(run);
    byId.set(id, { ...batch, startedAt: Math.max(batch.startedAt, run.startedAt) });
  }
  return [...byId.values()].sort((a, b) => b.startedAt - a.startedAt);
}

function BatchTable({ batch }: { batch: Batch }) {
  const first = batch.runs[0];
  return (
    <div class="border border-base-300 rounded">
      <div class="px-2 py-1 text-[11px] text-base-content/60 border-b border-base-300">
        {first?.suiteId} · endpoint <span class="font-mono">{first?.targetVersion}</span> ·{" "}
        {new Date(batch.startedAt).toLocaleString()}
      </div>
      <table class="table table-xs">
        <thead>
          <tr>
            <th>Model</th>
            <th>Status</th>
            <th class="text-right">Pass rate</th>
            <th class="text-right">Latency</th>
            <th class="text-right">Tokens</th>
            <th class="text-right">Cost</th>
          </tr>
        </thead>
        <tbody>
          {batch.runs.map((run) => (
            <RunRow run={run} />
          ))}
        </tbody>
      </table>
    </div>
  );
}

function RunRow({ run }: { run: EvalRunRecord }) {
  const [open, setOpen] = useState(false);
  const done = run.status !== "running";
  const { data: full } = useFetch(
    () => (done ? api.getEvalRun({ runId: run.runId }) : Promise.resolve(null)),
    [done],
    0,
  );
  const stats = useMemo(() => (full ? runStats(full) : null), [full]);
  const model = run.metadata?.model as ModelKey | undefined;
  return (
    <>
      <tr class="hover cursor-pointer" onClick={() => setOpen((o) => !o)}>
        <td class="font-mono">{model ? modelKey(model) : run.targetId}</td>
        <td>
          {run.status}
          {run.status === "running" && ` ${run.completedCases}/${run.totalCases}`}
        </td>
        <td class="text-right font-mono">{run.totals ? pct(run.totals.passRate) : "—"}</td>
        <td class="text-right font-mono">
          {stats ? `${Math.round(stats.meanLatencyMs)} ms` : "—"}
        </td>
        <td class="text-right font-mono">{stats ? stats.tokens.toLocaleString() : "—"}</td>
        <td class="text-right font-mono">
          {stats?.costUsd !== undefined ? `$${stats.costUsd.toFixed(4)}` : "—"}
        </td>
      </tr>
      {open && full && (
        <tr>
          <td colSpan={6} class="bg-base-200/50">
            <FailedCases run={full} />
          </td>
        </tr>
      )}
    </>
  );
}

function FailedCases({ run }: { run: StoredEvalRun }) {
  const failed = run.caseResults.filter((c) => !c.passed);
  if (failed.length === 0) return <div class="text-xs text-success">Every case passed.</div>;
  return (
    <ul class="space-y-1">
      {failed.map((c) => (
        <li class="text-[11px]">
          <span class="font-mono font-semibold">{c.caseId}</span> ({pct(c.passRate)}):{" "}
          {failureReasons(c.samples).join(" · ")}
        </li>
      ))}
    </ul>
  );
}

/** Why a case's samples failed, once each: a run error, else the failing scorers. */
function failureReasons(samples: StoredEvalRun["caseResults"][number]["samples"]): string[] {
  const reasons = samples.flatMap((s) =>
    s.output.error !== undefined
      ? [s.output.error]
      : s.scores.filter((sc) => !sc.passed).map((sc) => `${sc.scorerId}: ${sc.reason ?? "failed"}`),
  );
  return [...new Set(reasons)];
}

function runStats(run: StoredEvalRun): { meanLatencyMs: number; tokens: number; costUsd?: number } {
  let latency = 0;
  let samples = 0;
  let tokens = 0;
  let cost: number | undefined;
  for (const c of run.caseResults) {
    for (const s of c.samples) {
      const m = s.output.metrics;
      latency += m.latencyMs;
      samples += 1;
      tokens += (m.inputTokens ?? 0) + (m.outputTokens ?? 0);
      if (m.costUsd !== undefined) cost = (cost ?? 0) + m.costUsd;
    }
  }
  return {
    meanLatencyMs: samples > 0 ? latency / samples : 0,
    tokens,
    ...(cost !== undefined && { costUsd: cost }),
  };
}

function pct(value: number): string {
  return `${Math.round(value * 100)}%`;
}
