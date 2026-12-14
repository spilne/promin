import { useEffect, useMemo, useRef, useState } from "preact/hooks";
import { useFetch } from "../../hooks/use-fetch.ts";
import { useNamespace } from "../../hooks/use-namespace.ts";
import { api } from "../../api/client.ts";
import type { WorkflowOrderBy, WorkflowStatus } from "@promin/workflow";
import type { RunListQuery } from "../../../server/api-types.ts";
import { StatsBar } from "./stats-bar.tsx";
import { StatusBadge } from "../ui/status-badge.tsx";
import { SkeletonRows } from "../ui/skeleton.tsx";
import { Sparkline } from "../ui/sparkline.tsx";
import type { SparklinesResponse } from "../../../server/routes/grid.ts";
import { formatDuration, formatRelative, WORKFLOW_STATUS_VISUAL } from "../../lib/format.ts";
import {
  parseSearchQuery,
  serializeQuery,
  hasAnyFilter,
  type ParsedSearchQuery,
} from "../../lib/smart-search.ts";
import { SmartSearchInput } from "./smart-search-input.tsx";
import { Page, PageHeader } from "../ui/page.tsx";

interface SuggestionPools {
  name: string[];
  type: string[];
  namespace: string[];
  source: string[];
}

/** Static pool — the typed RunSource enum, not pulled from storage. */
const RUN_SOURCE_POOL: string[] = ["schedule", "manual", "api", "webhook", "parent", "agent"];

interface RunListProps {
  onOpen: (id: string) => void;
  /** Filter state from the URL. Source of truth — changes here re-render. */
  queryParams?: URLSearchParams;
  /** Emit filter changes back to the URL hash. */
  onQueryChange?: (params: URLSearchParams) => void;
}

/**
 * The quick-pick chip label. "Running" matches the stats bar card above the
 * chips; the status badges' "Executing" / "Queued" read as states of one
 * run, not as filters.
 */
function statusFilterLabel(status: WorkflowStatus | "all"): string {
  if (status === "all") return "All";
  if (status === "running") return "Running";
  if (status === "pending") return "Pending";
  return WORKFLOW_STATUS_VISUAL[status].label;
}

const STATUS_FILTERS: Array<WorkflowStatus | "all"> = [
  "all",
  "running",
  "suspended",
  "pending",
  "completed",
  "failed",
];

function isWorkflowStatus(s: string): s is WorkflowStatus {
  return STATUS_FILTERS.includes(s as WorkflowStatus | "all") && s !== "all";
}

export function RunList({ onOpen, queryParams, onQueryChange }: RunListProps) {
  const initialStatusRaw = queryParams?.get("status") ?? "all";
  const initialStatus: WorkflowStatus | "all" = isWorkflowStatus(initialStatusRaw)
    ? initialStatusRaw
    : "all";
  const initialPage = Math.max(1, Number.parseInt(queryParams?.get("page") ?? "1", 10) || 1);
  const initialSort = parseSortParam(queryParams?.get("sort"));
  // The chip row is the canonical filter state — once a clause submits it
  // moves out of the input and into `appliedFilters`. The input is just an
  // edit buffer for the *next* clause. We accept either the unified `?q=`
  // form or the per-field params (`?name=`, etc.) that links from the
  // workflow and schedule pages use.
  const initialQueryText = queryParams?.get("q") ?? buildQueryFromFieldParams(queryParams);
  const initialFilters = useMemo<ParsedSearchQuery>(
    () => promoteFreeText(parseSearchQuery(initialQueryText)),
    // initialQueryText is computed once at mount; no need to retrigger.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [],
  );

  const [searchInput, setSearchInput] = useState("");
  const [appliedFilters, setAppliedFilters] = useState<ParsedSearchQuery>(initialFilters);

  const [status, setStatus] = useState<WorkflowStatus | "all">(initialStatus);
  const [page, setPage] = useState(initialPage);
  const [sort, setSort] = useState<{ orderBy: WorkflowOrderBy; orderDir: "asc" | "desc" } | null>(
    initialSort,
  );
  // Namespace is a global scope set via the sidebar switcher. Pages observe
  // it and include in their API fetches.
  const [namespace] = useNamespace();
  const [sparklines, setSparklines] = useState<SparklinesResponse>({});
  // Suggestion pool for the smart-search dropdown — every distinct
  // name/type/namespace ever observed. Fetched once per namespace change.
  const [pools, setPools] = useState<SuggestionPools>({
    name: [],
    type: [],
    namespace: [],
    source: RUN_SOURCE_POOL,
  });

  useEffect(() => {
    let cancelled = false;
    api
      .listWorkflowNames({ namespace: namespace || undefined })
      .then((r) => {
        if (cancelled) return;
        setPools({
          name: r.names ?? [],
          type: r.types ?? [],
          namespace: r.namespaces ?? [],
          source: RUN_SOURCE_POOL,
        });
      })
      .catch(() => {});
    return () => {
      cancelled = true;
    };
  }, [namespace]);

  // Sparklines are decoration: refresh them on a slower cadence than the
  // run list, since each refresh aggregates recent runs of every workflow.
  useEffect(() => {
    let cancelled = false;
    const load = () =>
      api
        .getSparklines(14)
        .then((r) => !cancelled && setSparklines(r))
        .catch(() => {});
    load();
    const h = setInterval(load, 15_000);
    return () => {
      cancelled = true;
      clearInterval(h);
    };
  }, []);

  const PAGE_SIZE = 25;

  // Changing filters resets to page 1 — but NOT on the initial mount, or
  // else the `?page=N` in the URL would be clobbered on refresh.
  const firstFilterChange = useRef(true);
  useEffect(() => {
    if (firstFilterChange.current) {
      firstFilterChange.current = false;
      return;
    }
    setPage(1);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [appliedFilters, status, namespace]);

  // Sync local state back to URL so filters survive refresh / share links.
  // Namespace is NOT on the URL — it lives in the global sidebar switcher
  // (localStorage-backed) so it persists across pages and refreshes.
  const appliedQueryText = useMemo(() => serializeQuery(appliedFilters), [appliedFilters]);
  useEffect(() => {
    if (!onQueryChange) return;
    const qp = new URLSearchParams();
    if (appliedQueryText) qp.set("q", appliedQueryText);
    if (status !== "all") qp.set("status", status);
    if (page > 1) qp.set("page", String(page));
    if (sort) qp.set("sort", `${sort.orderBy}:${sort.orderDir}`);
    onQueryChange(qp);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [appliedQueryText, status, page, sort]);

  const query: RunListQuery = {
    name: appliedFilters.name || undefined,
    type: appliedFilters.type || undefined,
    namespace: appliedFilters.namespace || namespace || undefined,
    status: status === "all" ? undefined : status,
    runSource: appliedFilters.source as RunListQuery["runSource"] | undefined,
    runSourceId: appliedFilters.sourceId || undefined,
    version: appliedFilters.version || undefined,
    metadata: appliedFilters.metadata,
    limit: PAGE_SIZE,
    offset: (page - 1) * PAGE_SIZE,
    orderBy: sort?.orderBy,
    orderDir: sort?.orderDir,
  };
  const { data, loading, error, refresh } = useFetch(
    () => api.listRuns(query),
    [appliedQueryText, namespace, status, page, sort?.orderBy, sort?.orderDir],
    5000,
  );

  /**
   * Click cycle for a header: unsorted → desc → asc → unsorted (back to
   * server default = createdAt desc). Per-column so clicking a different
   * column starts at desc immediately.
   */
  function cycleSort(col: WorkflowOrderBy) {
    setSort((cur) => {
      if (!cur || cur.orderBy !== col) return { orderBy: col, orderDir: "desc" };
      if (cur.orderDir === "desc") return { orderBy: col, orderDir: "asc" };
      return null;
    });
  }

  /**
   * Commit the input as additional filter clauses. The text moves out of
   * the input and into `appliedFilters` (chips); the input clears so the
   * user can immediately start the next clause without backspacing.
   *
   * Pure-free-text input gets one extra affordance: try to resolve it as a
   * workflow id first and jump straight to the run if found, preserving
   * the original SearchBar's behavior. If lookup fails it's promoted to a
   * `name` chip on commit.
   */
  async function submitSearch() {
    const text = searchInput.trim();
    if (!text) return;
    const parsed = parseSearchQuery(text);
    const onlyFreeText =
      !!parsed.freeText &&
      !parsed.name &&
      !parsed.type &&
      !parsed.version &&
      !parsed.namespace &&
      !parsed.id &&
      !parsed.metadata;
    if (onlyFreeText) {
      const run = await api.getRun(parsed.freeText!).catch(() => undefined);
      if (run) {
        onOpen(parsed.freeText!);
        setSearchInput("");
        return;
      }
    }
    setAppliedFilters((prev) => mergeFilters(prev, parsed));
    setSearchInput("");
  }

  function clearAllFilters() {
    setSearchInput("");
    setAppliedFilters({});
    setStatus("all");
  }

  /**
   * Drop a single chip from the active filter set. Doesn't touch the
   * input's edit buffer — the chip area and the input are independent
   * concerns under the new model.
   */
  function removeClause(field: keyof ParsedSearchQuery, metadataKey?: string) {
    setAppliedFilters((prev) => {
      const next: ParsedSearchQuery = { ...prev };
      if (field === "metadata" && metadataKey && next.metadata) {
        const { [metadataKey]: _drop, ...rest } = next.metadata;
        next.metadata = Object.keys(rest).length > 0 ? rest : undefined;
      } else {
        delete next[field];
      }
      return next;
    });
  }

  const hasFilters = hasAnyFilter(appliedFilters) || status !== "all" || searchInput.trim() !== "";

  return (
    <Page>
      <PageHeader
        title="Runs"
        eyebrow="Operations"
        description="Monitor workflow executions across namespaces."
        meta={
          <>
            <span class="h-2 w-2 rounded-full bg-success" />
            <span>Auto-refresh 5s</span>
          </>
        }
        actions={
          <button
            class="btn btn-sm bg-base-100 border-base-content/15 gap-2"
            onClick={() => refresh()}
          >
            <span aria-hidden="true">↻</span>
            Refresh
          </button>
        }
      />

      <StatsBar
        onPickStatus={(s) => {
          setStatus(s ?? "all");
        }}
      />

      {/* Filter strip: status quick-pick chips beside the smart search, so
          the most-common filter stays a single click away. Source
          filtering lives in the smart search as `source:schedule` /
          `sourceId:orders-every-15s` clauses. */}
      <div class="flex flex-col gap-3 xl:flex-row xl:items-start xl:justify-between">
        <div class="flex flex-wrap gap-1">
          {STATUS_FILTERS.map((s) => {
            const active = status === s;
            const label = statusFilterLabel(s);
            return (
              <button
                class={`btn btn-sm px-2.5 ${active ? "bg-primary/15 text-primary border-transparent hover:bg-primary/20" : "btn-ghost text-base-content/65"}`}
                aria-pressed={active}
                onClick={() => setStatus(s)}
              >
                {label}
              </button>
            );
          })}
        </div>

        {/* Smart search row: one input handles id, name, type, version,
            namespace, and metadata via `field:value` / `key=value` syntax;
            bare text falls back to id-or-name lookup on submit. Inline
            suggestions fire while the cursor is inside a name:/type:/
            namespace: clause. */}
        <div class="flex min-w-0 flex-1 items-start gap-2 xl:max-w-xl">
          <div class="flex-1 min-w-0">
            <SmartSearchInput
              value={searchInput}
              onChange={setSearchInput}
              onSubmit={() => void submitSearch()}
              onBlurCommit={() => {
                if (searchInput.trim() !== "") void submitSearch();
              }}
              pools={pools}
              placeholder={
                hasAnyFilter(appliedFilters)
                  ? "Add another clause… (Enter to apply)"
                  : "Search by ID, name or filter…"
              }
              title={
                "One field replaces id/name/type/version/namespace/metadata.\n" +
                "Examples:\n" +
                "  wf-abc123                        — find run by id (jumps if exact)\n" +
                "  onboarding                       — name shortcut\n" +
                "  name:onboarding type:webhook     — structured field filter\n" +
                'name:"my workflow" version:v2     — quote values with spaces\n' +
                "  userId=u_42 retries=3 dryRun=true — metadata (JSON values parse)\n" +
                "Tab / Enter to accept a suggestion · Press Enter to apply."
              }
              onClearInput={() => setSearchInput("")}
            />
            {/* Active filter chips — click the × to drop one. Sourced from
                `appliedFilters`, not the input, so chips are the canonical
                representation once the user commits. */}
            {hasAnyFilter(appliedFilters) && (
              <div class="flex items-center gap-1 flex-wrap mt-2">
                {(
                  ["name", "type", "version", "namespace", "id", "source", "sourceId"] as const
                ).map((f) =>
                  appliedFilters[f] ? (
                    <FilterChip
                      label={`${f}: ${appliedFilters[f]}`}
                      onRemove={() => removeClause(f)}
                    />
                  ) : null,
                )}
                {appliedFilters.metadata &&
                  Object.entries(appliedFilters.metadata).map(([k, v]) => (
                    <FilterChip
                      label={`${k}=${typeof v === "string" ? v : JSON.stringify(v)}`}
                      onRemove={() => removeClause("metadata", k)}
                    />
                  ))}
              </div>
            )}
          </div>
          {hasFilters && (
            <button class="btn btn-sm btn-ghost anim-fade-in" onClick={clearAllFilters}>
              Clear
            </button>
          )}
        </div>
      </div>

      {error && (
        <div class="alert alert-error text-sm">
          <span>Failed to load: {error.message}</span>
        </div>
      )}

      <div class="card bg-base-100 shadow-sm overflow-hidden border border-base-content/10">
        <div class="overflow-x-auto">
          <table class="table table-sm">
            <thead>
              <tr class="bg-base-200 text-xs uppercase tracking-wider text-base-content/50">
                <th>ID</th>
                <SortableTh col="name" label="Name" sort={sort} onClick={cycleSort} />
                <th>Recent</th>
                <th>Type</th>
                <th>Namespace</th>
                <SortableTh col="status" label="Status" sort={sort} onClick={cycleSort} />
                <SortableTh col="createdAt" label="Started" sort={sort} onClick={cycleSort} />
                <SortableTh col="duration" label="Duration" sort={sort} onClick={cycleSort} />
              </tr>
            </thead>
            <tbody>
              {loading && !data && <SkeletonRows rows={10} cols={8} />}
              {data && data.runs.length === 0 && !loading && (
                <tr>
                  <td colSpan={8} class="text-center py-12">
                    <div class="text-base-content/50">No runs match the current filters</div>
                  </td>
                </tr>
              )}
              {data?.runs.map((r) => (
                <tr
                  class="hover:bg-base-200/80 cursor-pointer"
                  onClick={() => onOpen(r.workflowId)}
                >
                  <td
                    class="font-mono text-xs text-base-content/65 max-w-[14rem] truncate"
                    title={r.workflowId}
                  >
                    {r.workflowId}
                  </td>
                  <td class="font-medium">{r.workflowName}</td>
                  <td>
                    <Sparkline runs={sparklines[r.workflowName] ?? []} />
                  </td>
                  <td class="text-base-content/60">{r.workflowType ?? "—"}</td>
                  <td>
                    {r.namespace ? (
                      <span class="badge badge-sm badge-ghost font-mono">{r.namespace}</span>
                    ) : (
                      <span class="text-base-content/40">—</span>
                    )}
                  </td>
                  <td>
                    <StatusBadge status={r.status} />
                  </td>
                  <td class="text-base-content/60" title={r.startedAt ?? r.createdAt}>
                    {/* Prefer startedAt — the real "this run began
                        executing" moment. Falls back to createdAt for
                        pending runs that haven't picked up a worker yet.
                        Same anchor the duration column uses, so "Started"
                        and "Duration" line up across reused rows that
                        survived a startFreshRun bump. */}
                    {formatRelative(r.startedAt ?? r.createdAt)}
                  </td>
                  <td class="tabular-nums">{formatDuration(r.totalMs)}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>

        {/* Pagination */}
        <div class="flex items-center justify-between px-4 py-2 border-t border-base-content/10 text-sm">
          <div class="text-base-content/60">
            {data && data.runs.length > 0 ? (
              <>
                Page {page} ·{" "}
                <span class="font-mono">
                  {(page - 1) * PAGE_SIZE + 1}–{(page - 1) * PAGE_SIZE + data.runs.length}
                </span>
              </>
            ) : (
              "—"
            )}
          </div>
          <div class="flex gap-1">
            <button
              class="btn btn-sm btn-ghost"
              disabled={page <= 1}
              onClick={() => setPage((p) => Math.max(1, p - 1))}
            >
              ← Prev
            </button>
            <button
              class="btn btn-sm btn-ghost"
              disabled={!data || data.runs.length < PAGE_SIZE}
              onClick={() => setPage((p) => p + 1)}
            >
              Next →
            </button>
          </div>
        </div>
      </div>
    </Page>
  );
}

function SortableTh({
  col,
  label,
  sort,
  onClick,
}: {
  col: WorkflowOrderBy;
  label: string;
  sort: { orderBy: WorkflowOrderBy; orderDir: "asc" | "desc" } | null;
  onClick: (col: WorkflowOrderBy) => void;
}) {
  const active = sort?.orderBy === col;
  const indicator = active ? (sort!.orderDir === "asc" ? "▲" : "▼") : "";
  return (
    <th
      class="cursor-pointer select-none hover:text-base-content"
      onClick={() => onClick(col)}
      title={
        active
          ? sort!.orderDir === "desc"
            ? `Sorted ${label} descending. Click to reverse.`
            : `Sorted ${label} ascending. Click to clear.`
          : `Click to sort by ${label}.`
      }
    >
      <span class="inline-flex items-center gap-1">
        {label}
        <span class={`text-[0.6rem] ${active ? "opacity-100" : "opacity-20"}`}>
          {indicator || "↕"}
        </span>
      </span>
    </th>
  );
}

const VALID_ORDER_BY: ReadonlyArray<WorkflowOrderBy> = [
  "createdAt",
  "startedAt",
  "completedAt",
  "duration",
  "status",
  "name",
];

/**
 * Fold the next clause-set into the previous one. Per-field next-wins for
 * scalars; metadata merges by key so successive `userId=u_42` then
 * `priority=high` keeps both. `freeText` is promoted to `name` after merge
 * via `promoteFreeText` so the chip row only ever shows scoped clauses.
 */
function mergeFilters(prev: ParsedSearchQuery, next: ParsedSearchQuery): ParsedSearchQuery {
  const merged: ParsedSearchQuery = {
    name: next.name ?? prev.name,
    type: next.type ?? prev.type,
    version: next.version ?? prev.version,
    namespace: next.namespace ?? prev.namespace,
    id: next.id ?? prev.id,
    freeText: next.freeText ?? prev.freeText,
  };
  const meta = { ...prev.metadata, ...next.metadata };
  if (Object.keys(meta).length > 0) merged.metadata = meta;
  return promoteFreeText(merged);
}

/**
 * Treat unscoped text as a `name` shortcut once the user commits — the
 * chip row is more readable as `name: foo` than `(free text)`. Only
 * promotes when there's no explicit `name` already.
 */
function promoteFreeText(q: ParsedSearchQuery): ParsedSearchQuery {
  if (!q.freeText) return q;
  if (q.name) {
    // An explicit name beats the bare token — drop free text entirely so we
    // don't carry stale state through the URL.
    const { freeText: _drop, ...rest } = q;
    return rest;
  }
  const { freeText, ...rest } = q;
  return { ...rest, name: freeText };
}

function parseSortParam(
  raw: string | null | undefined,
): { orderBy: WorkflowOrderBy; orderDir: "asc" | "desc" } | null {
  if (!raw) return null;
  const [col, dir] = raw.split(":");
  const orderBy = VALID_ORDER_BY.find((c) => c === col);
  if (!orderBy) return null;
  const orderDir: "asc" | "desc" = dir === "asc" ? "asc" : "desc";
  return { orderBy, orderDir };
}

/**
 * Build the smart-search text from per-field URL params (`?name=`,
 * `?type=`, `?version=`, `?metadata=`). Returns "" when none are present.
 */
function buildQueryFromFieldParams(qp: URLSearchParams | undefined): string {
  if (!qp) return "";
  const parts: string[] = [];
  for (const f of ["name", "type", "version", "namespace"] as const) {
    const v = qp.get(f);
    if (v) parts.push(quoteIfNeeded(`${f}:${v}`, v));
  }
  const metadataRaw = qp.get("metadata");
  if (metadataRaw) {
    try {
      const obj = JSON.parse(metadataRaw);
      if (obj && typeof obj === "object" && !Array.isArray(obj)) {
        for (const [k, v] of Object.entries(obj as Record<string, unknown>)) {
          const s = typeof v === "string" ? v : JSON.stringify(v);
          parts.push(quoteIfNeeded(`${k}=${s}`, s));
        }
      }
    } catch {
      // Drop malformed metadata silently — same forgiveness as the route.
    }
  }
  return parts.join(" ");
}

function quoteIfNeeded(token: string, value: string): string {
  if (!/[\s"]/.test(value)) return token;
  // Replace the unquoted value with a quoted version, preserving the
  // `field:` or `key=` prefix.
  const sep =
    token.indexOf(":") >= 0 && (token.indexOf("=") < 0 || token.indexOf(":") < token.indexOf("="))
      ? ":"
      : "=";
  const sepIdx = token.indexOf(sep);
  const prefix = token.slice(0, sepIdx + 1);
  return `${prefix}"${value.replace(/"/g, '\\"')}"`;
}

function FilterChip({ label, onRemove }: { label: string; onRemove: () => void }) {
  return (
    <span class="badge badge-sm badge-outline gap-1 font-mono anim-fade-in">
      {label}
      <button
        class="text-base-content/60 hover:text-error leading-none"
        aria-label={`Remove ${label}`}
        onClick={onRemove}
      >
        ×
      </button>
    </span>
  );
}
