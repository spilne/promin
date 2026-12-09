// ---------------------------------------------------------------------------
// LiveScoreSummary — the agent page's one-line live-score summary: per
// scorer, this week's mean and failing rate, flagged when the failing rate
// rose sharply, linking to the Evals page's Live tab. Hidden while the
// agent has no live scores (or the server does not score live turns).
// ---------------------------------------------------------------------------

import { api } from "../../api/client.ts";
import { useFetch } from "../../hooks/use-fetch.ts";

export function LiveScoreSummary(props: { agentId: string; namespaceId: string }) {
  const { data } = useFetch(
    () =>
      api
        .liveSummary({ namespaceId: props.namespaceId, agentId: props.agentId })
        // Optional: absent live scoring hides the summary.
        .catch(() => null),
    [props.agentId, props.namespaceId],
    60_000,
  );
  const scorers = (data?.scorers ?? []).filter((s) => s.recent.count > 0);
  if (scorers.length === 0) return null;
  const href = `#/evals?tab=live&agent=${encodeURIComponent(props.agentId)}`;
  return (
    <div class="flex flex-wrap items-center gap-1 text-[11px]">
      <span class="text-base-content/50">Live scores, 7 days:</span>
      {scorers.map((s) => (
        <a
          class={`badge badge-sm gap-1 font-mono ${s.alert ? "badge-warning" : "badge-ghost"}`}
          href={href}
          title={`${s.recent.count} scored${
            s.recent.failRate !== null ? `, ${Math.round(s.recent.failRate * 100)}% failing` : ""
          }${s.alert ? " — failing rate rose sharply this week" : ""}`}
        >
          {s.scorerId}
          <span>{s.recent.meanValue === null ? "—" : s.recent.meanValue.toFixed(2)}</span>
        </a>
      ))}
      <a class="link text-base-content/50" href={href}>
        Live tab
      </a>
    </div>
  );
}
