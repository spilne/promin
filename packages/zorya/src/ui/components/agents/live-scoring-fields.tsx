// ---------------------------------------------------------------------------
// LiveScoringFields — the agent editor's "Live scoring" section
// (`backend.liveScoring`): which of this server's live scorers judge a
// sample of the agent's production turns, what share of turns is sampled
// and how many are scored at once. Scores show on the Evals page's Live tab.
// ---------------------------------------------------------------------------

import type { LiveScorerRef } from "../../api/client.ts";
import { toggleLiveScorer, type LiveScoringForm } from "../../lib/recipe-live-scoring-form.ts";

export function LiveScoringFields(props: {
  form: LiveScoringForm;
  /** The server's live scorer catalog; null when it does not score live turns. */
  refs: ReadonlyArray<LiveScorerRef> | null;
  onChange: (form: LiveScoringForm) => void;
}) {
  const { form, refs, onChange } = props;
  if (refs === null) {
    return (
      <div class="text-[11px] text-base-content/50">
        This server does not score live turns
        {form.scorerRefs.length > 0 && (
          <>
            {" "}
            — the recipe names <span class="font-mono">{form.scorerRefs.join(", ")}</span>; clear
            them to save it here.{" "}
            <button
              type="button"
              class="link"
              onClick={() => onChange({ ...form, scorerRefs: [] })}
            >
              Clear
            </button>
          </>
        )}
      </div>
    );
  }
  const known = new Set(refs.map((r) => r.ref));
  const missing = form.scorerRefs.filter((ref) => !known.has(ref));
  return (
    <div class="space-y-2">
      <div class="text-[10px] text-base-content/50">
        Pick scorers to judge a sample of this agent's turns after they finish (never delaying a
        reply). Judge scorers call an LLM; their spend counts against the namespace budget.
      </div>
      {refs.length === 0 && (
        <div class="text-[11px] text-base-content/50">
          The server offers no live scorers (configure <span class="font-mono">live.scorers</span>{" "}
          or <span class="font-mono">live.judge</span> on <span class="font-mono">ZoryaEvals</span>
          ).
        </div>
      )}
      <div class="space-y-1">
        {refs.map((r) => (
          <label class="flex items-start gap-2 cursor-pointer" key={r.ref}>
            <input
              type="checkbox"
              class="checkbox checkbox-xs mt-0.5"
              checked={form.scorerRefs.includes(r.ref)}
              onChange={() => onChange(toggleLiveScorer({ form, ref: r.ref }))}
            />
            <span class="text-xs">
              <span class="font-mono">{r.ref}</span>
              <span class="text-base-content/50">
                {" "}
                · {r.label}, passes at {r.threshold}
                {r.judge !== undefined && <> · judge {r.judge}</>}
              </span>
              {r.description && (
                <span class="block text-[10px] text-base-content/50">{r.description}</span>
              )}
            </span>
          </label>
        ))}
        {missing.map((ref) => (
          <label class="flex items-center gap-2 cursor-pointer text-warning" key={ref}>
            <input
              type="checkbox"
              class="checkbox checkbox-xs"
              checked
              onChange={() => onChange(toggleLiveScorer({ form, ref }))}
            />
            <span class="text-xs">
              <span class="font-mono">{ref}</span> — not offered by this server
            </span>
          </label>
        ))}
      </div>
      <div class="grid grid-cols-2 gap-3">
        <label class="form-control">
          <span class="text-[10px] text-base-content/50 mb-1">Sample rate (% of turns)</span>
          <input
            class="input input-bordered input-sm font-mono"
            type="number"
            min="0"
            max="100"
            step="1"
            placeholder="100"
            value={form.ratePercent}
            onInput={(e) =>
              onChange({ ...form, ratePercent: (e.target as HTMLInputElement).value })
            }
          />
        </label>
        <label class="form-control">
          <span class="text-[10px] text-base-content/50 mb-1">Max scored at once</span>
          <input
            class="input input-bordered input-sm font-mono"
            type="number"
            min="1"
            max="64"
            placeholder="4"
            value={form.maxConcurrent}
            onInput={(e) =>
              onChange({ ...form, maxConcurrent: (e.target as HTMLInputElement).value })
            }
          />
        </label>
      </div>
    </div>
  );
}
