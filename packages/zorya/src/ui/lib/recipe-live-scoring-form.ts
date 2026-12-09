// ---------------------------------------------------------------------------
// recipe-live-scoring-form — the agent edit-drawer's "Live scoring" fields
// (`backend.liveScoring`) as form state: which of the host's live scorers
// judge a sample of the agent's production turns, the sampling rate and the
// concurrency cap.
//
// Rate and concurrency are strings so a blank field (the default) stays
// distinct from "0".
// ---------------------------------------------------------------------------

import type { AgentLiveScoringRecipe } from "@promin/agent/browser";

export interface LiveScoringForm {
  /** Picked scorer refs, in pick order. */
  readonly scorerRefs: ReadonlyArray<string>;
  /** Percent of turns scored, 0..100; blank = all. */
  readonly ratePercent: string;
  /** Most turns scored at once; blank = host default. */
  readonly maxConcurrent: string;
}

/** Most turns one recipe may have scored at once (the server's limit). */
const MAX_CONCURRENT = 64;

export function initLiveScoringForm(recipe: AgentLiveScoringRecipe | undefined): LiveScoringForm {
  return {
    scorerRefs: [...(recipe?.scorerRefs ?? [])],
    ratePercent:
      recipe?.sampling !== undefined ? String(Math.round(recipe.sampling.rate * 1000) / 10) : "",
    maxConcurrent: recipe?.maxConcurrent !== undefined ? String(recipe.maxConcurrent) : "",
  };
}

/** Add or remove one scorer ref. */
export function toggleLiveScorer(params: { form: LiveScoringForm; ref: string }): LiveScoringForm {
  const { form, ref } = params;
  const picked = form.scorerRefs.includes(ref)
    ? form.scorerRefs.filter((item) => item !== ref)
    : [...form.scorerRefs, ref];
  return { ...form, scorerRefs: picked };
}

/**
 * The recipe's `liveScoring` from the form: undefined when no scorer is
 * picked (the agent is not scored), an error naming a bad field otherwise.
 */
export function buildLiveScoring(
  form: LiveScoringForm,
): { liveScoring: AgentLiveScoringRecipe | undefined } | { error: string } {
  if (form.scorerRefs.length === 0) return { liveScoring: undefined };
  const rateRaw = form.ratePercent.trim();
  let rate: number | undefined;
  if (rateRaw) {
    const percent = Number(rateRaw);
    if (!Number.isFinite(percent) || percent < 0 || percent > 100) {
      return { error: "Live scoring: sample rate must be a percentage from 0 to 100" };
    }
    rate = percent / 100;
  }
  const maxRaw = form.maxConcurrent.trim();
  let maxConcurrent: number | undefined;
  if (maxRaw) {
    maxConcurrent = Number(maxRaw);
    if (!Number.isInteger(maxConcurrent) || maxConcurrent < 1 || maxConcurrent > MAX_CONCURRENT) {
      return {
        error: `Live scoring: max scored at once must be a whole number 1–${MAX_CONCURRENT}`,
      };
    }
  }
  return {
    liveScoring: {
      scorerRefs: [...form.scorerRefs],
      ...(rate !== undefined && { sampling: { rate } }),
      ...(maxConcurrent !== undefined && { maxConcurrent }),
    },
  };
}
