// ---------------------------------------------------------------------------
// liveScoredFromRecipe — bridge an agent recipe's live-scoring field into
// the decorator.
//
// A `RegisteredAgent` recipe carries JSON, not live objects: its
// `backend.liveScoring` names scorers (`{ scorerRefs, sampling,
// maxConcurrent }`). The host keeps a catalog of named scorers; this module
// looks the refs up in it and returns a `liveScored` agent — or, for a host
// that hooks its own turn paths, the bare `LiveScorer` behind it
// (`liveScorerFromRecipe`). Both share one resolution.
//
// `liveScorerCatalogFromSpecs` builds such a catalog from `ScorerSpec` JSON
// — the shapes a suite names — resolved with the same `resolveScorerSpec`,
// restricted to the reference-free kinds a production run can be judged by.
// ---------------------------------------------------------------------------

import type { Agent, AgentLiveScoringRecipe, LLMProvider, ModelCostRates } from "@promin/agent";
import type { WallClock } from "@promin/workflow";
import { prepareScorerSpec } from "../suite/kind.ts";
import { resolveScorerSpec, type ResolveEvalSuiteDeps } from "../suite/resolve.ts";
import type { JudgeModelRef, ScorerSpec } from "../suite/types.ts";
import type { Scorer } from "../types.ts";
import { liveScored } from "./live-scored.ts";
import { createLiveScorer, type LiveScorer } from "./live-scorer.ts";
import type { LiveRunContext, LiveScoreSink, LiveScoringConfig } from "./types.ts";

/** Declarative live-scoring config: the recipe's `backend.liveScoring` field. */
export type LiveScoringRecipeConfig = AgentLiveScoringRecipe;

/** Most scorer refs one recipe may name. */
export const MAX_LIVE_SCORER_REFS = 16;
/** Most turns one recipe may have scored at once. */
export const MAX_LIVE_RECIPE_CONCURRENCY = 64;

/** Scorer kinds a live scorer catalog may hold: those that need no expected answer. */
export const LIVE_SCORER_KINDS: ReadonlyArray<ScorerSpec["kind"]> = [
  "regexMatch",
  "llmJudge",
  "toolTrajectory",
  "budget",
  "faithfulness",
  "hallucination",
  "answerRelevancy",
  "toxicity",
  "bias",
  "toolCallAccuracy",
];

/** The run a per-run catalog entry builds its scorer for. */
export type LiveRunScorerContext = LiveRunContext & { readonly runId: string };

/**
 * A catalog entry: a scorer, or a builder called once per scored run (so a
 * host can attribute a judge's spend to the run it judged).
 */
export type LiveScorerEntry = Scorer | ((context: LiveRunScorerContext) => Scorer);

/** Scorer name to implementation — the host's resolvable live scorer set. */
export type LiveScorerCatalog = Readonly<Record<string, LiveScorerEntry>>;

/**
 * What is wrong with a recipe's live-scoring field, or undefined when it is
 * valid: a non-empty list of distinct refs (at most `MAX_LIVE_SCORER_REFS`),
 * a sampling rate in 0..1 and a concurrency in 1..`MAX_LIVE_RECIPE_CONCURRENCY`.
 * Given the catalog's names (`refs`), every ref must be one of them.
 */
export function liveScoringRecipeProblems(params: {
  readonly config: LiveScoringRecipeConfig;
  readonly refs?: ReadonlyArray<string>;
}): string | undefined {
  const { config } = params;
  if (config.scorerRefs.length === 0) return "scorerRefs must name at least one scorer";
  if (config.scorerRefs.length > MAX_LIVE_SCORER_REFS) {
    return `scorerRefs may name at most ${MAX_LIVE_SCORER_REFS} scorers`;
  }
  const duplicate = config.scorerRefs.find((ref, i) => config.scorerRefs.indexOf(ref) !== i);
  if (duplicate !== undefined) return `scorerRefs names "${duplicate}" twice`;
  if (params.refs !== undefined) {
    const unknown = config.scorerRefs.filter((ref) => !params.refs!.includes(ref));
    if (unknown.length > 0) {
      const offered = params.refs.length > 0 ? params.refs.join(", ") : "none";
      return `unknown live scorer ${unknown.map((ref) => `"${ref}"`).join(", ")} (this server offers: ${offered})`;
    }
  }
  const rate = config.sampling?.rate;
  if (rate !== undefined && (!Number.isFinite(rate) || rate < 0 || rate > 1)) {
    return "sampling.rate must be a number in 0..1";
  }
  const max = config.maxConcurrent;
  if (
    max !== undefined &&
    (!Number.isInteger(max) || max < 1 || max > MAX_LIVE_RECIPE_CONCURRENCY)
  ) {
    return `maxConcurrent must be an integer in 1..${MAX_LIVE_RECIPE_CONCURRENCY}`;
  }
  return undefined;
}

/** The judge resolution deps a spec catalog reads. */
export type LiveJudgeDeps = Pick<ResolveEvalSuiteDeps, "judges" | "models">;

/**
 * Wraps a judge LLM for one scored run. `context` is the same object for
 * every judge of one run, so a host can key per-run state on it. Exactly
 * one of `judgeRef` / `model` says how the judge was named.
 */
export type LiveJudgeWrapper = (params: {
  readonly judge: LLMProvider;
  readonly context: LiveRunScorerContext;
  readonly judgeRef?: string;
  readonly model?: JudgeModelRef;
}) => LLMProvider;

/**
 * Build a live scorer catalog from named `ScorerSpec`s. Each spec is
 * validated (reference-free kinds only) and resolved once up front, so a
 * missing judge fails here, not on the first scored turn. A spec without an
 * `id` scores under its catalog name.
 *
 * With `wrapJudge`, every entry is a per-run builder whose judge LLM is
 * wrapped for that run (e.g. to meter its spend); without, entries are
 * plain scorers. Throws an `Error` naming the bad entry.
 */
export function liveScorerCatalogFromSpecs(params: {
  readonly specs: Readonly<Record<string, unknown>>;
  readonly deps?: LiveJudgeDeps;
  readonly wrapJudge?: LiveJudgeWrapper;
}): LiveScorerCatalog {
  const deps = params.deps ?? {};
  const catalog: Record<string, LiveScorerEntry> = {};
  for (const [name, raw] of Object.entries(params.specs)) {
    const fail = (message: string): never => {
      throw new Error(`live scorer "${name}": ${message}`);
    };
    const prepared = prepareScorerSpec({ raw, fail, at: "spec" });
    if (!LIVE_SCORER_KINDS.includes(prepared.kind)) {
      fail(`"${prepared.kind}" needs an expected answer, which production turns lack`);
    }
    const spec: ScorerSpec = { ...prepared, id: prepared.id ?? name };
    const scorer = resolveScorerSpec({ spec, deps });
    const wrap = params.wrapJudge;
    catalog[name] =
      wrap === undefined
        ? scorer
        : (context) => resolveScorerSpec({ spec, deps: wrappedDeps({ deps, wrap, context }) });
  }
  return catalog;
}

function wrappedDeps(params: {
  deps: LiveJudgeDeps;
  wrap: LiveJudgeWrapper;
  context: LiveRunScorerContext;
}): LiveJudgeDeps {
  const { deps, wrap, context } = params;
  const models = deps.models;
  return {
    ...(deps.judges !== undefined && {
      judges: Object.fromEntries(
        Object.entries(deps.judges).map(([judgeRef, judge]) => [
          judgeRef,
          wrap({ judge, context, judgeRef }),
        ]),
      ),
    }),
    ...(models !== undefined && {
      models: (model) => {
        const judge = models(model);
        return judge === undefined ? undefined : wrap({ judge, context, model });
      },
    }),
  };
}

export interface LiveScorerFromRecipeParams {
  readonly config: LiveScoringRecipeConfig;
  /** Scorer name to implementation — the host's resolvable scorer set. */
  readonly scorerCatalog: LiveScorerCatalog;
  readonly sink: LiveScoreSink;
  readonly agentId?: string;
  readonly rates?: ModelCostRates;
  readonly clock?: WallClock;
  readonly onError?: (err: unknown) => void;
  readonly onDropped?: (runId: string) => void;
}

export interface LiveScoredFromRecipeParams<Input, Output> extends LiveScorerFromRecipeParams {
  readonly agent: Agent<Input, Output>;
}

/**
 * Resolve a recipe's live-scoring config into a `liveScored` agent.
 * Throws when a referenced scorer is absent from the catalog, and
 * `RangeError` for out-of-range sampling or concurrency.
 */
export function liveScoredFromRecipe<Input, Output>(
  params: LiveScoredFromRecipeParams<Input, Output>,
): Agent<Input, Output> {
  const { agent, ...rest } = params;
  return liveScored({ agent, ...recipeScoringConfig(rest) });
}

/**
 * Resolve a recipe's live-scoring config into a bare `LiveScorer`, for a
 * host that hands it each finished turn itself (`observe`) instead of
 * wrapping the agent. Same errors as `liveScoredFromRecipe`.
 */
export function liveScorerFromRecipe(params: LiveScorerFromRecipeParams): LiveScorer {
  return createLiveScorer(recipeScoringConfig(params));
}

function recipeScoringConfig(params: LiveScorerFromRecipeParams): LiveScoringConfig {
  const { config, scorerCatalog } = params;
  const entries = config.scorerRefs.map((ref) => {
    const entry = scorerCatalog[ref];
    if (entry === undefined) {
      throw new Error(`liveScoredFromRecipe: scorer "${ref}" not found in the catalog`);
    }
    return entry;
  });
  const perRun = entries.some((entry) => typeof entry === "function");
  const scorers = perRun
    ? (context: LiveRunScorerContext) =>
        entries.map((entry) => (typeof entry === "function" ? entry(context) : entry))
    : entries.filter((entry): entry is Scorer => typeof entry !== "function");
  return {
    scorers,
    sink: params.sink,
    ...(config.sampling !== undefined && { sampling: config.sampling }),
    ...(config.maxConcurrent !== undefined && { maxConcurrent: config.maxConcurrent }),
    ...(params.agentId !== undefined && { agentId: params.agentId }),
    ...(params.rates !== undefined && { rates: params.rates }),
    ...(params.clock !== undefined && { clock: params.clock }),
    ...(params.onError !== undefined && { onError: params.onError }),
    ...(params.onDropped !== undefined && { onDropped: params.onDropped }),
  };
}
