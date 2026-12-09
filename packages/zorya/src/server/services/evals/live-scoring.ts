// ---------------------------------------------------------------------------
// ZoryaLiveScoring — score a sample of agents' production turns.
//
//   - Config: on the agent recipe. `backend.liveScoring = { scorerRefs,
//     sampling?, maxConcurrent? }` names scorers in this host's live scorer
//     catalog; it is authored in the agent Designer and versioned with the
//     recipe. The catalog is host config: named `ScorerSpec`s, plus the
//     prebuilt judge pack (faithfulness, toxicity, ...) under their kind
//     names when a default judge is configured.
//   - Hook: the agent routes call `begin(...)` when a turn starts (with the
//     recipe's field) and hand its run to the returned observer once they
//     have it. Everything after that is off the request path: the recipe is
//     resolved through `liveScorerFromRecipe` (one scorer per agent version,
//     so `maxConcurrent` is per agent), the run is sampled deterministically
//     by its run id, and a sampled run's scores land in the
//     `LiveScoreStore`. Nothing here can block or fail a turn: every fault
//     goes to `onError`.
//   - Judges: judge scorers name a host judge (`judgeRef`, the evals
//     service's `judges`) or a model (`model: { provider, id }`, resolved in
//     the agents' `ModelCatalog` like agent recipes). Each judge call's
//     tokens (and cost, for priced catalog models) are recorded in the
//     agents' budget ledger under the turn id `live-score:<runId>` in the
//     run's namespace — scoring spend counts against the namespace budget
//     and is told apart from turns by that prefix.
// ---------------------------------------------------------------------------

import {
  addUsage,
  EMPTY_USAGE,
  llmCallUsage,
  type AgentBackend,
  type AgentLiveScoringRecipe,
  type AgentRunOutput,
  type BudgetUsage,
  type LLMProvider,
  type ModelCatalog,
  type ModelCostRates,
  type UsageLedger,
} from "@promin/agent";
import {
  PACK_SCORER_SPEC_KINDS,
  SCORER_CATALOG,
  liveScoreStoreSink,
  liveScorerCatalogFromSpecs,
  liveScorerFromRecipe,
  liveScoringRecipeProblems,
  type JudgeSpec,
  type LiveRunScorerContext,
  type LiveScorer,
  type LiveScorerCatalog,
  type LiveScoreStore,
  type ScorerSpec,
} from "@promin/evals";
import { SystemWallClock, type WallClock } from "@promin/workflow";

/** Ledger turn-id prefix of live-scoring spend. */
export const LIVE_SCORE_SPEND_PREFIX = "live-score:";

export interface ZoryaLiveScoringConfig {
  /** Where scores are kept. */
  readonly store: LiveScoreStore;
  /**
   * Named live scorers recipes may reference, as `ScorerSpec` JSON
   * (reference-free kinds only). A spec without an `id` scores under its name.
   */
  readonly scorers?: Readonly<Record<string, ScorerSpec>>;
  /**
   * Default judge for the prebuilt judge pack. When set, every pack kind
   * (`faithfulness`, `hallucination`, `answerRelevancy`, `toxicity`, `bias`,
   * `toolCallAccuracy`) is offered under its kind name, judged by it, unless
   * `scorers` already names one so.
   */
  readonly judge?: JudgeSpec;
  /** Host judges judge scorers name by `judgeRef`. */
  readonly judges?: Readonly<Record<string, LLMProvider>>;
  /** Models judge scorers name by `model`, priced by their `pricing`. */
  readonly models?: ModelCatalog;
  /** Where judge spend is recorded (the agents' budget ledger). */
  readonly ledger?: UsageLedger;
  readonly clock?: WallClock;
  /** Scoring faults (never surfaced to a turn). Default: `console.warn`. */
  readonly onError?: (err: unknown) => void;
}

/** What the agent routes know about a turn when it starts. */
export interface LiveTurnStart {
  readonly agentId: string;
  readonly agentVersion: string;
  /** The recipe's `backend.liveScoring`; unset turns are not scored. */
  readonly liveScoring?: AgentLiveScoringRecipe;
  readonly namespaceId: string;
  readonly resourceId?: string;
  readonly threadId?: string;
  /** The turn's workflow id, when the route knows it. */
  readonly runId?: string;
  /** The turn's input (`ScorerInput.input`). */
  readonly input: unknown;
}

/** Hand a started turn's run over for (possible) scoring. Never throws. */
export type LiveTurnObserver = (run: AgentRunOutput<unknown>) => void;

/** The seam the agent routes call; `ZoryaLiveScoring` implements it. */
export interface LiveTurnHook {
  begin(turn: LiveTurnStart): LiveTurnObserver;
  /** What is wrong with a recipe's `liveScoring` on this host, or undefined. */
  recipeProblems(backend: AgentBackend): string | undefined;
}

/** One entry of the host's live scorer catalog, as the dashboard lists it. */
export interface LiveScorerRef {
  /** The name a recipe's `scorerRefs` uses (and the stored `scorerId`). */
  readonly ref: string;
  readonly kind: ScorerSpec["kind"];
  readonly label: string;
  readonly description: string;
  readonly category: string;
  /** The pass cutoff; scores below it count as failing. */
  readonly threshold: number;
  /** The judge it calls (`judgeRef` or `provider/id`), for judge scorers. */
  readonly judge?: string;
}

const noopObserver: LiveTurnObserver = () => {};

export class ZoryaLiveScoring implements LiveTurnHook {
  readonly store: LiveScoreStore;
  private readonly specs: Readonly<Record<string, ScorerSpec>>;
  private readonly catalog: LiveScorerCatalog;
  private readonly models: ModelCatalog | undefined;
  private readonly ledger: UsageLedger | undefined;
  private readonly clock: WallClock;
  private readonly onError: (err: unknown) => void;
  /** One scorer per agent, rebuilt when its version changes; null when unresolvable. */
  private readonly scorers = new Map<string, { version: string; scorer: LiveScorer | null }>();
  /** The spend meter of each scored run, keyed by the run's context object. */
  private readonly meters = new WeakMap<LiveRunScorerContext, SpendMeter>();

  /** Throws when a named spec is invalid or names a judge this host lacks. */
  constructor(config: ZoryaLiveScoringConfig) {
    this.store = config.store;
    this.models = config.models;
    this.ledger = config.ledger;
    this.clock = config.clock ?? SystemWallClock;
    this.onError = config.onError ?? ((err) => console.warn("[zorya] live scoring failed", err));
    const specs: Record<string, ScorerSpec> = {};
    const judge = config.judge;
    if (judge !== undefined) {
      for (const kind of PACK_SCORER_SPEC_KINDS) specs[kind] = { kind, ...judge };
    }
    Object.assign(specs, config.scorers ?? {});
    this.specs = specs;
    const models = config.models;
    this.catalog = liveScorerCatalogFromSpecs({
      specs,
      deps: {
        ...(config.judges !== undefined && { judges: config.judges }),
        ...(models !== undefined && {
          models: (model) => models.get(model.provider, model.id)?.llm,
        }),
      },
      wrapJudge: ({ judge: llm, context, model }) => {
        const rates =
          model !== undefined ? this.models?.get(model.provider, model.id)?.pricing : undefined;
        return this.meterFor(context).wrap({ llm, ...(rates !== undefined && { rates }) });
      },
    });
  }

  /** The current time on the scoring clock (what `sampledAt` is stamped with). */
  now(): number {
    return this.clock.currentTimeMs();
  }

  /** The catalog recipes may reference, sorted by name. */
  refs(): LiveScorerRef[] {
    return Object.entries(this.specs)
      .sort(([a], [b]) => a.localeCompare(b))
      .map(([ref, spec]) => {
        const entry = SCORER_CATALOG.find((item) => item.kind === spec.kind);
        const judge = "judgeRef" in spec || "model" in spec ? judgeName(spec) : undefined;
        return {
          ref,
          kind: spec.kind,
          label: entry?.label ?? spec.kind,
          description: entry?.description ?? "",
          category: entry?.category ?? "custom",
          threshold: spec.threshold ?? entry?.defaultThreshold ?? 1,
          ...(judge !== undefined && { judge }),
        };
      });
  }

  /** What is wrong with a recipe's live-scoring field on this host, or undefined. */
  recipeProblems(backend: AgentBackend): string | undefined {
    if (backend.type !== "local" || backend.liveScoring === undefined) return undefined;
    return liveScoringRecipeProblems({
      config: backend.liveScoring,
      refs: Object.keys(this.catalog),
    });
  }

  begin(turn: LiveTurnStart): LiveTurnObserver {
    const config = turn.liveScoring;
    if (config === undefined) return noopObserver;
    const startedAt = this.clock.currentTimeMs();
    return (run) => {
      try {
        const scorer = this.scorerFor({
          agentId: turn.agentId,
          version: turn.agentVersion,
          config,
        });
        scorer?.observe({
          run,
          input: turn.input,
          startedAt,
          context: {
            agentId: turn.agentId,
            agentVersion: turn.agentVersion,
            namespaceId: turn.namespaceId,
            ...(turn.resourceId !== undefined && { resourceId: turn.resourceId }),
            ...(turn.threadId !== undefined && { threadId: turn.threadId }),
            ...(turn.runId !== undefined && { runId: turn.runId }),
          },
        });
      } catch (err) {
        this.onError(err);
      }
    };
  }

  /** Resolves once every run taken so far has been scored (tests, shutdown). */
  async drain(): Promise<void> {
    await Promise.allSettled(
      [...this.scorers.values()].map(({ scorer }) => scorer?.drain() ?? Promise.resolve()),
    );
  }

  private scorerFor(params: {
    agentId: string;
    version: string;
    config: AgentLiveScoringRecipe;
  }): LiveScorer | null {
    const { agentId, version, config } = params;
    const existing = this.scorers.get(agentId);
    if (existing?.version === version) return existing.scorer;
    let scorer: LiveScorer | null = null;
    try {
      scorer = liveScorerFromRecipe({
        config,
        scorerCatalog: this.catalog,
        sink: liveScoreStoreSink({ store: this.store }),
        agentId,
        clock: this.clock,
        onError: this.onError,
      });
    } catch (err) {
      // A recipe naming a scorer this host no longer offers: reported once
      // per version, and its turns go unscored.
      this.onError(err);
    }
    this.scorers.set(agentId, { version, scorer });
    return scorer;
  }

  private meterFor(context: LiveRunScorerContext): SpendMeter {
    const existing = this.meters.get(context);
    if (existing !== undefined) return existing;
    const meter = new SpendMeter({
      ...(this.ledger !== undefined && { ledger: this.ledger }),
      turnId: `${LIVE_SCORE_SPEND_PREFIX}${context.runId}`,
      namespaceId: context.namespaceId ?? "default",
      ...(context.agentId !== undefined && { agentId: context.agentId }),
      onError: this.onError,
    });
    this.meters.set(context, meter);
    return meter;
  }
}

function judgeName(spec: JudgeSpec): string | undefined {
  if (spec.judgeRef !== undefined) return spec.judgeRef;
  if (spec.model !== undefined) return `${spec.model.provider}/${spec.model.id}`;
  return undefined;
}

/**
 * Sums the spend of one scored run's judge calls and records the running
 * total in the ledger after each call (the ledger keeps the larger value of
 * a turn's fields, so recording a growing total is exact).
 */
class SpendMeter {
  private total: BudgetUsage = EMPTY_USAGE;
  private writes: Promise<unknown> = Promise.resolve();

  constructor(
    private readonly params: {
      readonly ledger?: UsageLedger;
      readonly turnId: string;
      readonly namespaceId: string;
      readonly agentId?: string;
      readonly onError: (err: unknown) => void;
    },
  ) {}

  wrap(params: { readonly llm: LLMProvider; readonly rates?: ModelCostRates }): LLMProvider {
    const { llm, rates } = params;
    return {
      chat: async (chatParams) => {
        const response = await llm.chat(chatParams);
        this.add(llmCallUsage({ usage: response.usage, rates }));
        return response;
      },
    };
  }

  private add(usage: BudgetUsage): void {
    const ledger = this.params.ledger;
    if (ledger === undefined) return;
    this.total = addUsage(this.total, usage);
    const total = this.total;
    // Serialized so a slower earlier write never lands after a later one.
    this.writes = this.writes.then(() =>
      ledger
        .record({
          turnId: this.params.turnId,
          namespaceId: this.params.namespaceId,
          ...(this.params.agentId !== undefined && { agentId: this.params.agentId }),
          usage: total,
        })
        .catch(this.params.onError),
    );
  }
}
