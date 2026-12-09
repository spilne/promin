// ---------------------------------------------------------------------------
// createLiveScorer — the engine behind live scoring.
//
// `observe` is handed one finished (or still streaming) agent run. It
// decides synchronously whether the run is sampled — a deterministic hash
// of the run's sample key against the rate, so the same run always samples
// the same way — and, on a hit with a free slot, scores it off the request
// path: waits for the run to settle, adapts it with `toEvalOutput`, runs
// every scorer, and pushes one `LiveScore` to the sink.
//
// Load-bearing constraints: `observe` never throws and never waits; a
// throwing scorer is swallowed via `onError`; a sampling miss skips
// `toEvalOutput` and the scorers entirely; at most `maxConcurrent` runs are
// scored at once (the rest are dropped, `onDropped`).
// ---------------------------------------------------------------------------

import type { AgentRunOutput } from "@promin/agent";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import { stringifyValue } from "../scorers/stringify.ts";
import { toEvalOutput } from "../targets/to-eval-output.ts";
import type { EvalOutput, Scorer } from "../types.ts";
import {
  DEFAULT_LIVE_MAX_CONCURRENT,
  LIVE_EXCERPT_CHARS,
  type LiveRunContext,
  type LiveScore,
  type LiveScoredResult,
  type LiveScoringConfig,
} from "./types.ts";

/** One run handed to `LiveScorer.observe`. */
export interface LiveObservation {
  readonly run: AgentRunOutput<unknown>;
  /** The run's input, as the scorers see it (`ScorerInput.input`). */
  readonly input: unknown;
  /** When the run started (the scorer's clock), for `metrics.latencyMs`. */
  readonly startedAt: number;
  readonly context?: LiveRunContext;
}

export interface LiveScorer {
  /**
   * Sample the run and, on a hit, score it in the background. Resolves
   * nothing and never throws: returns whether the run was taken for
   * scoring (false on a sampling miss or a drop at the concurrency cap).
   */
  observe(observation: LiveObservation): boolean;
  /** Runs being scored right now. */
  readonly inFlight: number;
  /** Resolves once every run taken so far has finished scoring (tests, shutdown). */
  drain(): Promise<void>;
}

/**
 * Deterministic sampling: hash `key` (FNV-1a, 32 bits) into 0..1 and take it
 * when it falls below `rate`. Rate 1 takes every key, rate 0 none.
 */
export function sampleRun(params: { readonly key: string; readonly rate: number }): boolean {
  if (params.rate >= 1) return true;
  if (params.rate <= 0) return false;
  let hash = 0x811c9dc5;
  for (let i = 0; i < params.key.length; i += 1) {
    hash ^= params.key.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash / 0x1_0000_0000 < params.rate;
}

/**
 * Build a live scorer. Throws `RangeError` for a sampling rate outside 0..1
 * or a non-positive `maxConcurrent`.
 */
export function createLiveScorer(config: LiveScoringConfig): LiveScorer {
  const rate = config.sampling?.rate ?? 1;
  if (!Number.isFinite(rate) || rate < 0 || rate > 1) {
    throw new RangeError(`liveScored: sampling.rate must be in 0..1, got ${rate}`);
  }
  const maxConcurrent = config.maxConcurrent ?? DEFAULT_LIVE_MAX_CONCURRENT;
  if (!Number.isInteger(maxConcurrent) || maxConcurrent < 1) {
    throw new RangeError(
      `liveScored: maxConcurrent must be a positive integer, got ${maxConcurrent}`,
    );
  }
  const clock: WallClock = config.clock ?? SystemWallClock;
  const onError = config.onError ?? noop;
  const pending = new Set<Promise<void>>();
  let inFlight = 0;

  const score = async (params: {
    observation: LiveObservation;
    context: LiveRunContext & { readonly runId: string };
  }): Promise<void> => {
    const { observation, context } = params;
    // Wait for the run to settle. A run that failed or was cancelled has
    // nothing to judge, and its failure is the caller's to report.
    const [settled] = await Promise.allSettled([observation.run.messages]);
    if (settled.status === "rejected") return;
    const sampledAt = clock.currentTimeMs();
    let output: EvalOutput;
    try {
      output = await toEvalOutput({
        run: observation.run,
        latencyMs: sampledAt - observation.startedAt,
        ...(config.rates !== undefined && { rates: config.rates }),
      });
    } catch (err) {
      // A run that failed has nothing to judge.
      onError(err);
      return;
    }
    const scorers: ReadonlyArray<Scorer> =
      typeof config.scorers === "function" ? config.scorers(context) : config.scorers;
    const scores: LiveScoredResult[] = [];
    for (const scorer of scorers) {
      try {
        const result = await scorer.score({ input: observation.input, output });
        scores.push({
          ...result,
          ...(scorer.threshold !== undefined && {
            threshold: scorer.threshold,
            passed: result.value >= scorer.threshold,
          }),
        });
      } catch (err) {
        onError(err);
      }
    }
    if (scores.length === 0) return;
    const liveScore: LiveScore = {
      runId: context.runId,
      agentId: context.agentId ?? config.agentId ?? "agent",
      ...(context.agentVersion !== undefined && { agentVersion: context.agentVersion }),
      ...(context.namespaceId !== undefined && { namespaceId: context.namespaceId }),
      ...(context.resourceId !== undefined && { resourceId: context.resourceId }),
      ...(context.threadId !== undefined && { threadId: context.threadId }),
      sampledAt,
      scoredAt: clock.currentTimeMs(),
      scores,
      metadata: {
        input: excerpt(inputText(observation.input)),
        output: excerpt(stringifyValue(output.output)),
        latencyMs: output.metrics.latencyMs,
        ...(output.error !== undefined && { error: output.error }),
      },
    };
    await config.sink.record(liveScore);
  };

  return {
    observe(observation) {
      try {
        const given = observation.context ?? {};
        const runId =
          given.runId ?? `live-${clock.currentTimeMs()}-${Math.random().toString(36).slice(2, 10)}`;
        const context = { ...given, runId };
        const key = given.sampleKey ?? given.runId ?? given.threadId ?? runId;
        const hit = config.decide !== undefined ? config.decide(runId) : sampleRun({ key, rate });
        if (!hit) return false;
        if (inFlight >= maxConcurrent) {
          config.onDropped?.(runId);
          return false;
        }
        inFlight += 1;
        const task = score({ observation, context })
          .catch(onError)
          .finally(() => {
            inFlight -= 1;
            pending.delete(task);
          });
        pending.add(task);
        return true;
      } catch (err) {
        onError(err);
        return false;
      }
    },
    get inFlight() {
      return inFlight;
    },
    async drain() {
      while (pending.size > 0) await Promise.allSettled(pending);
    },
  };
}

/** The task text of an `{ task }` input, else the input as text. */
function inputText(input: unknown): string {
  const task = (input as { task?: unknown } | null | undefined)?.task;
  return typeof task === "string" ? task : stringifyValue(input);
}

function excerpt(text: string): string {
  return text.length > LIVE_EXCERPT_CHARS ? `${text.slice(0, LIVE_EXCERPT_CHARS)}…` : text;
}

function noop(): void {
  // Default `onError` — a scoring fault is swallowed, never reaching the run.
}
