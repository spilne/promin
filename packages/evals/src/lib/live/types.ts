// ---------------------------------------------------------------------------
// Live scoring — types.
//
// Live scoring runs the Scorer seam against an agent's OWN production runs,
// sampled and off-thread. It reuses Scorer / Score / toEvalOutput unchanged;
// only the trigger (a real run, not a dataset case) and the sink differ.
// ---------------------------------------------------------------------------

import type { ModelCostRates } from "@promin/agent";
import type { WallClock } from "@promin/workflow";
import type { Score, Scorer } from "../types.ts";

/** A live score with its pass/fail verdict, when the scorer declares a threshold. */
export interface LiveScoredResult extends Score {
  readonly threshold?: number;
  /** `value >= threshold`; absent when the scorer declares no threshold. */
  readonly passed?: boolean;
}

/** What identifies a live run: where it ran and what to link it to. */
export interface LiveRunContext {
  /** The run's id (the turn's workflow id where known). Default: a fresh id. */
  readonly runId?: string;
  /** Label attached to the score. Default: the scorer's `agentId`, else `"agent"`. */
  readonly agentId?: string;
  readonly agentVersion?: string;
  readonly namespaceId?: string;
  readonly resourceId?: string;
  readonly threadId?: string;
  /**
   * Key the sampling decision hashes. Default: `runId`, else `threadId`.
   * The same key always samples the same way at a given rate.
   */
  readonly sampleKey?: string;
}

/** One run's live-scoring result. */
export interface LiveScore {
  readonly runId: string;
  readonly agentId: string;
  readonly agentVersion?: string;
  readonly namespaceId?: string;
  readonly resourceId?: string;
  readonly threadId?: string;
  /** When the run was sampled (it settled), the scorer's clock. */
  readonly sampledAt: number;
  /** When its scoring finished. */
  readonly scoredAt: number;
  readonly scores: ReadonlyArray<LiveScoredResult>;
  /** Input / output excerpts, latency and the run's error, for display. */
  readonly metadata?: Readonly<Record<string, unknown>>;
}

/** Where live scores go. */
export interface LiveScoreSink {
  record(score: LiveScore): void | Promise<void>;
}

/** Default `LiveScoringConfig.maxConcurrent`. */
export const DEFAULT_LIVE_MAX_CONCURRENT = 4;

/** Longest input / output excerpt a `LiveScore` carries in `metadata`. */
export const LIVE_EXCERPT_CHARS = 500;

export interface LiveScoringConfig {
  /**
   * Scorers to run on each sampled production run — should be
   * reference-free. A function is called once per sampled run (only on a
   * sampling hit), so a host can bind per-run context (e.g. cost
   * attribution of a judge LLM) into the scorers it builds.
   */
  readonly scorers:
    | ReadonlyArray<Scorer>
    | ((context: LiveRunContext & { readonly runId: string }) => ReadonlyArray<Scorer>);
  readonly sink: LiveScoreSink;
  /** Fraction of runs to score, 0..1 (`RangeError` otherwise). Default 1 (every run). */
  readonly sampling?: { readonly rate: number };
  /**
   * Sampling override — when set, replaces the deterministic hash of the
   * sample key against `sampling.rate`.
   */
  readonly decide?: (runId: string) => boolean;
  /**
   * Most sampled runs scored at once. A run sampled while this many are
   * being scored is dropped (`onDropped`), so a traffic spike never piles
   * up scorer calls behind production. Default `DEFAULT_LIVE_MAX_CONCURRENT`.
   */
  readonly maxConcurrent?: number;
  /** Called with the run id of a sampled run dropped at the concurrency cap. */
  readonly onDropped?: (runId: string) => void;
  /** Label attached to every `LiveScore` without a context `agentId`. Default `"agent"`. */
  readonly agentId?: string;
  /** Per-model cost rates, so `metrics.costUsd` is set for scorers that read it. */
  readonly rates?: ModelCostRates;
  readonly clock?: WallClock;
  /** Sink for scorer / scoring faults — they never reach the production run. */
  readonly onError?: (err: unknown) => void;
}
