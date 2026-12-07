// ---------------------------------------------------------------------------
// Records every MemoryStore builds from caller input: a fresh id, timestamps
// and defaults. Shared so the in-memory, SQLite and Postgres stores cannot
// drift apart on what a new fact or episode looks like.
// ---------------------------------------------------------------------------

import { randomUUID } from "node:crypto";
import { resolveFactConfidence } from "./fact-confidence.ts";
import { clamp01 } from "./scoring.ts";
import type { EpisodeInput, EpisodicRecord, Fact, FactImport, FactInput } from "./types.ts";

const DEFAULT_EPISODE_SALIENCE = 0.5;

/**
 * The form two fact texts are compared in: lowercase, possessives and
 * apostrophes dropped, trailing punctuation stripped, whitespace collapsed.
 * Texts with the same form state the same fact ("User's name is Anton." and
 * "user name is anton"). The stores and the consolidator all compare with it.
 */
export function normalizeFactText(text: string): string {
  return (
    text
      .toLowerCase()
      .trim()
      // Possessive markers go first so "user's name" becomes "user name";
      // stripping the apostrophe alone would leave "users name".
      .replace(/['`’‘]s\b/g, "")
      .replace(/['`’‘]/g, "")
      .replace(/[.!?]+$/, "")
      .replace(/\s+/g, " ")
  );
}

/** What one `append*Fact` call writes, decided by `newFact`. */
export interface FactAppend {
  /** The fact the call returns: a new one, or the current fact that already says the same. */
  readonly fact: Fact;
  /** False when `fact` is already stored: nothing is inserted. */
  readonly insert: boolean;
  /** Ids of current facts to retire, each with `supersededBy: fact.id`. */
  readonly retire: ReadonlyArray<string>;
  /** `retiredAt` of the facts in `retire`, epoch ms. */
  readonly retiredAt: number;
}

/**
 * The write that appending `input` at `now` (epoch ms) makes to a scope whose
 * current facts are `current`. A store calls this while no other append to the
 * scope can run (its lock or transaction), then applies the result.
 *
 * A scope holds one current fact per text (`normalizeFactText`): when one
 * already says the same, it is returned and nothing is inserted, unless the
 * model wrote it and `input` comes from a person, in which case the new fact
 * replaces it. The fact `input.supersedes` names is retired either way and
 * never counts as the duplicate. A text that normalizes to nothing is always
 * appended.
 */
export function newFact(params: {
  readonly input: FactInput;
  readonly now: number;
  readonly current: ReadonlyArray<Fact>;
}): FactAppend {
  const { input, now } = params;
  const current = params.current.filter((f) => f.retiredAt === null);
  const replaced =
    input.supersedes === undefined ? undefined : current.find((f) => f.id === input.supersedes);
  const key = normalizeFactText(input.text);
  const same =
    key.length === 0
      ? undefined
      : current.find((f) => f.id !== replaced?.id && normalizeFactText(f.text) === key);
  if (same && !(same.source === "model" && input.source !== "model")) {
    return { fact: same, insert: false, retire: replaced ? [replaced.id] : [], retiredAt: now };
  }
  const fact: Fact = {
    id: randomUUID(),
    text: input.text,
    source: input.source,
    createdAt: now,
    updatedAt: now,
    retiredAt: null,
    supersededBy: null,
    confidence: resolveFactConfidence(input),
  };
  const retire = [replaced, same].flatMap((f) => (f ? [f.id] : []));
  return { fact, insert: true, retire, retiredAt: now };
}

/**
 * Stored facts for an import batch: fresh ids, the given record otherwise,
 * `supersededByRef` resolved to the new id. Throws on a repeated ref.
 */
export function importedFacts(facts: ReadonlyArray<FactImport>): Fact[] {
  const ids = new Map<string, string>();
  for (const f of facts) {
    if (ids.has(f.ref)) throw new Error(`importThreadFacts: duplicate ref ${f.ref}`);
    ids.set(f.ref, randomUUID());
  }
  return facts.map((f) => ({
    id: ids.get(f.ref)!,
    text: f.text,
    source: f.source,
    createdAt: f.createdAt,
    updatedAt: f.updatedAt,
    retiredAt: f.retiredAt,
    supersededBy: f.supersededByRef === null ? null : (ids.get(f.supersededByRef) ?? null),
    confidence: clamp01(f.confidence),
  }));
}

/** A new episode written at `now`: salience defaults to 0.5 (also for NaN) and is clamped to 0..1. */
export function newEpisode(params: {
  readonly input: EpisodeInput;
  readonly now: number;
}): EpisodicRecord {
  const { input, now } = params;
  const salience = input.salience ?? DEFAULT_EPISODE_SALIENCE;
  return {
    id: randomUUID(),
    summary: input.summary,
    outcome: input.outcome ?? null,
    salience: clamp01(Number.isNaN(salience) ? DEFAULT_EPISODE_SALIENCE : salience),
    sourceThreadId: input.sourceThreadId ?? null,
    sourceMessageRange: input.sourceMessageRange ?? null,
    occurredAt: input.occurredAt ?? now,
    createdAt: now,
    metadata: input.metadata ?? {},
  };
}
