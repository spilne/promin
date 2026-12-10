// ---------------------------------------------------------------------------
// AdvertisedNames — a short-lived per-instance cache of the (name, version)
// pairs workers advertise, for admission and routing. Every trigger asks
// "does some worker serve this, and which version?"; reading the full
// advertisements (steps, sample inputs, one row per worker) each time costs
// O(workers x workflows) per trigger. The cache holds the compact
// `names()` answer for `ttlMs` and reads once for concurrent callers.
//
// A miss is never trusted from the cache: callers that would refuse a
// trigger re-read with `fresh: true` first, so a worker that has just
// advertised is served at once, while a hit may lag by up to `ttlMs`.
// ---------------------------------------------------------------------------

import type { WallClock } from "@promin/workflow";
import type {
  AdvertisedWorkflowName,
  WorkflowAdvertisementRegistry,
} from "@promin/workflow/distributed";

/** Default lifetime of a cached read. */
export const DEFAULT_ADVERTISED_NAMES_TTL_MS = 1_000;

type Scope = "live" | "known";

export class AdvertisedNames {
  private readonly cached = new Map<
    Scope,
    { at: number; names: Promise<readonly AdvertisedWorkflowName[]> }
  >();

  constructor(
    private readonly params: {
      readonly advertisements: WorkflowAdvertisementRegistry;
      readonly clock: WallClock;
      readonly ttlMs?: number;
    },
  ) {}

  /** (name, version) pairs some live worker advertises. */
  live(opts?: { fresh?: boolean }): Promise<readonly AdvertisedWorkflowName[]> {
    return this.read({ scope: "live", fresh: opts?.fresh === true });
  }

  /** (name, version) pairs advertised within the known-workflow retention, live or not. */
  known(opts?: { fresh?: boolean }): Promise<readonly AdvertisedWorkflowName[]> {
    return this.read({ scope: "known", fresh: opts?.fresh === true });
  }

  private read(params: {
    scope: Scope;
    fresh: boolean;
  }): Promise<readonly AdvertisedWorkflowName[]> {
    const now = this.params.clock.currentTimeMs();
    const ttlMs = this.params.ttlMs ?? DEFAULT_ADVERTISED_NAMES_TTL_MS;
    const hit = this.cached.get(params.scope);
    // A fresh read reuses one started at this very moment (concurrent misses).
    if (hit && (params.fresh ? hit.at === now : now - hit.at < ttlMs)) return hit.names;
    const names = this.params.advertisements.names({ known: params.scope === "known" });
    const entry = { at: now, names };
    this.cached.set(params.scope, entry);
    // A failed read is not cached.
    names.catch(() => {
      if (this.cached.get(params.scope) === entry) this.cached.delete(params.scope);
    });
    return names;
  }
}
