// ---------------------------------------------------------------------------
// WorkflowAdvertisements — registry of workflows advertised by connected
// workers. Populates dashboards and start routing without requiring the
// host server to own workflow code directly.
//
// Workers register on connect (`upsert`) with their workflow definitions
// (name, version, DAG steps, optional sampleInput) and re-advertise
// periodically. The server reads `distinct()` to know which workflows (and
// versions) some live worker can run; the dashboard reads it to populate
// the Workflows page.
//
// Lifecycle:
//   - upsert is called on worker startup and then periodically
//   - an advertisement not refreshed within the registry's `ttlMs` expires:
//     `list` / `distinct` leave it out, and `prune` deletes it — so a
//     worker that died without `remove` stops being advertised
//   - remove is called on worker graceful shutdown
//   - in-memory backends lose state on restart (workers re-advertise within
//     one interval); persistent backends (SQLite, Postgres) survive restarts
// ---------------------------------------------------------------------------

import { SystemWallClock, type WallClock } from "../shared/wall-clock.ts";
import type { WorkerRegistry } from "./worker-registry.ts";

export interface AdvertisedWorkflow {
  name: string;
  version?: string;
  steps: ReadonlyArray<{
    name: string;
    kind: string;
    dependsOn: readonly string[];
    /** Capabilities this step requires (informational). */
    needs?: readonly string[];
    /** Dispatch priority — higher runs first (informational). */
    priority?: number;
  }>;
  sampleInput?: unknown;
}

/** A (name, version) some worker advertises, without its steps or sample input. */
export interface AdvertisedWorkflowName {
  name: string;
  version?: string;
}

export interface AdvertisementEntry {
  workerId: string;
  workflows: AdvertisedWorkflow[];
  advertisedAt: Date;
}

/**
 * Default advertisement lifetime: an advertisement not refreshed for this
 * long is treated as gone. Workers re-advertise well within it.
 */
export const DEFAULT_ADVERTISEMENT_TTL_MS = 60_000;

export interface WorkflowAdvertisementRegistry {
  /**
   * Replace the advertisement for a worker and stamp `advertisedAt` from the
   * registry's clock. Called on worker startup and on every re-advertise.
   */
  upsert(params: { workerId: string; workflows: AdvertisedWorkflow[] }): Promise<void>;
  /**
   * Refresh a live advertisement without rewriting it: re-stamp the
   * worker's `advertisedAt`. Resolves false, changing nothing, when the
   * worker has no live advertisement (never advertised, withdrawn or
   * expired): it must `upsert` again. A worker's periodic presence.
   */
  touch(workerId: string): Promise<boolean>;
  /**
   * A worker's periodic presence in one write: `registry.heartbeat` and
   * `touch` together, when this registry and `registry` keep their rows in
   * the same database. Resolves `undefined`, changing nothing, when it
   * can't; the caller then makes the two calls.
   */
  touchWithHeartbeat?(params: {
    workerId: string;
    registry: WorkerRegistry;
  }): Promise<{ registered: boolean; advertised: boolean } | undefined>;
  /**
   * Withdraw a worker's advertisement (worker shutdown / death): gone from
   * `list` and `distinct` at once, still in `known` for the retention.
   */
  remove(workerId: string): Promise<void>;
  /** Every live advertisement entry (refreshed within the registry's TTL). */
  list(): Promise<AdvertisementEntry[]>;
  /**
   * Distinct live workflows across all workers, one row per (name, version).
   * When several workers advertise the same (name, version), the most
   * recent advertisement (`advertisedAt`) wins. Sorted by name. Used to
   * route starts and to populate the dashboard's Workflows page.
   */
  distinct(): Promise<AdvertisedWorkflow[]>;
  /**
   * Every (name, version) advertised within the known-workflow retention
   * (`DEFAULT_KNOWN_WORKFLOW_RETENTION_MS`), whether a worker still serves
   * it or not — same shape and order as `distinct`. Lets the server accept
   * runs of a workflow while no worker is online (scale to zero).
   */
  known(): Promise<AdvertisedWorkflow[]>;
  /**
   * The (name, version) pairs of `distinct` (or, with `known`, of
   * `known`) without the steps and sample input: what admission and
   * routing need, read cheaply. Sorted by name, then version.
   */
  names(params?: { known?: boolean }): Promise<AdvertisedWorkflowName[]>;
  /**
   * Withdraw the advertisements that expired (not refreshed within the
   * TTL), resolving with how many workers' entries went; drop the ones
   * older than the known-workflow retention.
   */
  prune(): Promise<number>;
}

/**
 * Default known-workflow retention: a workflow last advertised this long
 * ago is forgotten. A fleet scaled to zero over a weekend still takes its
 * runs on Monday.
 */
export const DEFAULT_KNOWN_WORKFLOW_RETENTION_MS = 7 * 24 * 60 * 60 * 1000;

export interface InMemoryWorkflowAdvertisementRegistryConfig {
  /** Time source for `advertisedAt` and expiry. Default: `SystemWallClock`. */
  clock?: WallClock;
  /**
   * An advertisement not refreshed for this long expires. Default:
   * `DEFAULT_ADVERTISEMENT_TTL_MS`; `Infinity` keeps them until `remove`.
   */
  ttlMs?: number;
  /** How long `known` remembers an advertisement. Default `DEFAULT_KNOWN_WORKFLOW_RETENTION_MS`. */
  knownRetentionMs?: number;
}

export class InMemoryWorkflowAdvertisementRegistry implements WorkflowAdvertisementRegistry {
  private readonly byWorker = new Map<string, AdvertisementEntry & { withdrawn?: true }>();
  private readonly clock: WallClock;
  private readonly ttlMs: number;
  private readonly knownRetentionMs: number;

  constructor(config: InMemoryWorkflowAdvertisementRegistryConfig = {}) {
    this.clock = config.clock ?? SystemWallClock;
    this.ttlMs = config.ttlMs ?? DEFAULT_ADVERTISEMENT_TTL_MS;
    this.knownRetentionMs = config.knownRetentionMs ?? DEFAULT_KNOWN_WORKFLOW_RETENTION_MS;
  }

  async upsert(params: { workerId: string; workflows: AdvertisedWorkflow[] }): Promise<void> {
    const { workerId, workflows } = params;
    this.byWorker.set(workerId, { workerId, workflows, advertisedAt: this.clock.now() });
  }

  async touch(workerId: string): Promise<boolean> {
    const entry = this.byWorker.get(workerId);
    if (!entry || !this.isLive(entry)) return false;
    this.byWorker.set(workerId, { ...entry, advertisedAt: this.clock.now() });
    return true;
  }

  async remove(workerId: string): Promise<void> {
    const entry = this.byWorker.get(workerId);
    if (entry) this.byWorker.set(workerId, { ...entry, withdrawn: true });
  }

  async list(): Promise<AdvertisementEntry[]> {
    return this.live().map(({ workerId, workflows, advertisedAt }) => ({
      workerId,
      workflows,
      advertisedAt,
    }));
  }

  async distinct(): Promise<AdvertisedWorkflow[]> {
    return dedupeFreshest(this.live());
  }

  async known(): Promise<AdvertisedWorkflow[]> {
    const cutoff = this.clock.currentTimeMs() - this.knownRetentionMs;
    return dedupeFreshest(
      [...this.byWorker.values()].filter((e) => e.advertisedAt.getTime() > cutoff),
    );
  }

  async names(params?: { known?: boolean }): Promise<AdvertisedWorkflowName[]> {
    const workflows = params?.known ? await this.known() : await this.distinct();
    return sortNames(workflows.map(nameOf));
  }

  async prune(): Promise<number> {
    const now = this.clock.currentTimeMs();
    const expired = now - this.ttlMs;
    const forgotten = now - this.knownRetentionMs;
    let pruned = 0;
    for (const [workerId, entry] of this.byWorker) {
      const at = entry.advertisedAt.getTime();
      if (at <= forgotten) {
        if (!entry.withdrawn) pruned += 1;
        this.byWorker.delete(workerId);
      } else if (!entry.withdrawn && at <= expired) {
        this.byWorker.set(workerId, { ...entry, withdrawn: true });
        pruned += 1;
      }
    }
    return pruned;
  }

  private live(): AdvertisementEntry[] {
    return [...this.byWorker.values()].filter((e) => this.isLive(e));
  }

  private isLive(entry: AdvertisementEntry & { withdrawn?: true }): boolean {
    return (
      !entry.withdrawn && entry.advertisedAt.getTime() > this.clock.currentTimeMs() - this.ttlMs
    );
  }
}

function nameOf(wf: AdvertisedWorkflowName): AdvertisedWorkflowName {
  return wf.version === undefined ? { name: wf.name } : { name: wf.name, version: wf.version };
}

/** Sort (name, version) pairs by name, then version (versionless first). */
function sortNames(names: AdvertisedWorkflowName[]): AdvertisedWorkflowName[] {
  return names.sort(
    (a, b) =>
      (a.name < b.name ? -1 : a.name > b.name ? 1 : 0) ||
      ((a.version ?? "") < (b.version ?? "") ? -1 : (a.version ?? "") > (b.version ?? "") ? 1 : 0),
  );
}

/**
 * One workflow per (name, version), from the most recent advertisement
 * (entries walked oldest first so a later one overwrites), sorted by name.
 */
function dedupeFreshest(entries: AdvertisementEntry[]): AdvertisedWorkflow[] {
  const sorted = [...entries].sort((a, b) => a.advertisedAt.getTime() - b.advertisedAt.getTime());
  const byKey = new Map<string, AdvertisedWorkflow>();
  for (const entry of sorted) {
    for (const wf of entry.workflows) byKey.set(`${wf.name}@${wf.version ?? ""}`, wf);
  }
  return [...byKey.values()].sort((a, b) => a.name.localeCompare(b.name));
}
