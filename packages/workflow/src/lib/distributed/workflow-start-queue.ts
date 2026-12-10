// ---------------------------------------------------------------------------
// WorkflowStartQueue — "please drive this run" records for worker-driven runs.
//
// A server that doesn't host a workflow's code pre-creates the run row (so a
// dashboard sees a `pending` run at once) and enqueues a start here. A worker
// that hosts the workflow claims the start, drives the whole run with the
// engine against shared storage, and completes the start once the run has
// ended or suspended. Wake-ups (a due sleep, a delivered signal), resumes and
// orphan recovery enqueue the run again; the queue keeps one record per run.
// A record names the run, not its input: the run row holds the input, and
// the worker drives the stored run with it (`useStoredInput`), so a large
// input is stored, sent and parsed once.
//
// Claim order (`fairStartOrder`): continuations — wake-ups of runs already
// in flight — before new triggers; within each, round-robin across the
// namespaces of a workflow (the first start of every namespace, then the
// second, ...), so one tenant's backlog cannot starve another's; then
// oldest first.
//
// Persistence: in-memory dies with the process. SQLite/Postgres backends
// survive restarts, so a trigger from the dashboard with no worker
// connected stays pending until one shows up.
// ---------------------------------------------------------------------------

import { SystemWallClock, type WallClock } from "../shared/wall-clock.ts";

export interface WorkflowStartRecord {
  /** Queue-local id (used for `complete`). Distinct from `workflowId`. */
  readonly id: string;
  readonly workflowId: string;
  readonly workflowName: string;
  readonly metadata?: Record<string, unknown>;
  /** Workflow version of the run, if any. */
  readonly version?: string;
  /** Namespace of the run: its fairness lane. Absent: none. */
  readonly namespace?: string;
  /**
   * The run is already in flight (a wake-up, or an enqueue that landed
   * during a claim): claimed ahead of new triggers.
   */
  readonly continuation?: true;
  /** Epoch ms. */
  readonly enqueuedAt: number;
  /**
   * Epoch ms. A pending record is not claimable before this time (set by
   * `release({ delayMs })`). Absent means claimable now.
   */
  readonly availableAt?: number;
  /** Epoch ms. Set when a worker claims the record. */
  readonly claimedAt?: number;
  /** Worker that claimed the record. */
  readonly claimedBy?: string;
  /**
   * Fencing token of the current claim, set on every claimed record.
   * `heartbeat`, `complete` and `release` only act when they carry it.
   */
  readonly claimToken?: string;
  /** Epoch ms. Last heartbeat of the current claim (the claim time until the first one). */
  readonly heartbeatAt?: number;
  /** How many times the start has been claimed since it was (re)queued. Absent: never. */
  readonly claimCount?: number;
  /** Why its last claim ended without completing (bounded to `MAX_START_ERROR_CHARS`). */
  readonly lastError?: string;
  /**
   * Claimed `maxClaims` times without completing: no longer handed out. The
   * maintenance sweep fails the run (`RunUnstartableError`) and discards it.
   */
  readonly parked?: true;
  /**
   * The run was enqueued again while this claim held it: completing the
   * claim puts the start back to pending instead of removing it, so the
   * run is driven once more.
   */
  readonly requeued?: boolean;
}

/** One claim of a start: the record id plus its claim token. */
export interface WorkflowStartClaimRef {
  readonly id: string;
  readonly claimToken: string;
  /** Restrict the mutation to records in these namespaces. `*` allows every namespace. */
  readonly namespaces?: readonly string[];
  /** When set, mutate only a claim owned by this worker. */
  readonly claimedBy?: string;
}

/** Params of `WorkflowStartQueue.release`. */
export interface WorkflowStartReleaseParams extends WorkflowStartClaimRef {
  /** The start is claimable again this many ms from now. Default: 0 (at once). */
  readonly delayMs?: number;
  /**
   * The claim failed with this error: it is kept as the start's `lastError`,
   * the start backs off (`startBackoffMs`, or `delayMs` when longer), and
   * once it has been claimed `maxClaims` times it is parked instead.
   */
  readonly error?: string;
}

/** Params of `WorkflowStartQueue.enqueue`. */
export interface WorkflowStartEnqueueParams {
  readonly workflowId: string;
  readonly workflowName: string;
  readonly metadata?: Record<string, unknown>;
  readonly version?: string;
  /**
   * Namespace of the run: claims round-robin across a workflow's
   * namespaces. An enqueue of a run already queued keeps the stored one.
   */
  readonly namespace?: string;
  /**
   * The run is already in flight (a wake-up: a due sleep, a delivered
   * signal): claimed ahead of new triggers. An enqueue of a run already
   * queued can set it, never clear it.
   */
  readonly continuation?: boolean;
  /**
   * Leave a pending start's `availableAt` (a worker's release delay) as it
   * is. Default: the start becomes claimable at once — a resume, rerun or
   * delivered signal must not wait out a delay a worker set for a sleep.
   * A scheduled wake-up passes true: the worker that set the delay knows
   * the sleep isn't due yet by its clock. It also leaves a parked start
   * parked and a backed-off one backing off: the recovery sweep passes it
   * too, so it never hastens a start that is already queued.
   */
  readonly keepAvailableAt?: boolean;
}

/**
 * Depth of the start queue for one (workflow, version): what an autoscaler
 * reads to size the worker fleet (`WorkflowStartQueue.metrics`).
 */
export interface WorkflowStartQueueMetrics {
  readonly workflowName: string;
  /** Absent for versionless starts. */
  readonly version?: string;
  /** Starts waiting for a worker, claimable now or backing off. */
  readonly pending: number;
  /** Starts a worker holds. */
  readonly claimed: number;
  /** Starts parked after too many failed claims. */
  readonly parked: number;
  /** Age of the oldest pending start, by the queue's clock; 0 with none pending. */
  readonly oldestPendingAgeMs: number;
}

/** Answer of `WorkflowStartQueue.enqueue`. */
export interface WorkflowStartEnqueueResult {
  /** Id of the record holding the start: the new one, or the one already queued. */
  readonly id: string;
  /** False when a record for the `workflowId` already existed and nothing was added. */
  readonly created: boolean;
  /**
   * True when this enqueue left a start claimable now that was not before:
   * a new record, or a pending record whose release delay it cleared. False
   * for a record that was already claimable, one a worker holds (it is
   * marked `requeued` and goes back to pending when that claim ends), and
   * one still delayed (`keepAvailableAt`). Workers need telling only when
   * it is true.
   */
  readonly claimable: boolean;
}

/** Params of `WorkflowStartQueue.claim`. */
export interface WorkflowStartClaimParams {
  readonly workflowSpecs: readonly WorkerWorkflowSpec[];
  readonly workerId?: string;
  readonly limit: number;
  /**
   * An id for this claim call, so a retry of a call whose answer was lost
   * gets the same starts back instead of new ones (their claims would go
   * stale unseen). Letters, digits, `-` and `_` only. A retry with the id of
   * an earlier call returns the starts that call claimed and still holds.
   */
  readonly claimId?: string;
  /** Restrict claims to these namespaces. `*` allows every namespace. */
  readonly namespaces?: readonly string[];
}

/** Params of `WorkflowStartQueue.list`. */
export interface WorkflowStartListParams {
  /** Most records returned. Default: `DEFAULT_START_LIST_LIMIT`. */
  readonly limit?: number;
  /** Restrict the snapshot to these namespaces. `*` allows every namespace. */
  readonly namespaces?: readonly string[];
}

/** Default page size of `WorkflowStartQueue.list`. */
export const DEFAULT_START_LIST_LIMIT = 100;

/** Per-name set of versions a worker can run. */
export interface WorkerWorkflowSpec {
  readonly name: string;
  /** Versions the worker can serve. Empty means "any version". */
  readonly versions: readonly string[];
}

/**
 * Default reclaim window: the runner's default run-lock lease (120 s), so a
 * start whose worker died becomes claimable about when the run's lock
 * expires.
 */
export const DEFAULT_START_RECLAIM_AFTER_MS = 120_000;

/** Default claims a start may get without completing before it is parked. */
export const DEFAULT_START_MAX_CLAIMS = 10;
/** First backoff of a start released with an error (ms); doubles per claim. */
export const START_BACKOFF_BASE_MS = 1_000;
/** Longest backoff of a start released with an error (ms). */
export const START_BACKOFF_MAX_MS = 300_000;
/** Longest `lastError` kept on a start. */
export const MAX_START_ERROR_CHARS = 1_000;
/** `lastError` of the starts a dead worker held (see `releaseClaimsOf`). */
export const DEAD_WORKER_START_ERROR = "claimed by a worker that died";

/** Backoff of a start released with an error after its `claimCount`-th claim. */
export function startBackoffMs(claimCount: number): number {
  const exponent = Math.max(0, claimCount - 1);
  return Math.min(START_BACKOFF_MAX_MS, START_BACKOFF_BASE_MS * 2 ** Math.min(exponent, 30));
}

/** `error` as a `lastError`: at most `MAX_START_ERROR_CHARS`. */
export function boundedStartError(error: string): string {
  return error.length > MAX_START_ERROR_CHARS
    ? `${error.slice(0, MAX_START_ERROR_CHARS - 1)}…`
    : error;
}

/** Shape of a `claimId`: safe inside a claim token (`<claimId>:<index>:<uuid>`). */
export const CLAIM_ID_PATTERN = /^[A-Za-z0-9_-]{1,128}$/;

/**
 * A queue of "please drive this run" records. A worker that hosts the
 * workflow claims a start, drives the run with the full engine, and
 * completes the start once the run has ended or suspended. One record per
 * `workflowId` at most.
 */
export interface WorkflowStartQueue {
  /**
   * The reclaim window (ms): a claim with no heartbeat for this long goes
   * back to pending. Workers keep their claim heartbeat well under it; the
   * claim route tells them its value.
   */
  readonly reclaimAfterMs: number;
  /** Claims a start may get without completing before it is parked. */
  readonly maxClaims: number;
  /**
   * Queue a start. Idempotent on `workflowId`: while a record for the run
   * exists, returns its id with `created: false`. A pending record becomes
   * claimable at once (unless `keepAvailableAt`); a claimed one is marked
   * `requeued`, so the claim's `complete` puts it back to pending — a
   * wake-up or resume that lands while a worker still holds the previous
   * start is never lost. The check and the mark are one atomic step with
   * `complete`.
   */
  enqueue(params: WorkflowStartEnqueueParams): Promise<WorkflowStartEnqueueResult>;
  /**
   * Claim up to `limit` pending starts the worker can run, in
   * `fairStartOrder`: continuations first, then round-robin across each
   * workflow's namespaces, then oldest first. A start matches a spec when the names match AND (the start has no
   * version, the spec lists no versions, or the start's version is in the
   * spec's list). A start released with a delay is skipped until its
   * `availableAt`. Each claimed record carries a fresh `claimToken`. With a
   * `claimId` the call is idempotent (see `WorkflowStartClaimParams`).
   *
   * A claim whose last heartbeat (or the claim itself, before the first
   * heartbeat) is older than the queue's reclaim window goes back to
   * pending and can be claimed again under a new token, so a dead worker
   * doesn't strand a start. A worker running a start for longer than that
   * window must `heartbeat` it.
   */
  claim(params: WorkflowStartClaimParams): Promise<WorkflowStartRecord[]>;
  /**
   * Keep a claim alive. Returns false when the claim is no longer current
   * (it went stale and was reclaimed, or was completed or released): the
   * worker has lost the start.
   */
  heartbeat(params: WorkflowStartClaimRef): Promise<boolean>;
  /**
   * The claimed start is done: removed, or — when the run was enqueued
   * again meanwhile (`requeued`) — put back to pending for another drive.
   * Only the current claim can complete it: with a stale token or an
   * unknown id it changes nothing and returns false.
   */
  complete(params: WorkflowStartClaimRef): Promise<boolean>;
  /**
   * Give a claimed start back without completing it: it is pending again
   * and claimable once `delayMs` has passed — or at once when the run was
   * enqueued again during the claim (`requeued`). Fenced like `complete`.
   */
  release(params: WorkflowStartReleaseParams): Promise<boolean>;
  /**
   * Give back every start `workerId` holds, in one atomic step: each is
   * pending and claimable again at once, and its claim token is cleared, so
   * that worker's late heartbeats, completes and releases are fenced out.
   * The maintenance leader calls it for a worker it declared dead, so its
   * starts need not wait out the reclaim window. Each counts as a failed
   * claim with `reason` (default `DEAD_WORKER_START_ERROR`) as its
   * `lastError`, so a start whose run keeps killing its workers is parked
   * after `maxClaims`. Returns the freed starts (pending, or parked).
   */
  releaseClaimsOf(params: {
    readonly workerId: string;
    readonly reason?: string;
  }): Promise<WorkflowStartRecord[]>;
  /** The start queued for a run, if any (pending, claimed or parked). */
  find(params: { readonly workflowId: string }): Promise<WorkflowStartRecord | undefined>;
  /**
   * Of `workflowIds`, the runs with no start record at all: the ones a
   * recovery sweep must queue again. One read for the whole batch.
   */
  missingStarts(params: { readonly workflowIds: readonly string[] }): Promise<string[]>;
  /** Parked starts, oldest first (at most `limit`, default `DEFAULT_START_LIST_LIMIT`). */
  listParked(params?: WorkflowStartListParams): Promise<WorkflowStartRecord[]>;
  /**
   * Queue depth per (workflow, version), ordered by name then version
   * (versionless first). Ages are measured on the clock that stamps
   * `enqueuedAt` (the database's in Postgres), so replicas agree.
   */
  metrics(): Promise<WorkflowStartQueueMetrics[]>;
  /** Remove a parked start (its run was failed). False when it is not parked. */
  discardParked(params: { readonly id: string }): Promise<boolean>;
  /**
   * Snapshot of the oldest `limit` records (default
   * `DEFAULT_START_LIST_LIMIT`) — used by `GET /api/worker-protocol/starts`
   * for debugging.
   */
  list(params?: WorkflowStartListParams): Promise<WorkflowStartRecord[]>;
}

export interface InMemoryWorkflowStartQueueConfig {
  /**
   * A claim with no heartbeat for this many ms is re-claimable. Default:
   * `DEFAULT_START_RECLAIM_AFTER_MS` (the default run-lock lease).
   */
  reclaimAfterMs?: number;
  /** Claims a start may get without completing before it is parked. Default `DEFAULT_START_MAX_CLAIMS`. */
  maxClaims?: number;
  /** Time source for enqueue / claim stamps and the reclaim cutoff. Default: `SystemWallClock`. */
  clock?: WallClock;
}

/** True when a start of `version` can run on a worker advertising `spec`. */
export function startMatchesSpec(params: {
  readonly version: string | undefined | null;
  readonly spec: WorkerWorkflowSpec;
}): boolean {
  const { version, spec } = params;
  return !version || spec.versions.length === 0 || spec.versions.includes(version);
}

/** What `fairStartOrder` ranks a start by. */
export interface FairStartKey {
  readonly id: string;
  readonly workflowName: string;
  readonly namespace?: string | undefined;
  readonly continuation?: boolean | undefined;
  readonly enqueuedAt: number;
}

/**
 * Claim order of pending starts: continuations before new triggers; within
 * each, round-robin across the namespaces of a workflow — a start's rank is
 * its position among the starts of its (workflow, namespace) lane, and
 * every lane's first start comes before any lane's second; then oldest
 * first (`id` breaks ties). A lane holding a deep backlog therefore gets one
 * slot per pass, like every other lane.
 *
 * Correct over any set holding, for each lane, its oldest `n` claimable
 * starts of each kind: the first `n` of the order are then the first `n` of
 * the whole queue. The SQL backends rank the same way.
 */
export function fairStartOrder<T extends FairStartKey>(starts: readonly T[]): T[] {
  const byAge = [...starts].sort(compareStartAge);
  const seen = new Map<string, number>();
  const ranked = byAge.map((start) => {
    const lane = `${start.continuation ? 1 : 0}\u0000${start.workflowName}\u0000${start.namespace ?? ""}`;
    const rank = (seen.get(lane) ?? 0) + 1;
    seen.set(lane, rank);
    return { start, rank };
  });
  ranked.sort(
    (a, b) =>
      Number(b.start.continuation ?? false) - Number(a.start.continuation ?? false) ||
      a.rank - b.rank ||
      compareStartAge(a.start, b.start),
  );
  return ranked.map((r) => r.start);
}

function compareStartAge(a: FairStartKey, b: FairStartKey): number {
  return a.enqueuedAt - b.enqueuedAt || (a.id < b.id ? -1 : a.id > b.id ? 1 : 0);
}

/** The page size `list` uses: `limit`, floored at 0, or the default. */
export function startListLimit(params: WorkflowStartListParams | undefined): number {
  const limit = params?.limit ?? DEFAULT_START_LIST_LIMIT;
  return Number.isFinite(limit) ? Math.max(0, Math.floor(limit)) : DEFAULT_START_LIST_LIMIT;
}

/** The claim token of the `index`-th start claimed under `claimId` (or a random one). */
export function claimTokenFor(params: { claimId?: string; index: number }): string {
  if (params.claimId === undefined) return crypto.randomUUID();
  if (!CLAIM_ID_PATTERN.test(params.claimId)) {
    throw new Error(`invalid claimId "${params.claimId}": use letters, digits, - and _`);
  }
  return `${params.claimId}:${params.index}:${crypto.randomUUID()}`;
}

/** True when `token` was minted for a claim call with `claimId`. */
export function isTokenOfClaim(params: {
  token: string | undefined | null;
  claimId: string;
}): boolean {
  return params.token?.startsWith(`${params.claimId}:`) ?? false;
}

export class InMemoryWorkflowStartQueue implements WorkflowStartQueue {
  /** Records by id. */
  private readonly records = new Map<string, WorkflowStartRecord>();
  /** Record id by workflow id: one record per run. */
  private readonly byWorkflowId = new Map<string, string>();
  readonly reclaimAfterMs: number;
  private readonly clock: WallClock;
  private seq = 0;

  readonly maxClaims: number;

  constructor(config: InMemoryWorkflowStartQueueConfig = {}) {
    this.reclaimAfterMs = config.reclaimAfterMs ?? DEFAULT_START_RECLAIM_AFTER_MS;
    this.maxClaims = config.maxClaims ?? DEFAULT_START_MAX_CLAIMS;
    this.clock = config.clock ?? SystemWallClock;
  }

  async enqueue(params: WorkflowStartEnqueueParams): Promise<WorkflowStartEnqueueResult> {
    const existing = this.byWorkflowId.get(params.workflowId);
    if (existing !== undefined) {
      const rec = this.records.get(existing)!;
      let claimable = false;
      if (rec.parked) {
        // A parked start queued again (an operator resumed its run): a fresh start.
        if (!params.keepAvailableAt) {
          this.records.set(existing, fresh(rec));
          claimable = true;
        }
      } else if (rec.claimToken !== undefined) {
        this.records.set(existing, { ...rec, requeued: true });
      } else if (rec.availableAt !== undefined && !params.keepAvailableAt) {
        claimable = rec.availableAt > this.clock.currentTimeMs();
        this.records.set(existing, pendingKeepingHistory(rec));
      }
      if (params.continuation) {
        this.records.set(existing, {
          ...this.records.get(existing)!,
          continuation: true,
        });
      }
      return { id: existing, created: false, claimable };
    }
    const now = this.clock.currentTimeMs();
    this.seq += 1;
    const id = `start-${now.toString(36)}-${this.seq.toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
    this.records.set(id, {
      id,
      workflowId: params.workflowId,
      workflowName: params.workflowName,
      ...(params.metadata !== undefined && { metadata: params.metadata }),
      ...(params.version !== undefined && { version: params.version }),
      ...(params.namespace !== undefined &&
        params.namespace !== "" && { namespace: params.namespace }),
      ...(params.continuation && { continuation: true as const }),
      enqueuedAt: now,
    });
    this.byWorkflowId.set(params.workflowId, id);
    return { id, created: true, claimable: true };
  }

  async claim(params: WorkflowStartClaimParams): Promise<WorkflowStartRecord[]> {
    this.reclaimStale();
    if (params.claimId !== undefined) {
      const claimId = params.claimId;
      claimTokenFor({ claimId, index: 0 }); // validates the id
      const already = [...this.records.values()].filter(
        (r) =>
          isTokenOfClaim({ token: r.claimToken, claimId }) &&
          startNamespaceAllowed(r.namespace, params.namespaces),
      );
      if (already.length > 0) return already;
    }
    const specByName = new Map<string, WorkerWorkflowSpec>();
    for (const spec of params.workflowSpecs) specByName.set(spec.name, spec);
    const now = this.clock.currentTimeMs();
    const claimable = [...this.records.values()].filter((rec) => {
      if (rec.claimToken !== undefined || rec.parked) return false;
      if (!startNamespaceAllowed(rec.namespace, params.namespaces)) return false;
      const spec = specByName.get(rec.workflowName);
      if (!spec || !startMatchesSpec({ version: rec.version, spec })) return false;
      return rec.availableAt === undefined || rec.availableAt <= now;
    });
    const claimed: WorkflowStartRecord[] = [];
    for (const rec of fairStartOrder(claimable).slice(0, Math.max(0, params.limit))) {
      const stamped: WorkflowStartRecord = {
        ...pendingKeepingHistory(rec),
        claimCount: (rec.claimCount ?? 0) + 1,
        claimedAt: now,
        heartbeatAt: now,
        claimToken: claimTokenFor({
          ...(params.claimId !== undefined && { claimId: params.claimId }),
          index: claimed.length,
        }),
        ...(params.workerId !== undefined && { claimedBy: params.workerId }),
      };
      this.records.set(rec.id, stamped);
      claimed.push(stamped);
    }
    return claimed;
  }

  async heartbeat(params: WorkflowStartClaimRef): Promise<boolean> {
    this.reclaimStale();
    const rec = this.current(params);
    if (!rec) return false;
    this.records.set(params.id, {
      ...rec,
      heartbeatAt: this.clock.currentTimeMs(),
    });
    return true;
  }

  async complete(params: WorkflowStartClaimRef): Promise<boolean> {
    const rec = this.current(params);
    if (!rec) return false;
    if (rec.requeued) {
      // Enqueued again during the drive: the run is in flight.
      this.records.set(params.id, { ...fresh(rec), continuation: true });
      return true;
    }
    this.records.delete(params.id);
    this.byWorkflowId.delete(rec.workflowId);
    return true;
  }

  async release(params: WorkflowStartReleaseParams): Promise<boolean> {
    const rec = this.current(params);
    if (!rec) return false;
    if (params.error !== undefined) {
      this.records.set(
        params.id,
        this.failed({
          rec,
          error: params.error,
          backoff: true,
          delayMs: params.delayMs,
        }),
      );
      return true;
    }
    // A release without an error is no attempt: refund the claim. A run
    // enqueued again during the claim (`requeued`) is claimable at once: the
    // delay was chosen from the state before that enqueue.
    const delayMs = rec.requeued ? 0 : Math.max(0, params.delayMs ?? 0);
    const { claimCount: _counted, ...kept } = pendingKeepingHistory(rec);
    const claimCount = Math.max(0, (rec.claimCount ?? 1) - 1);
    this.records.set(params.id, {
      ...kept,
      ...(claimCount > 0 && { claimCount }),
      ...(delayMs > 0 && { availableAt: this.clock.currentTimeMs() + delayMs }),
    });
    return true;
  }

  async find(params: { readonly workflowId: string }): Promise<WorkflowStartRecord | undefined> {
    const id = this.byWorkflowId.get(params.workflowId);
    return id === undefined ? undefined : this.records.get(id);
  }

  async missingStarts(params: { readonly workflowIds: readonly string[] }): Promise<string[]> {
    return params.workflowIds.filter((id) => !this.byWorkflowId.has(id));
  }

  async metrics(): Promise<WorkflowStartQueueMetrics[]> {
    this.reclaimStale();
    const now = this.clock.currentTimeMs();
    const byKey = new Map<string, WorkflowStartQueueMetrics & { oldest?: number }>();
    for (const rec of this.records.values()) {
      const key = `${rec.workflowName}\u0000${rec.version ?? ""}`;
      const m = byKey.get(key) ?? {
        workflowName: rec.workflowName,
        ...(rec.version !== undefined && { version: rec.version }),
        pending: 0,
        claimed: 0,
        parked: 0,
        oldestPendingAgeMs: 0,
      };
      const counted = rec.parked
        ? { ...m, parked: m.parked + 1 }
        : rec.claimToken !== undefined
          ? { ...m, claimed: m.claimed + 1 }
          : {
              ...m,
              pending: m.pending + 1,
              oldest: Math.min(m.oldest ?? rec.enqueuedAt, rec.enqueuedAt),
            };
      byKey.set(key, counted);
    }
    return [...byKey.values()].sort(compareStartMetrics).map(({ oldest, ...m }) => ({
      ...m,
      oldestPendingAgeMs: oldest === undefined ? 0 : Math.max(0, now - oldest),
    }));
  }

  async listParked(params: WorkflowStartListParams = {}): Promise<WorkflowStartRecord[]> {
    const limit = startListLimit(params);
    return [...this.records.values()].filter((r) => r.parked).slice(0, limit);
  }

  async discardParked(params: { readonly id: string }): Promise<boolean> {
    const rec = this.records.get(params.id);
    if (!rec?.parked) return false;
    this.records.delete(params.id);
    this.byWorkflowId.delete(rec.workflowId);
    return true;
  }

  /**
   * `rec` after a failed claim: parked at `maxClaims`, else pending — after
   * its backoff with `backoff` (a worker reported the error), at once
   * without (the claimant died: the next one may be healthy). A run
   * enqueued again meanwhile (`requeued`) skips the backoff.
   */
  private failed(params: {
    rec: WorkflowStartRecord;
    error: string;
    backoff: boolean;
    delayMs?: number | undefined;
  }): WorkflowStartRecord {
    const { rec } = params;
    const lastError = boundedStartError(params.error);
    const claimCount = rec.claimCount ?? 0;
    const base = {
      ...unclaimed(rec),
      ...(claimCount > 0 && { claimCount }),
      lastError,
    };
    if (claimCount >= this.maxClaims) return { ...base, parked: true };
    const delayMs =
      !params.backoff || rec.requeued
        ? 0
        : Math.max(params.delayMs ?? 0, startBackoffMs(claimCount));
    return delayMs > 0 ? { ...base, availableAt: this.clock.currentTimeMs() + delayMs } : base;
  }

  async releaseClaimsOf(params: {
    readonly workerId: string;
    readonly reason?: string;
  }): Promise<WorkflowStartRecord[]> {
    const freed: WorkflowStartRecord[] = [];
    const error = params.reason ?? DEAD_WORKER_START_ERROR;
    for (const [id, rec] of this.records) {
      if (rec.claimToken === undefined || rec.claimedBy !== params.workerId) continue;
      const out = this.failed({ rec, error, backoff: false });
      this.records.set(id, out);
      freed.push(out);
    }
    return freed;
  }

  async list(params: WorkflowStartListParams = {}): Promise<WorkflowStartRecord[]> {
    this.reclaimStale();
    const limit = startListLimit(params);
    const out: WorkflowStartRecord[] = [];
    for (const rec of this.records.values()) {
      if (out.length >= limit) break;
      if (!startNamespaceAllowed(rec.namespace, params.namespaces)) continue;
      out.push(rec);
    }
    return out;
  }

  /** The record, if `ref` is its current claim. */
  private current(ref: WorkflowStartClaimRef): WorkflowStartRecord | undefined {
    const rec = this.records.get(ref.id);
    return rec &&
      rec.claimToken === ref.claimToken &&
      (ref.claimedBy === undefined || rec.claimedBy === ref.claimedBy) &&
      startNamespaceAllowed(rec.namespace, ref.namespaces)
      ? rec
      : undefined;
  }

  /** Move stale claims back to pending so a dead worker doesn't strand a start. */
  private reclaimStale(): void {
    const cutoff = this.clock.currentTimeMs() - this.reclaimAfterMs;
    for (const [id, rec] of this.records) {
      if (rec.claimToken === undefined) continue;
      if ((rec.heartbeatAt ?? rec.claimedAt ?? 0) < cutoff) {
        this.records.set(id, this.failed({ rec, error: STALE_START_ERROR, backoff: false }));
      }
    }
  }
}

/** Whether a record is visible to an optional namespace scope. */
export function startNamespaceAllowed(
  namespace: string | undefined,
  namespaces: readonly string[] | undefined,
): boolean {
  if (namespaces === undefined || namespaces.includes("*")) return true;
  return namespace !== undefined && namespaces.includes(namespace);
}

/** Order of `WorkflowStartQueue.metrics`: by name, then version (versionless first). */
export function compareStartMetrics(
  a: { readonly workflowName: string; readonly version?: string },
  b: { readonly workflowName: string; readonly version?: string },
): number {
  if (a.workflowName !== b.workflowName) return a.workflowName < b.workflowName ? -1 : 1;
  const [av, bv] = [a.version ?? "", b.version ?? ""];
  return av === bv ? 0 : av < bv ? -1 : 1;
}

/** `lastError` of a start whose claim went stale (no heartbeat within the reclaim window). */
export const STALE_START_ERROR = "its claim went stale (no heartbeat)";

/** The record as a fresh pending start: no claim, no count, no error, not parked. */
function fresh(rec: WorkflowStartRecord): WorkflowStartRecord {
  return unclaimed(rec);
}

/** The record without its claim, availability and requeue fields: pending, claimable now. */
function unclaimed(rec: WorkflowStartRecord): WorkflowStartRecord {
  return {
    id: rec.id,
    workflowId: rec.workflowId,
    workflowName: rec.workflowName,
    enqueuedAt: rec.enqueuedAt,
    ...(rec.metadata !== undefined && { metadata: rec.metadata }),
    ...(rec.version !== undefined && { version: rec.version }),
    ...(rec.namespace !== undefined && { namespace: rec.namespace }),
    ...(rec.continuation && { continuation: true as const }),
  };
}

/** `rec` without its claim, keeping its claim count and last error. */
function pendingKeepingHistory(rec: WorkflowStartRecord): WorkflowStartRecord {
  return {
    ...unclaimed(rec),
    ...(rec.claimCount !== undefined && { claimCount: rec.claimCount }),
    ...(rec.lastError !== undefined && { lastError: rec.lastError }),
  };
}
