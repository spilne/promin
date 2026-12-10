// ---------------------------------------------------------------------------
// withLock — workflow lock acquisition with automatic heartbeat + fencing
// ---------------------------------------------------------------------------
//
// Why this exists:
//
// Without heartbeat, start() with idempotency cannot distinguish a crashed
// workflow from a slow one. Both show status=running with an expired lock.
// The heartbeat is the liveness signal: if the lock is expired, the process
// stopped heartbeating, so it's safe for another caller to re-execute.
//
// How it works:
//
//   1. tryLock() — acquire the lock (or throw WorkflowLockError). The
//      returned fence token is handed to `fn` via `ctx.fenceToken` and
//      threaded to every subsequent mutating call, so a stale holder
//      that wakes up after its lock expired can't corrupt fresh state.
//      With `loadState`, `tryLockAndLoad()` takes the lock and reads the
//      workflow's state in one call.
//   2. setInterval — background heartbeat extends the lock every
//      `heartbeatIntervalMs`, carrying the fence token so only the current
//      holder can extend.
//   3. fn(ctx) — execute the workflow steps, passing `ctx.fenceToken`
//      down into every storage mutation and watching `ctx.signal`.
//   4. finally — clear the heartbeat and release the lock (fenced). Hosts
//      that opt into `detachOnLockLoss` instead race lease loss against `fn`,
//      so a worker slot can be freed even when user code ignores abort.
//
// Losing the lock:
//
//   - A heartbeat rejected with `FenceTokenMismatchError` means another
//     holder has the lock: `ctx.signal` aborts at once.
//   - Other heartbeat failures (storage briefly unavailable) are tolerated
//     until no heartbeat has succeeded for a whole `lockDurationMs`; by
//     then the lock has expired and may be taken, so `ctx.signal` aborts.
//
//   - With `maxHoldMs`, a driver that has held the lock that long stops
//     heartbeating and `ctx.signal` aborts (cause: `WorkflowMaxHoldExceededError`).
//     With `detachOnLockLoss`, `withLock` rejects and releases immediately
//     even when the handler never settles, so recovery need not wait for the
//     lease to expire.
//
//   The abort reason is a `WorkflowLockLostError`. Cooperative code stops at
//   its next safe point. Worker hosts may detach code that ignores abort; its
//   late writes are fenced out.
//
// Cancels (`watchCancel`):
//
//   Each heartbeat that extended the lease also looks at the run's status:
//   the one the storage returned with the extension (`HeartbeatResult`, no
//   extra call), or else one `loadWorkflowStatus` read, so at most one read
//   per beat and none when the backend piggybacks it. A cancelled run aborts
//   `ctx.signal` with a `WorkflowCancelledError`, which stops in-flight
//   steps through their own `ctx.signal`. `ctx.leaseSignal` stays up: it
//   reflects the lock alone, so work that must go on after a cancel (a
//   rollback) can still tell when it no longer owns the run. A cancel is
//   noticed up to one beat late; a failed status read is retried next beat.
//
// Releasing: a `releaseLock` failure never replaces `fn`'s outcome — its
// result or its error (including `WorkflowSuspendedError`) is what the
// caller sees. The lock then expires on its own.
//
// Advisory locks (Postgres): the heartbeat is a no-op (see storage impl).
// ---------------------------------------------------------------------------

import type { FenceToken, WorkflowStorage } from "./workflow-storage.ts";
import type { WorkflowState, WorkflowStatusSnapshot } from "./workflow-state.ts";
import {
  WorkflowCancelledError,
  WorkflowLockError,
  WorkflowLockLostError,
  WorkflowMaxHoldExceededError,
} from "./durable-pipeline-error.ts";
import { isCancelledRun } from "./workflow-state.ts";
import { SystemWallClock, type WallClock } from "../shared/wall-clock.ts";

/**
 * Heartbeat every 30s by default. The previous 10s cadence amplified into
 * N heartbeats per step for remote WorkflowStorage; coarser keeps locks
 * fresh without flooding the wire on long-running workflows.
 */
const DEFAULT_HEARTBEAT_INTERVAL_MS = 30_000;

/**
 * Each heartbeat extends the lock by 120s (4x the interval). The difference
 * between `lockDurationMs` and `heartbeatIntervalMs` is the implicit grace
 * period: if a heartbeat is delayed by a transient network hiccup, the lock
 * still has ~90s of runway before another worker can steal it. Tune both
 * via `WithLockOptions` when a workflow has different latency/contention
 * characteristics.
 */
const DEFAULT_LOCK_EXTENSION_MS = 120_000;

export interface WithLockOptions {
  /** How often to heartbeat (ms). Default: 30_000 */
  heartbeatIntervalMs?: number;
  /** How long to extend the lock on each heartbeat (ms). Default: 120_000 */
  lockDurationMs?: number;
  /**
   * Upper bound on how long this call holds the lock (ms, from acquiring
   * it). Once reached, the heartbeat stops extending the lease and
   * `LockContext.signal` aborts with a `WorkflowLockLostError` whose `cause`
   * is a `WorkflowMaxHoldExceededError`. The fenced lock is released and
   * another driver can reclaim the run even if `fn` never settles. Default:
   * unbounded.
   */
  maxHoldMs?: number;
  /**
   * Return and release the fenced lock as soon as the lease is lost, even if
   * `fn` ignores its abort signal. Intended for queue workers that must free a
   * slot and hand the run to a peer. Detached external effects may therefore
   * be observed more than once. Default: false.
   */
  detachOnLockLoss?: boolean;
  /**
   * With `detachOnLockLoss`: called when this call returns on lock loss while
   * `fn` is still running, with its promise. User code that ignored its abort
   * keeps running until it settles; the host can count and watch it.
   */
  onDetach?: (params: { readonly workflowId: string; readonly work: Promise<unknown> }) => void;
  /**
   * Time source. Drives the heartbeat interval via `clock.setInterval`.
   * Default: real system clock. Tests pass a `FakeWallClock` so advancing
   * time fires heartbeats deterministically without real waits.
   */
  clock?: WallClock;
  /**
   * Also load the workflow's state as the lock is taken, through
   * `storage.tryLockAndLoad` (one round trip on backends that implement
   * it), and hand it to the callback as `LockContext.state`. Falls back to
   * `tryLock` then `loadWorkflow` on a storage without `tryLockAndLoad`.
   * Default: false.
   */
  loadState?: boolean;
  /**
   * Abandon the run: once aborted, `LockContext.signal` aborts too, with a
   * `WorkflowLockLostError` carrying this signal's reason as its `cause`,
   * so the callback stops at its next safe point exactly as on a lost lock
   * and the lock is released for another driver.
   */
  signal?: AbortSignal;
  /**
   * Notice a cancel while `fn` runs (see "Cancels" above): `LockContext.signal`
   * aborts with a `WorkflowCancelledError` once the run reads as cancelled.
   * Costs at most one status read per heartbeat. Default: false.
   */
  watchCancel?: boolean;
}

/** Context passed to `withLock`'s callback. */
export interface LockContext {
  /**
   * Fence token for the lock this callback holds, if the backend supports
   * fencing. Pass it as the `guard` of every mutating call
   * (`storage.saveStepResult({ ...result, guard: { fenceToken } })`) so a
   * stale holder that wakes up after its lock expired is rejected.
   * `undefined` when the backend doesn't issue tokens.
   */
  readonly fenceToken?: FenceToken;
  /**
   * Aborted once the lock is known or presumed lost (reason
   * `WorkflowLockLostError`), or, with `watchCancel`, once the run is seen
   * cancelled (reason `WorkflowCancelledError`). Check it at safe points
   * and stop there.
   */
  readonly signal: AbortSignal;
  /**
   * Aborted only when the lock is known or presumed lost (or the run is
   * abandoned), never by a cancel. For work that outlives a cancel.
   */
  readonly leaseSignal: AbortSignal;
  /**
   * The workflow's state as of taking the lock (`null` when it has no
   * record yet). Set only with `WithLockOptions.loadState`.
   */
  readonly state?: WorkflowState | null;
}

/**
 * Acquire a lock, run `fn` with a background heartbeat, then release.
 *
 * The heartbeat extends the lock every `heartbeatIntervalMs` so that
 * long-running steps don't lose their lock. On completion (success or
 * error) the heartbeat is stopped and the lock is released.
 *
 * @throws WorkflowLockError if the lock cannot be acquired
 *
 * @example
 * ```ts
 * const result = await withLock({
 *   storage,
 *   workflowId: "order-123",
 *   fn: async ({ fenceToken, signal }) => {
 *     // storage mutations carry { fenceToken } so a stale holder that
 *     // wakes up after the lock expired is rejected by the backend.
 *     return await executeSteps({ fenceToken, signal });
 *   },
 * });
 * ```
 */
export async function withLock<T>(params: {
  storage: WorkflowStorage;
  workflowId: string;
  fn: (ctx: LockContext) => Promise<T>;
  options?: WithLockOptions;
}): Promise<T> {
  const { storage, workflowId, fn } = params;
  const heartbeatMs = params.options?.heartbeatIntervalMs ?? DEFAULT_HEARTBEAT_INTERVAL_MS;
  const lockDurationMs = params.options?.lockDurationMs ?? DEFAULT_LOCK_EXTENSION_MS;
  const clock = params.options?.clock ?? SystemWallClock;
  if (params.options?.signal?.aborted) {
    throw new WorkflowLockLostError({
      workflowId,
      message: `Not driving workflow "${workflowId}": the run was abandoned before it started`,
      cause: params.options.signal.reason,
    });
  }

  const { acquired, token, state } = await acquireLock({
    storage,
    workflowId,
    lockDurationMs,
    loadState: params.options?.loadState === true,
  });
  if (!acquired) {
    throw new WorkflowLockError({
      workflowId,
      message: `Could not acquire lock on workflow "${workflowId}" — already running`,
    });
  }

  const guard = token ? { fenceToken: token } : undefined;
  const lost = new AbortController();
  const acquiredMs = clock.currentTimeMs();
  const maxHoldMs = params.options?.maxHoldMs;
  const detachOnLockLoss = params.options?.detachOnLockLoss === true;
  let lastExtendedMs = acquiredMs;
  let released = false;

  // `lost` is the lease alone; `run` also aborts on a cancel.
  const run = new AbortController();
  const abortRun = (): void => {
    if (!run.signal.aborted) run.abort(lost.signal.reason);
  };
  lost.signal.addEventListener("abort", abortRun, { once: true });
  const watchCancel = params.options?.watchCancel === true;
  const cancelObserved = (status: WorkflowStatusSnapshot | null): void => {
    if (status && isCancelledRun(status) && !run.signal.aborted) {
      run.abort(
        new WorkflowCancelledError({
          workflowId,
          message: `Workflow "${workflowId}" was cancelled`,
        }),
      );
    }
  };

  const lostLease = (cause?: unknown): void => {
    lost.abort(
      new WorkflowLockLostError({
        workflowId,
        message:
          `Lost the lock on workflow "${workflowId}": no heartbeat succeeded ` +
          `for ${lockDurationMs}ms`,
        cause,
      }),
    );
  };
  const heartbeatHandle = clock.setInterval(() => {
    if (released || lost.signal.aborted) return;
    if (maxHoldMs !== undefined && clock.currentTimeMs() - acquiredMs >= maxHoldMs) {
      lost.abort(
        new WorkflowLockLostError({
          workflowId,
          message:
            `Stopped driving workflow "${workflowId}": it held the lock for ` +
            `${maxHoldMs}ms (maxHoldMs); the lease is no longer extended`,
          cause: new WorkflowMaxHoldExceededError({
            workflowId,
            maxHoldMs,
            message: `Workflow "${workflowId}" held its lock longer than ${maxHoldMs}ms`,
          }),
        }),
      );
      return;
    }
    // A heartbeat call that never settles must not hide that the lease ran
    // out, so the elapsed time is judged here and not only when a call fails.
    if (clock.currentTimeMs() - lastExtendedMs >= lockDurationMs) {
      lostLease();
      return;
    }
    storage.heartbeat({ workflowId, lockDurationMs, guard }).then(
      (beat) => {
        lastExtendedMs = clock.currentTimeMs();
        if (!watchCancel || run.signal.aborted) return;
        if (beat && beat.status !== undefined) {
          cancelObserved(beat.status);
          return;
        }
        storage.loadWorkflowStatus(workflowId).then(
          (status) => {
            if (!released) cancelObserved(status);
          },
          () => {
            // A failed read is retried on the next beat.
          },
        );
      },
      (error: unknown) => {
        if (released || lost.signal.aborted) return;
        const tag = (error as { _tag?: unknown } | null | undefined)?._tag;
        if (tag === "FenceTokenMismatchError") {
          lost.abort(
            new WorkflowLockLostError({
              workflowId,
              message: `Lost the lock on workflow "${workflowId}": it is held under another fence token`,
              cause: error,
            }),
          );
          return;
        }
        if (clock.currentTimeMs() - lastExtendedMs >= lockDurationMs) lostLease(error);
      },
    );
  }, heartbeatMs);

  let releasePromise: Promise<void> | undefined;
  const release = (): Promise<void> => {
    if (releasePromise) return releasePromise;
    released = true;
    heartbeatHandle.clear();
    try {
      releasePromise = storage.releaseLock({ workflowId, guard }).catch(() => undefined);
    } catch {
      releasePromise = Promise.resolve();
    }
    return releasePromise;
  };

  const external = params.options?.signal;
  const abandon = (): void => {
    if (lost.signal.aborted) return;
    lost.abort(
      new WorkflowLockLostError({
        workflowId,
        message: `Stopped driving workflow "${workflowId}": the run was abandoned`,
        cause: external?.reason,
      }),
    );
    if (detachOnLockLoss) {
      // A worker step may ignore its abort signal forever. Release now, under
      // this holder's fence, so another worker needn't wait for that promise
      // (or the lease) before taking over. Late writes retain the old fence.
      void release();
    }
  };
  if (external?.aborted) abandon();
  else external?.addEventListener("abort", abandon, { once: true });

  let rejectLeaseLoss: ((reason: unknown) => void) | undefined;
  const leaseLost = detachOnLockLoss
    ? new Promise<never>((_, reject) => {
        rejectLeaseLoss = reject;
      })
    : undefined;
  const onLeaseLost = (): void => rejectLeaseLoss?.(lost.signal.reason);
  if (detachOnLockLoss) {
    if (lost.signal.aborted) onLeaseLost();
    else lost.signal.addEventListener("abort", onLeaseLost, { once: true });
  }

  let work: Promise<T>;
  /** Whether `fn`'s promise has settled (so a lock-loss return detached nothing). */
  let settled = false;
  try {
    work = fn({
      fenceToken: token,
      signal: run.signal,
      leaseSignal: lost.signal,
      ...(state !== undefined && { state }),
    });
  } catch (error) {
    work = Promise.reject(error);
  }
  work.then(
    () => {
      settled = true;
    },
    () => {
      settled = true;
    },
  );

  try {
    return leaseLost === undefined ? await work : await Promise.race([work, leaseLost]);
  } finally {
    external?.removeEventListener("abort", abandon);
    lost.signal.removeEventListener("abort", abortRun);
    if (detachOnLockLoss) lost.signal.removeEventListener("abort", onLeaseLost);
    // Once the lease is lost, the caller returns without waiting for user
    // code that ignored its signal. Keep its eventual rejection handled;
    // every late storage mutation still carries the stale fence token.
    if (detachOnLockLoss && lost.signal.aborted) {
      void work.catch(() => undefined);
      if (!settled) {
        try {
          params.options?.onDetach?.({ workflowId, work });
        } catch {
          // A host hook must not change how the lock is given up.
        }
      }
    }
    // Never let a failed release replace fn's result or error; `release`
    // swallows it and the lock expires after the last heartbeat instead.
    await release();
  }
}

/**
 * Take the lock, with the state when `loadState` is set. Otherwise `state`
 * is left out and the callback loads it under the lock itself. Not
 * `async`: the plain `tryLock` path hands back the storage's own promise,
 * adding no extra ticks.
 */
function acquireLock(params: {
  storage: WorkflowStorage;
  workflowId: string;
  lockDurationMs: number;
  loadState: boolean;
}): Promise<{ acquired: boolean; token?: FenceToken; state?: WorkflowState | null }> {
  const { storage, workflowId, lockDurationMs } = params;
  if (params.loadState) {
    return storage
      .tryLockAndLoad({ workflowId, lockDurationMs })
      .then(({ locked, token, state }) =>
        locked ? { acquired: true, token, state } : { acquired: false },
      );
  }
  return storage.tryLock({ workflowId, lockDurationMs });
}
