// ---------------------------------------------------------------------------
// ResumeScanner — the loop the sleep and signal scanners share.
//
// Each scan (on a PollLoop) asks a `find` function for due runs page by page
// (keyset, so resuming rows between pages never skips one) and hands each
// run to a bounded pool of resumes. What a resume does is the scanner's
// target (`ScannerTarget`):
//
// - `{ runner, resolveWorkflow }` — drive the run in this process with
//   `runner.run(...)`, which lasts until the run next suspends or finishes.
// - `{ wake }` — hand the run to someone else (e.g. enqueue it for a worker
//   that hosts the workflow) and return.
//
// Resumes run concurrently up to `resumeConcurrency`: one long resume holds
// one slot, not the scan. A run already being resumed is not resumed again.
// With a `leaderElection` only the leader scans, so N instances don't run N
// scans that collide on run locks.
// ---------------------------------------------------------------------------

import type { Workflow } from "../durable/durable-pipeline.ts";
import type { WorkflowRunner } from "../durable/workflow-runner.ts";
import type { WorkflowWakeup } from "../durable/workflow-storage.ts";
import { isTerminalWorkflowStatus, type WorkflowState } from "../durable/workflow-state.ts";
import {
  PollLoop,
  describeError,
  isNetworkError,
  type PollTickResult,
} from "../shared/poll-loop.ts";
import type { WallClock } from "../shared/wall-clock.ts";
import type { LeaderElection } from "./leader-election.ts";

/** How far up the parent chain a scanner looks for a run it can drive. */
const MAX_ANCESTOR_DEPTH = 16;

/** The run a scanner drives for a due run, and the definition to drive it with. */
interface Drive {
  readonly definition: Workflow<unknown, unknown>;
  readonly workflowId: string;
  readonly input: unknown;
}

/** A run a scanner found due, before its definition is resolved. */
export type DueRun = Pick<WorkflowWakeup, "workflowId" | "workflowName" | "input" | "version">;

/** The run a scanner asks `resolveWorkflow` a definition for. */
export interface ScannedRunRef {
  readonly workflowName: string;
  /** The version the run was created with, when it has one. */
  readonly version?: string;
}

/** Drive due runs in this process. */
export interface RunnerScannerTarget {
  /**
   * Runner used to resume due runs: the scanner calls
   * `runner.run({ workflow, workflowId, input })` with the definition
   * `resolveWorkflow` returns.
   */
  readonly runner: WorkflowRunner;
  /**
   * The definition for a run's workflow name and stored version. Return the
   * definition of that version (or one whose `previousVersions` include it)
   * so the runner never resumes a run with another version's code. A run
   * it can't resolve is reported once per name through `onError` and
   * skipped.
   */
  readonly resolveWorkflow: (
    run: ScannedRunRef,
  ) => Workflow<unknown, unknown> | undefined | Promise<Workflow<unknown, unknown> | undefined>;
  readonly wake?: never;
}

/** Hand due runs to someone else (e.g. enqueue them for a worker that hosts the code). */
export interface WakeScannerTarget {
  /**
   * Called once per due run found by a scan, with the run's stored version.
   * Resolves once the run has been handed over. A run stays due until
   * whoever drives it resumes it, so later scans find it again: `wake` must
   * be idempotent per `workflowId`.
   */
  readonly wake: (run: WorkflowWakeup) => Promise<void>;
  readonly runner?: never;
  readonly resolveWorkflow?: never;
}

/** What a scanner does with a due run. */
export type ScannerTarget = RunnerScannerTarget | WakeScannerTarget;

/** The target part of a scanner config, checked: exactly one of `runner` and `wake`. */
export function scannerTargetOf(config: ScannerTarget): ScannerTarget {
  if (config.wake) {
    if (config.runner) throw new Error("scanner config: pass `runner` or `wake`, not both");
    return { wake: config.wake };
  }
  if (!config.runner || !config.resolveWorkflow) {
    throw new Error("scanner config: pass `wake`, or `runner` with `resolveWorkflow`");
  }
  return { runner: config.runner, resolveWorkflow: config.resolveWorkflow };
}

/** Default number of resumes a scanner runs at once. */
export const DEFAULT_RESUME_CONCURRENCY = 10;

/** Default number of due runs one scan sweep hands out before it yields. */
export const DEFAULT_MAX_RUNS_PER_SWEEP = 1_000;

export class ResumeScanner<Row extends DueRun> {
  private readonly name: string;
  private readonly target: ScannerTarget;
  private readonly find: (params: { afterWorkflowId?: string }) => Promise<{
    readonly rows: readonly Row[];
    readonly done: boolean;
  }>;
  private readonly prepare?: (row: Row) => Promise<boolean>;
  private readonly loadRun?: (workflowId: string) => Promise<WorkflowState | null>;
  private readonly onResume?: (workflowId: string) => void;
  private readonly onError?: (workflowId: string, error: unknown) => void;
  private readonly leaderElection?: LeaderElection;
  private readonly concurrency: number;
  private readonly maxRunsPerSweep: number;
  /**
   * Where the next sweep continues after one that ran out of its budget:
   * the last run it handed out. Unset when the last sweep reached the end.
   */
  private cursor: string | undefined;
  private readonly loop: PollLoop;
  private isLeader = false;
  /** Runs being resumed now, by workflow id. */
  private readonly inFlight = new Map<string, Promise<void>>();
  private slotWaiters: (() => void)[] = [];
  /** Workflow name@version pairs already reported as unresolvable. */
  private readonly unknownReported = new Set<string>();

  constructor(params: {
    readonly name: string;
    readonly target: ScannerTarget;
    readonly intervalMs: number;
    readonly clock: WallClock;
    /**
     * One page of due runs after `afterWorkflowId` (keyset), with `done`
     * set on the last page.
     */
    readonly find: (params: { afterWorkflowId?: string }) => Promise<{
      readonly rows: readonly Row[];
      readonly done: boolean;
    }>;
    /**
     * Work to do before resuming (e.g. completing a journaled signal
     * entry). Returning false skips the resume.
     */
    readonly prepare?: (row: Row) => Promise<boolean>;
    /**
     * Reads a run, for a due child run whose workflow has no definition here
     * (a child built at run time, e.g. by a lazy `ctx.child`): the scanner
     * then drives the nearest ancestor that has one, which re-attaches to
     * the child. Without it such runs are reported and skipped.
     */
    readonly loadRun?: (workflowId: string) => Promise<WorkflowState | null>;
    readonly onResume?: (workflowId: string) => void;
    readonly onError?: (workflowId: string, error: unknown) => void;
    readonly leaderElection?: LeaderElection;
    readonly resumeConcurrency?: number;
    /**
     * Due runs one sweep hands out before it ends and the next sweep
     * continues after the last of them (at once, without waiting the
     * interval), so one sweep over a huge backlog re-checks leadership and
     * stop requests, and takes a fresh `now`, every this many runs. Default
     * `DEFAULT_MAX_RUNS_PER_SWEEP`.
     */
    readonly maxRunsPerSweep?: number;
  }) {
    this.name = params.name;
    this.target = params.target;
    this.find = params.find;
    this.prepare = params.prepare;
    this.loadRun = params.loadRun;
    this.onResume = params.onResume;
    this.onError = params.onError;
    this.leaderElection = params.leaderElection;
    this.concurrency = Math.max(1, params.resumeConcurrency ?? DEFAULT_RESUME_CONCURRENCY);
    this.maxRunsPerSweep = Math.max(
      1,
      Math.trunc(params.maxRunsPerSweep ?? DEFAULT_MAX_RUNS_PER_SWEEP),
    );
    this.loop = new PollLoop({
      name: params.name,
      intervalMs: params.intervalMs,
      clock: params.clock,
      tick: () => this.scan(),
      onError: (err, info) => {
        if (isNetworkError(err)) {
          if (info.consecutiveFailures <= 3) {
            console.warn(`[${this.name}] storage unreachable, retrying — ${describeError(err)}`);
          }
        } else {
          console.error(`[${this.name}] scan failed:`, err);
        }
        this.onError?.("(scan-loop)", err);
      },
    });
  }

  /** Runs being resumed right now. */
  get resuming(): number {
    return this.inFlight.size;
  }

  async start(): Promise<void> {
    try {
      await this.loop.start();
    } finally {
      await this.releaseLeadership();
    }
  }

  /**
   * Stop scanning: resolves once the in-flight scan and the resumes it
   * started have finished, and leadership (if any) has been released.
   */
  async stop(): Promise<void> {
    await this.loop.stop();
    await Promise.all(this.inFlight.values());
    await this.releaseLeadership();
  }

  /** Scan now instead of after the current wait (e.g. right after a signal delivery). */
  wake(): void {
    this.loop.wake();
  }

  private async releaseLeadership(): Promise<void> {
    if (!this.isLeader || !this.leaderElection) return;
    this.isLeader = false;
    try {
      await this.leaderElection.release();
    } catch (err) {
      this.onError?.("(scan-loop)", err);
    }
  }

  private async scan(): Promise<PollTickResult> {
    if (this.leaderElection) {
      this.isLeader = await this.leaderElection.tryAcquire();
      if (!this.isLeader) {
        this.cursor = undefined;
        return;
      }
    }
    let afterWorkflowId = this.cursor;
    let handedOut = 0;
    while (!this.loop.stopRequested) {
      // Renew the lease before every further page: a long scan stops as soon
      // as another instance has taken over instead of overlapping its scan.
      if (afterWorkflowId !== this.cursor && this.leaderElection) {
        this.isLeader = await this.leaderElection.tryAcquire();
        if (!this.isLeader) {
          this.cursor = undefined;
          return;
        }
      }
      const page = await this.find(afterWorkflowId === undefined ? {} : { afterWorkflowId });
      for (const row of page.rows) {
        if (this.loop.stopRequested) return;
        await this.dispatch(row);
        handedOut++;
        afterWorkflowId = row.workflowId;
        // Out of budget: end the sweep here; the next one continues after
        // this run, so a backlog is worked off in bounded sweeps.
        if (handedOut >= this.maxRunsPerSweep) {
          const last = page.rows[page.rows.length - 1];
          if (row !== last || !page.done) {
            this.cursor = row.workflowId;
            return "again";
          }
        }
      }
      const last = page.rows[page.rows.length - 1];
      if (page.done || !last) {
        this.cursor = undefined;
        return;
      }
      afterWorkflowId = last.workflowId;
    }
    this.cursor = afterWorkflowId;
  }

  /** Start resuming `row` once a slot is free; doesn't wait for the resume. */
  private async dispatch(row: Row): Promise<void> {
    if (this.inFlight.has(row.workflowId)) return;
    let drive: Drive | undefined;
    if (this.target.runner) {
      drive = await this.driveFor(row);
      if (!drive) {
        this.reportUnknown(row);
        return;
      }
    }
    const key = drive?.workflowId ?? row.workflowId;
    while (this.inFlight.size >= this.concurrency) {
      await new Promise<void>((resolve) => this.slotWaiters.push(resolve));
    }
    if (this.inFlight.has(key)) return;
    const done = this.resume(row, drive).finally(() => {
      this.inFlight.delete(key);
      const waiters = this.slotWaiters;
      this.slotWaiters = [];
      for (const wake of waiters) wake();
    });
    this.inFlight.set(row.workflowId, done);
  }

  private reportUnknown(row: Row): void {
    const key = `${row.workflowName}@${row.version ?? ""}`;
    if (this.unknownReported.has(key)) return;
    this.unknownReported.add(key);
    const version = row.version !== undefined ? ` version "${row.version}"` : "";
    this.onError?.(
      row.workflowId,
      new Error(
        `[${this.name}] no definition for workflow "${row.workflowName}"${version}; its due ` +
          `runs are skipped until resolveWorkflow knows it`,
      ),
    );
  }

  /**
   * What to run for a due `row`: its own definition, or, for a child run
   * whose workflow has none here, the nearest ancestor that has one.
   */
  private async driveFor(row: Row): Promise<Drive | undefined> {
    const resolve = (run: ScannedRunRef) =>
      (this.target as RunnerScannerTarget).resolveWorkflow(run);
    const own = await resolve({
      workflowName: row.workflowName,
      ...(row.version !== undefined && { version: row.version }),
    });
    if (own) return { definition: own, workflowId: row.workflowId, input: row.input };
    if (!this.loadRun) return undefined;
    let parentId = (await this.loadRun(row.workflowId))?.parentWorkflowId;
    for (let depth = 0; parentId !== undefined && depth < MAX_ANCESTOR_DEPTH; depth++) {
      const parent = await this.loadRun(parentId);
      if (!parent || isTerminalWorkflowStatus(parent.status)) return undefined;
      const definition = await resolve({
        workflowName: parent.workflowName,
        ...(parent.version !== undefined && { version: parent.version }),
      });
      if (definition) return { definition, workflowId: parent.workflowId, input: parent.input };
      parentId = parent.parentWorkflowId;
    }
    return undefined;
  }

  private async resume(row: Row, drive: Drive | undefined): Promise<void> {
    try {
      if (this.prepare && !(await this.prepare(row))) return;
      if (drive && this.target.runner) {
        await this.target.runner.run({
          workflow: drive.definition,
          workflowId: drive.workflowId,
          input: drive.input,
        });
      } else if (this.target.wake) {
        await this.target.wake(row as unknown as WorkflowWakeup);
      }
      this.onResume?.(row.workflowId);
    } catch (err) {
      // Expected when the run suspends again (another sleep / signal).
      if ((err as { _tag?: string } | null)?._tag === "WorkflowSuspendedError") return;
      this.onError?.(row.workflowId, err);
    }
  }
}
