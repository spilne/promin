// ---------------------------------------------------------------------------
// QueuedWorkflows — worker-driven runs. This process doesn't run workflow
// code: it creates the run row and queues a start; a worker that hosts the
// workflow (and the run's version) claims the start and drives the WHOLE
// run with the engine (`createWorkflowRunner`) against the shared, fenced
// storage. Zorya schedules, queues, observes, wakes and recovers runs:
//
//   - wake-ups: leader-elected sleep and signal scanners find runs whose
//     sleep is due or whose signal arrived (a child run's end included) and
//     queue them again for a hosting worker, with the run's stored version
//   - recovery: a leader-elected sweep queues every run nobody drives
//     (pending / running / compensating, no live lock, quiet for a grace
//     period). A run whose start was lost before it reached the queue is
//     one of those, so it is recovered the same way. Runs another worker
//     drives hold a live lock and are never touched.
//   - the start queue keeps one record per run, so a wake-up, a sweep or a
//     retried trigger for a run already queued changes nothing
//   - advertisements expire unless workers refresh them; workers the
//     registry declares dead lose theirs at once
//   - a start names the run, not its input: the worker drives the stored
//     run with the stored input, so a large input is kept once
//   - every start made claimable is reported to `onStartQueued`; the
//     server turns those into "work available" messages to the workers
//     that can run it (`WorkerWakeups`), and workers keep polling as the
//     fallback
//
// Owns the start queue, the advertisement registry and the worker
// registry; ZoryaServer mounts the worker protocol over them and shows the
// registry on the Workers page.
// ---------------------------------------------------------------------------

import {
  AGENT_STREAM_PROTOCOL_CAPABILITY,
  AGENT_STREAM_BYTES_METADATA_KEY,
  AGENT_STREAM_PROTOCOL_METADATA_KEY,
  AGENT_STREAM_PROTOCOL_VERSION,
} from "@promin/agent";
import {
  SystemWallClock,
  isCancelledRun,
  isTerminalWorkflowStatus,
  latestWorkflowVersion,
  wakeParentOfEndedRun,
  type WallClock,
  type Workflow,
  type WorkflowState,
  type WorkflowStorage,
  type WorkflowVersionRegistry,
} from "@promin/workflow";
import { normalizeRunSecurityContext, sameRunSecurityContext } from "@promin/workflow/storage-kit";
import {
  InMemoryWorkerRegistry,
  createSignalScanner,
  createSleepScanner,
  scannerLeaderKey,
  type SignalScanner,
  type SleepScanner,
  type WorkerRegistry,
} from "@promin/workflow/distributed";
import {
  InMemoryWorkflowStartQueue,
  type WorkflowStartQueue,
  type WorkflowStartRecord,
} from "@promin/workflow/distributed";
import {
  InMemoryWorkflowAdvertisementRegistry,
  type AdvertisedWorkflowName,
  type WorkflowAdvertisementRegistry,
} from "@promin/workflow/distributed";
import type { QueuedStartNotice } from "../worker-wakeups.ts";
import { AdvertisedNames } from "./advertised-names.ts";
import {
  RunCancelledError,
  RunStartRefusedError,
  UnknownWorkflowVersionError,
  UnservedStartError,
  WorkflowNotAdvertisedError,
} from "./errors.ts";
import { assertSharedStores, leaderElectionFor, type ZoryaCluster } from "./cluster.ts";
import { LeaderLoop, forEachOrphanedRun, redeliverChildEndedSignals } from "./run-maintenance.ts";
import {
  ZoryaWorkflows,
  existingRunResult,
  createIdempotentRun,
  findDefinition,
  resetStepsUnderLock,
  stepsFrom,
  type RunStartWait,
  type TriggerOptions,
  type TriggerResult,
} from "./zorya-workflows.ts";
import type { RunSecurityContext } from "@promin/workflow";

/** Where a background failure of `QueuedWorkflows` came from. */
export type QueuedWorkflowsErrorSource = "sleep-wake" | "signal-wake" | "maintenance";

export interface QueuedWorkflowsErrorEvent {
  readonly source: QueuedWorkflowsErrorSource;
  readonly error: unknown;
  /** The run concerned, when the failure is about one. */
  readonly workflowId?: string;
}

export interface QueuedWorkflowsConfig {
  storage: WorkflowStorage;
  /** Start queue workers claim from. Default: in-memory (single instance only). */
  workflowStarts?: WorkflowStartQueue;
  /** Workers' advertisements. Default: in-memory (single instance only). */
  advertisements?: WorkflowAdvertisementRegistry;
  /**
   * The worker registry workers register and heartbeat into (`/rpc/worker`);
   * the Workers page lists it. Default: in-memory (single instance only).
   */
  workerRegistry?: WorkerRegistry;
  /**
   * Promoted versions: a trigger without a version starts the active
   * (promoted) version when a live worker advertises it, else the newest
   * advertised version.
   */
  versionRegistry?: WorkflowVersionRegistry;
  /**
   * Optional in-process definitions — present in hybrid setups where this
   * layer also knows about local workflows (rare; usually empty).
   */
  definitions?: Readonly<Record<string, Workflow<unknown, unknown>>>;
  /**
   * When true, canHandle returns true for any name (optimistic mode): a
   * trigger for a workflow no live worker advertises is queued and waits
   * for one. Default: false (only accept workflows that appear in live
   * advertisements or definitions).
   */
  acceptAny?: boolean;
  /** Optional fallback layer. */
  fallback?: ZoryaWorkflows;
  /**
   * Several Zorya instances share the stores: wake-ups and recovery run on
   * one leader at a time, and every store must be shared (in-memory ones
   * are refused).
   */
  cluster?: ZoryaCluster;
  /** Time source for the scanners and recovery. Default: `SystemWallClock`. */
  clock?: WallClock;
  /** Wake-up scan cadence (ms). `0` disables a scanner. Defaults: 1000 each. */
  wakeups?: { sleepScanIntervalMs?: number; signalScanIntervalMs?: number };
  /**
   * Orphan recovery and housekeeping. `intervalMs` (default 5000) is the
   * sweep cadence; `orphanGraceMs` (default 10 000) leaves runs that
   * changed more recently alone; `workerTimeoutMs` (default 30 000)
   * declares a worker dead (its advertisements are dropped) — except in
   * the first `workerTimeoutMs` after sweeps resume from a gap longer than
   * that (start-up, a new leader, a database outage), when every worker's
   * heartbeat may be stale through no fault of its own;
   * `unservedAfterMs` (default 10 min) is how long a queued start may go
   * with no live worker serving its workflow and version before it is
   * reported (`onError`, `QueuedMaintenanceReport.unserved`).
   * `false` disables it.
   */
  maintenance?:
    | false
    | {
        intervalMs?: number;
        orphanGraceMs?: number;
        workerTimeoutMs?: number;
        unservedAfterMs?: number;
      };
  /** Background failures. Default: `console.error`. */
  onError?: (event: QueuedWorkflowsErrorEvent) => void;
}

/** What one maintenance sweep did. */
export interface QueuedMaintenanceReport {
  /** Orphaned runs found. */
  readonly orphans: number;
  /** Of those, how many were not queued yet and got a new start. */
  readonly requeued: number;
  /** Workers whose advertisements were dropped (dead or expired). */
  readonly expiredWorkers: number;
  /** Lost child-ended wake-ups delivered again. */
  readonly childWakes: number;
  /**
   * Runs failed as unstartable: their start was claimed the queue's
   * `maxClaims` times without completing (it crashed or failed every
   * worker) and was parked.
   */
  readonly unstartable: number;
  /**
   * Queued starts no live worker has served for `unservedAfterMs`: no
   * advertisement (or local definition) has their workflow and version.
   * Each is reported once through `onError`.
   */
  readonly unserved: number;
  /**
   * Set when the sweep did not run: another instance holds the
   * maintenance leadership (or this one is stopping). The counts are 0.
   */
  readonly skipped?: "not_leader";
}

const DEFAULT_SCAN_MS = 1_000;
const DEFAULT_MAINTENANCE_MS = 5_000;
const DEFAULT_ORPHAN_GRACE_MS = 10_000;
const DEFAULT_WORKER_TIMEOUT_MS = 30_000;
const WORKER_RETENTION_MS = 24 * 60 * 60 * 1000;
/** Default `maintenance.unservedAfterMs`. */
const DEFAULT_UNSERVED_AFTER_MS = 10 * 60 * 1000;
/** Queued starts one sweep checks for a serving worker. */
const UNSERVED_SCAN_LIMIT = 1_000;
/** Parked starts one sweep turns into failed runs. */
const PARKED_BATCH = 100;
/** How often the sweep looks for parked parents whose child-ended wake-up was lost. */
const CHILD_WAKE_CHECK_MS = 30_000;

const START_TOKEN_METADATA_KEY = "zorya.startToken";

export class QueuedWorkflows extends ZoryaWorkflows {
  readonly storage: WorkflowStorage;
  readonly workflowStarts: WorkflowStartQueue;
  override readonly advertisements: WorkflowAdvertisementRegistry;
  readonly workerRegistry: WorkerRegistry;
  private readonly acceptAny: boolean;
  private readonly clock: WallClock;
  private readonly onError: (event: QueuedWorkflowsErrorEvent) => void;
  private readonly sleepScanner?: SleepScanner;
  private readonly signalScanner?: SignalScanner;
  private readonly maintenance?: LeaderLoop;
  private readonly orphanGraceMs: number;
  private readonly workerTimeoutMs: number;
  private readonly unservedAfterMs: number;
  /** Start id → when the sweep (this instance's clock) first found it unserved. */
  private readonly unservedSince = new Map<string, { since: number; reported: boolean }>();
  /** The last maintenance sweep's outcome (tests, diagnostics). */
  lastMaintenance?: QueuedMaintenanceReport;
  private lastChildWakeCheck = Number.NEGATIVE_INFINITY;
  /** When this instance last got through a sweep's dead-worker pass (its clock). */
  private lastWorkersPassAt = Number.NEGATIVE_INFINITY;
  /** Dead-worker detection is paused until then (see `maintenance.workerTimeoutMs`). */
  private deadDetectionFrom = Number.NEGATIVE_INFINITY;
  private readonly startListeners = new Set<(notice: QueuedStartNotice) => void>();
  /** Advertised (name, version) pairs, cached briefly for admission and routing. */
  private readonly names: AdvertisedNames;

  constructor(config: QueuedWorkflowsConfig) {
    const advertisements = config.advertisements ?? new InMemoryWorkflowAdvertisementRegistry();
    super({
      advertisements,
      ...(config.versionRegistry && { versionRegistry: config.versionRegistry }),
      ...(config.definitions && { definitions: config.definitions }),
      ...(config.fallback && { fallback: config.fallback }),
      ...(config.cluster && { cluster: config.cluster }),
    });
    this.storage = config.storage;
    this.clock = config.clock ?? SystemWallClock;
    this.workflowStarts =
      config.workflowStarts ?? new InMemoryWorkflowStartQueue({ clock: this.clock });
    this.advertisements = advertisements;
    this.names = new AdvertisedNames({ advertisements, clock: this.clock });
    this.workerRegistry =
      config.workerRegistry ?? new InMemoryWorkerRegistry({ clock: this.clock });
    this.acceptAny = config.acceptAny ?? false;
    this.onError = config.onError ?? defaultOnError;
    if (config.cluster) {
      assertSharedStores({
        owner: "QueuedWorkflows",
        stores: {
          storage: this.storage,
          workflowStarts: this.workflowStarts,
          advertisements: this.advertisements,
          workerRegistry: this.workerRegistry,
          versionRegistry: this.versionRegistry,
          leases: config.cluster.leases,
        },
      });
    }
    this.assertOneCluster();

    const sleepMs = config.wakeups?.sleepScanIntervalMs ?? DEFAULT_SCAN_MS;
    if (sleepMs > 0) {
      this.sleepScanner = createSleepScanner({
        storage: this.storage,
        clock: this.clock,
        scanIntervalMs: sleepMs,
        wake: (run) => this.wake(run),
        leaderElection: leaderElectionFor({
          cluster: config.cluster,
          key: scannerLeaderKey({ scanner: "sleep", namespace: "zorya-worker-runs" }),
          intervalMs: sleepMs,
        }),
        onError: (workflowId, error) =>
          this.report({ source: "sleep-wake", error, ...runIdOf(workflowId) }),
      });
    }
    const signalMs = config.wakeups?.signalScanIntervalMs ?? DEFAULT_SCAN_MS;
    if (signalMs > 0) {
      this.signalScanner = createSignalScanner({
        storage: this.storage,
        clock: this.clock,
        scanIntervalMs: signalMs,
        wake: (run) => this.wake(run),
        leaderElection: leaderElectionFor({
          cluster: config.cluster,
          key: scannerLeaderKey({ scanner: "signal", namespace: "zorya-worker-runs" }),
          intervalMs: signalMs,
        }),
        onError: (workflowId, error) =>
          this.report({ source: "signal-wake", error, ...runIdOf(workflowId) }),
      });
    }

    const maintenance = config.maintenance === false ? undefined : (config.maintenance ?? {});
    this.orphanGraceMs = maintenance?.orphanGraceMs ?? DEFAULT_ORPHAN_GRACE_MS;
    this.workerTimeoutMs = maintenance?.workerTimeoutMs ?? DEFAULT_WORKER_TIMEOUT_MS;
    this.unservedAfterMs = maintenance?.unservedAfterMs ?? DEFAULT_UNSERVED_AFTER_MS;
    if (maintenance) {
      const intervalMs = maintenance.intervalMs ?? DEFAULT_MAINTENANCE_MS;
      this.maintenance = new LeaderLoop({
        name: "zorya-worker-runs-maintenance",
        intervalMs,
        clock: this.clock,
        leaderElection: leaderElectionFor({
          cluster: config.cluster,
          key: "worker-runs/maintenance",
          intervalMs,
        }),
        tick: async () => {
          this.lastMaintenance = await this.sweep();
        },
        onError: (error) => this.report({ source: "maintenance", error }),
      });
    }
  }

  /**
   * A workflow this layer queues: one a live worker advertises, or one a
   * worker advertised within the known-workflow retention (every worker
   * may have stopped: the fleet scaled to zero, or a deploy is between
   * workers), or one the version registry has a version of. The start
   * waits in the queue until a worker that serves it starts.
   */
  protected async canHandle(name: string): Promise<boolean> {
    if (this.acceptAny) return true;
    if (this.definitions && Object.hasOwn(this.definitions, name)) return true;
    // Known covers live: a live advertisement is within the retention.
    const has = (names: readonly { name: string }[]) => names.some((a) => a.name === name);
    if (has(await this.names.known())) return true;
    if (((await this.versionRegistry?.versions(name)) ?? []).length > 0) return true;
    // Never refuse on a cached read: a worker may have just advertised it.
    return has(await this.names.known({ fresh: true }));
  }

  protected async dispatch(
    name: string,
    input: unknown,
    opts?: TriggerOptions,
  ): Promise<TriggerResult> {
    const workflowId = opts?.workflowId ?? crypto.randomUUID();
    const version = await this.resolveVersion({ name, requested: opts?.version });
    const securityContext = this.securityContextForTrigger(opts?.securityContext);

    const created = await createIdempotentRun({
      storage: this.storage,
      workflowId,
      create: () =>
        this.storage.createWorkflow({
          workflowId,
          workflowName: name,
          input,
          ...(opts?.workflowType !== undefined && { workflowType: opts.workflowType }),
          ...(opts?.namespace !== undefined && { namespace: opts.namespace }),
          ...(opts?.metadata !== undefined && { metadata: opts.metadata }),
          ...(opts?.runSource !== undefined && { runSource: opts.runSource }),
          ...(opts?.runSourceId !== undefined && { runSourceId: opts.runSourceId }),
          ...(securityContext !== undefined && { securityContext }),
          ...(version !== undefined && { version }),
        }),
    });
    // An existing run is answered as-is. One still pending may have lost
    // its start (a crash between the create and the enqueue): queue it
    // again — a no-op when its start is still there.
    const existing = existingRunResult({ workflowName: name, workflowId, created });
    if (existing) {
      if (!created.created && created.existing.status === "pending") {
        await this.enqueue({ run: created.existing, source: "queue" });
      }
      return existing;
    }
    await this.enqueue({
      run: {
        workflowId,
        workflowName: name,
        ...(opts?.metadata !== undefined && { metadata: opts.metadata }),
        ...(version !== undefined && { version }),
        ...(opts?.namespace !== undefined && { namespace: opts.namespace }),
      },
      source: "queue",
    });
    return { workflowId };
  }

  /**
   * A worker starts a run to drive in its own process (`worker.run`, an
   * agent task). Only a workflow and version a live worker advertises (the
   * caller's own, in practice: the client refuses workflows it doesn't
   * host): if the worker dies, the run is recovered for one that hosts it.
   * The run's actor is the worker (its request's identity), checked by the
   * security policy before the run exists. No start is queued: the worker
   * drives the run at once; recovery queues it if the worker stops short.
   * Idempotent by `workflowId`.
   */
  async startForWorker(params: {
    readonly workerId: string;
    readonly workflowName: string;
    readonly version?: string;
    readonly workflowId: string;
    readonly input?: unknown;
    readonly namespace?: string;
    readonly runSource?: "api" | "agent";
    readonly securityContext?: RunSecurityContext;
  }): Promise<TriggerResult> {
    const { workerId, workflowName, version, workflowId } = params;
    // Worker ids are self-declared on the worker plane, so the compact
    // (name, version) read answers as much as scanning each worker's full
    // advertisement would. A cached miss is re-read before refusing.
    const advertised = (names: readonly AdvertisedWorkflowName[]) =>
      names.some((n) => n.name === workflowName && (n.version ?? undefined) === version);
    if (
      !advertised(await this.names.live()) &&
      !advertised(await this.names.live({ fresh: true }))
    ) {
      throw new WorkflowNotAdvertisedError({
        workerId,
        workflowName,
        ...(version !== undefined && { version }),
      });
    }
    const securityContext = await this.admitWorkerStart(params);
    const durableAgentStream =
      params.runSource === "agent" && (await this.workerSupportsAgentStream(workerId));
    const created = await createIdempotentRun({
      storage: this.storage,
      workflowId,
      create: () =>
        this.storage.createWorkflow({
          workflowId,
          workflowName,
          input: params.input,
          runSource: params.runSource ?? "api",
          runSourceId: workerId,
          ...(durableAgentStream && {
            metadata: {
              [AGENT_STREAM_PROTOCOL_METADATA_KEY]: AGENT_STREAM_PROTOCOL_VERSION,
              [AGENT_STREAM_BYTES_METADATA_KEY]: 0,
            },
          }),
          ...(params.namespace !== undefined && { namespace: params.namespace }),
          ...(securityContext !== undefined && { securityContext }),
          ...(version !== undefined && { version }),
        }),
    });
    return existingRunResult({ workflowName, workflowId, created }) ?? { workflowId };
  }

  /**
   * Record a run an application drives in its own process (`ZoryaRunner`).
   * No worker advertises such a workflow, so none is required: the security
   * policy alone decides whether the caller may start it. Nothing is queued,
   * and a run whose driver dies is recovered only if a worker hosts it.
   * Idempotent by `workflowId`.
   */
  async startForRunner(params: {
    readonly workflowName: string;
    readonly version?: string;
    readonly workflowId: string;
    readonly workflowType?: string;
    readonly input?: unknown;
    readonly namespace?: string;
    readonly metadata?: Record<string, unknown>;
    readonly securityContext?: RunSecurityContext;
    readonly startToken: string;
  }): Promise<TriggerResult> {
    const { workflowName, version, workflowId, workflowType, namespace, startToken } = params;
    const securityContext = await this.admitWorkerStart(params);
    const created = await createIdempotentRun({
      storage: this.storage,
      workflowId,
      create: () =>
        this.storage.createWorkflow({
          workflowId,
          workflowName,
          input: params.input,
          runSource: "api",
          ...(workflowType !== undefined && { workflowType }),
          ...(namespace !== undefined && { namespace }),
          metadata: { ...params.metadata, [START_TOKEN_METADATA_KEY]: startToken },
          ...(securityContext !== undefined && { securityContext }),
          ...(version !== undefined && { version }),
        }),
    });
    const existing = existingRunResult({ workflowName, workflowId, created });
    // A resent request finds the run its first delivery created.
    const resent =
      !created.created && created.existing.metadata?.[START_TOKEN_METADATA_KEY] === startToken;
    return existing && !resent ? existing : { workflowId };
  }

  /** The identity a worker-plane start records, once the policy allows it. */
  private async admitWorkerStart(params: {
    readonly workflowId: string;
    readonly namespace?: string;
    readonly securityContext?: RunSecurityContext;
  }): Promise<RunSecurityContext | undefined> {
    const { workflowId, namespace } = params;
    const securityContext = this.securityContextForTrigger(params.securityContext);
    if (
      this.executionSecurity &&
      !(await this.executionSecurity.authorizeContext({
        workflowId,
        ...(namespace !== undefined && { namespace }),
        ...(securityContext !== undefined && { securityContext }),
        source: "worker-start",
      }))
    ) {
      throw new RunStartRefusedError(workflowId);
    }
    return securityContext;
  }

  override async rerun(workflowId: string): Promise<void> {
    const state = await this.storage.loadWorkflow(workflowId);
    if (!state) {
      if (this.fallback) return this.fallback.rerun(workflowId);
      throw new Error(`rerun: workflow "${workflowId}" not found`);
    }
    await this.storage.startFreshRun({ workflowId, expectedRun: state.run });
    await this.enqueue({ run: state, source: "queue" });
  }

  /**
   * Re-drive a worker-driven run from `fromStep`: the step and everything
   * downstream (by the DAG a live worker advertises for the run's version)
   * are reset under the run lock, and the run is queued for a worker that
   * hosts that version. Not a fresh run.
   */
  override async resume(params: { workflowId: string; fromStep: string }): Promise<void> {
    const state = await this.storage.loadWorkflow(params.workflowId);
    if (!state) {
      if (this.fallback) return this.fallback.resume(params);
      throw new Error(`resume: workflow "${params.workflowId}" not found`);
    }
    if (isCancelledRun(state)) throw new RunCancelledError(params.workflowId);
    const advertised = (await this.advertisements.distinct()).find(
      (a) =>
        a.name === state.workflowName &&
        (state.version === undefined || a.version === undefined || a.version === state.version),
    );
    const local = this.definitions
      ? findDefinition(this.definitions, state.workflowName)
      : undefined;
    const steps = advertised?.steps ?? local?._definition.steps;
    if (!steps) {
      if (this.fallback) return this.fallback.resume(params);
      throw new Error(
        `resume: no live worker advertises "${state.workflowName}"` +
          `${state.version !== undefined ? ` version "${state.version}"` : ""}`,
      );
    }
    const stepNames = stepsFrom({
      steps,
      fromStep: params.fromStep,
      workflowName: state.workflowName,
    });
    await resetStepsUnderLock({ storage: this.storage, workflowId: params.workflowId, stepNames });
    await this.enqueue({ run: state, source: "queue" });
  }

  /**
   * Run one maintenance sweep now (tests, operators). With maintenance
   * enabled it takes the cluster's maintenance leadership first, and when
   * another instance holds it returns `{ skipped: "not_leader" }` without
   * sweeping, so two instances never sweep at once.
   */
  async maintain(): Promise<QueuedMaintenanceReport> {
    if (this.maintenance && !(await this.maintenance.acquire())) {
      return {
        orphans: 0,
        requeued: 0,
        expiredWorkers: 0,
        childWakes: 0,
        unstartable: 0,
        unserved: 0,
        skipped: "not_leader",
      };
    }
    return this.sweep();
  }

  /** One maintenance sweep, under a leadership already held. */
  private async sweep(): Promise<QueuedMaintenanceReport> {
    const stopped = () => this.maintenance?.stopping ?? false;
    const keepGoing = async () => (this.maintenance ? this.maintenance.stillLeading() : true);

    // Workers first: a dead worker's starts are freed however long the
    // backlog scan below takes. Resumed after a gap (start-up, a new
    // leader, an outage of this instance or the database), the fleet's
    // heartbeats may all be stale: give workers one timeout to beat again
    // before declaring any dead, rather than releasing every claim.
    const sweptAt = this.clock.currentTimeMs();
    if (sweptAt - this.lastWorkersPassAt > this.workerTimeoutMs) {
      this.deadDetectionFrom = sweptAt + this.workerTimeoutMs;
    }
    const dead =
      sweptAt >= this.deadDetectionFrom
        ? await this.workerRegistry.detectDead(this.workerTimeoutMs)
        : [];
    for (const worker of dead) {
      await this.advertisements.remove(worker.workerId);
      // Its claimed starts go back to the queue now, under a cleared token,
      // instead of after the reclaim window; tell connected workers.
      const freed = await this.workflowStarts.releaseClaimsOf({ workerId: worker.workerId });
      for (const start of freed) {
        if (start.parked) continue; // failed below
        this.announceStart({
          workflowId: start.workflowId,
          workflowName: start.workflowName,
          ...(start.version !== undefined && { version: start.version }),
        });
      }
    }
    const expired = await this.advertisements.prune();
    await this.workerRegistry.gc({ retainMs: WORKER_RETENTION_MS });
    // Reached the stores: not a gap. A sweep that failed before here (the
    // database down) leaves it, so the next one after recovery pauses.
    this.lastWorkersPassAt = sweptAt;

    let unstartable = 0;
    for (const start of await this.workflowStarts.listParked({ limit: PARKED_BATCH })) {
      if (stopped() || !(await keepGoing())) break;
      if (await this.failUnstartable(start)) unstartable++;
    }
    const unserved = await this.trackUnserved();

    // Orphans: only a run with no start record lost its enqueue. One that
    // waits in the queue (pending, backing off, parked) is left alone, so
    // a backlog costs one start-queue read per page, not a write per run.
    let requeued = 0;
    const owned = new Map<string, boolean>();
    const owns = async (name: string): Promise<boolean> => {
      let answer = owned.get(name);
      if (answer === undefined) {
        answer = await this.owns(name);
        owned.set(name, answer);
      }
      return answer;
    };
    const orphans = await forEachOrphanedRun({
      storage: this.storage,
      clock: this.clock,
      graceMs: this.orphanGraceMs,
      withInput: false,
      stopped,
      keepGoing,
      filterPage: async (page) => {
        const missing = new Set(
          await this.workflowStarts.missingStarts({
            workflowIds: page.map((run) => run.workflowId),
          }),
        );
        return page.filter((run) => missing.has(run.workflowId));
      },
      visit: async (run) => {
        if (!(await owns(run.workflowName))) return;
        if (await this.enqueue({ run, source: "recovery", keepAvailableAt: true })) requeued++;
      },
    });

    // Lost child-ended wake-ups, every `CHILD_WAKE_CHECK_MS` (a wake-up is
    // rarely lost, and each candidate costs a child load).
    let childWakes = 0;
    const now = this.clock.currentTimeMs();
    if (now - this.lastChildWakeCheck >= CHILD_WAKE_CHECK_MS) {
      this.lastChildWakeCheck = now;
      childWakes = await redeliverChildEndedSignals({ storage: this.storage, stopped, keepGoing });
    }

    return {
      orphans,
      requeued,
      expiredWorkers: dead.length + expired,
      childWakes,
      unstartable,
      unserved,
    };
  }

  /**
   * Find the queued starts no live worker serves, and report each once it
   * has gone unserved for `unservedAfterMs` (timed on this instance's
   * clock from when a sweep first saw it). Returns how many are past it.
   */
  private async trackUnserved(): Promise<number> {
    const now = this.clock.currentTimeMs();
    const servable = await this.servable();
    const seen = new Set<string>();
    let unserved = 0;
    for (const start of await this.workflowStarts.list({ limit: UNSERVED_SCAN_LIMIT })) {
      if (start.claimToken !== undefined || start.parked || servable(start)) continue;
      seen.add(start.id);
      const entry = this.unservedSince.get(start.id) ?? { since: now, reported: false };
      this.unservedSince.set(start.id, entry);
      if (now - entry.since < this.unservedAfterMs) continue;
      unserved++;
      if (!entry.reported) {
        entry.reported = true;
        this.report({
          source: "maintenance",
          workflowId: start.workflowId,
          error: new UnservedStartError({
            workflowName: start.workflowName,
            ...(start.version !== undefined && { version: start.version }),
            forMs: now - entry.since,
          }),
        });
      }
    }
    for (const id of this.unservedSince.keys()) if (!seen.has(id)) this.unservedSince.delete(id);
    return unserved;
  }

  /**
   * Whether a live worker (an advertisement) or a local definition serves
   * a start: the names match and the start is versionless, the definition
   * is, or the versions match. Advertisements list every hosted version,
   * drained previous versions included.
   */
  private async servable(): Promise<
    (start: { readonly workflowName: string; readonly version?: string }) => boolean
  > {
    const served: Array<{ name: string; version?: string }> = [
      ...(await this.advertisements.names()),
    ];
    if (this.definitions) {
      for (const def of Object.values(this.definitions)) {
        served.push({ name: def.name, version: def.version });
      }
    }
    return (start) =>
      served.some(
        (s) =>
          s.name === start.workflowName &&
          (start.version === undefined || s.version === undefined || s.version === start.version),
      );
  }

  /** A run whose queued start no live worker serves right now. */
  protected override async layerStartWait(workflowId: string): Promise<RunStartWait | undefined> {
    const start = await this.workflowStarts.find({ workflowId });
    if (!start || start.claimToken !== undefined || start.parked) return undefined;
    if ((await this.servable())(start)) return undefined;
    return {
      since: new Date(start.enqueuedAt),
      workflowName: start.workflowName,
      ...(start.version !== undefined && { version: start.version }),
    };
  }

  /**
   * End the run of a parked start as failed (`RUN_UNSTARTABLE_ERROR_TAG`,
   * with the start's last error), wake a parent parked on it, and drop the
   * start. True when this call failed the run; a run that already ended
   * keeps its outcome. Resuming the run queues a fresh start.
   */
  private async failUnstartable(start: WorkflowStartRecord): Promise<boolean> {
    const { workflowId } = start;
    let failed = false;
    const state = await this.storage.loadWorkflow(workflowId);
    if (state && !isTerminalWorkflowStatus(state.status)) {
      const error = unstartableRunMessage(start);
      await this.storage.failWorkflow({ workflowId, error, errorTag: RUN_UNSTARTABLE_ERROR_TAG });
      const after = await this.storage.loadWorkflow(workflowId);
      if (after?.status === "failed" && after.errorTag === RUN_UNSTARTABLE_ERROR_TAG) {
        failed = true;
        this.report({ source: "maintenance", workflowId, error: new Error(error) });
        await wakeParentOfEndedRun({ storage: this.storage, state: after });
      }
    }
    await this.workflowStarts.discardParked({ id: start.id });
    return failed;
  }

  protected override async onStart(): Promise<void> {
    if (this.sleepScanner) void this.sleepScanner.start();
    if (this.signalScanner) void this.signalScanner.start();
    this.maintenance?.start();
  }

  protected override async onStop(): Promise<void> {
    await Promise.all([
      this.sleepScanner?.stop(),
      this.signalScanner?.stop(),
      this.maintenance?.stop(),
    ]);
  }

  /**
   * Listen for starts that became claimable: called after an enqueue
   * (trigger, rerun, resume, wake-up, recovery) that left a start claimable
   * now that was not before, with the run, its workflow and version, so
   * connected workers can be told to claim now (`WorkerWakeups`). Returns
   * the unsubscribe function.
   */
  onStartQueued(listener: (notice: QueuedStartNotice) => void): () => void {
    this.startListeners.add(listener);
    return () => {
      this.startListeners.delete(listener);
    };
  }

  /**
   * Queue a start for `run`; true when a new record was created. The start
   * names the run only: the worker drives it with the stored input.
   */
  private async enqueue(params: {
    readonly run: {
      readonly workflowId: string;
      readonly workflowName: string;
      readonly version?: string;
      readonly metadata?: Record<string, unknown>;
      /** The run's fairness lane in the start queue. */
      readonly namespace?: string;
    };
    readonly keepAvailableAt?: boolean;
    /**
     * `"wake"` queues a run already in flight (a due sleep, a signal): the
     * start queue claims it ahead of new triggers.
     */
    readonly source: "queue" | "wake" | "recovery";
  }): Promise<boolean> {
    const { run } = params;
    if (
      this.executionSecurity &&
      !(await this.executionSecurity.authorizeStoredRun(run.workflowId, params.source))
    ) {
      return false;
    }
    const { created, claimable } = await this.workflowStarts.enqueue({
      workflowId: run.workflowId,
      workflowName: run.workflowName,
      ...(run.metadata !== undefined && { metadata: run.metadata }),
      ...(run.version !== undefined && { version: run.version }),
      ...(run.namespace !== undefined && { namespace: run.namespace }),
      ...(params.source === "wake" && { continuation: true }),
      ...(params.keepAvailableAt && { keepAvailableAt: true }),
    });
    // Only a start claimable now is worth a wake-up: a requeued one goes
    // back to pending when its claim ends (that worker claims again at
    // once), and a delayed one is claimed when its delay is up (the
    // releasing worker's timer) or at a poll.
    if (!claimable) return created;
    this.announceStart({
      workflowId: run.workflowId,
      workflowName: run.workflowName,
      ...(run.version !== undefined && { version: run.version }),
    });
    return created;
  }

  /** Tell `onStartQueued` listeners a start is claimable now. */
  private announceStart(notice: QueuedStartNotice): void {
    for (const listener of this.startListeners) {
      try {
        listener(notice);
      } catch {
        // A throwing listener must not fail the caller.
      }
    }
  }

  /** A due or signalled run: queue it for a worker unless another layer drives it. */
  private async wake(run: {
    readonly workflowId: string;
    readonly workflowName: string;
    readonly version?: string;
    readonly reason: "sleep" | "signal-timeout" | "signal" | "update";
  }): Promise<void> {
    if (!(await this.owns(run.workflowName))) return;
    // A timer due by this instance's clock keeps a worker's hold (it set
    // the delay because the timer isn't due yet by its own); a delivered
    // signal or an update request is claimable at once.
    await this.enqueue({
      run,
      keepAvailableAt: run.reason !== "signal" && run.reason !== "update",
      source: "wake",
    });
  }

  /** Recheck a claimed start immediately before exposing it to a worker. */
  async authorizeWorkerStart(workflowId: string): Promise<boolean> {
    return this.executionSecurity
      ? this.executionSecurity.authorizeStoredRun(workflowId, "worker-claim")
      : true;
  }

  /**
   * Keep durable agent runs on workers that can append their replay stream.
   * A run that never started, claimed by a capable worker hosting it as an
   * agent turn (`agentStream`), negotiates the stream here: an agent run
   * triggered through the API, a schedule or the queue streams durably like
   * an agent task does. Only its first run: a rerun keeps the earlier run's
   * stream rows, which the new run's events must not follow.
   */
  async canWorkerClaim(params: {
    readonly workflowId: string;
    readonly workerId: string | undefined;
    readonly agentStream: boolean;
  }): Promise<boolean> {
    const { workflowId, workerId } = params;
    const run = await this.storage.loadWorkflow(workflowId);
    if (run?.metadata?.[AGENT_STREAM_PROTOCOL_METADATA_KEY] === AGENT_STREAM_PROTOCOL_VERSION) {
      return workerId !== undefined && this.workerSupportsAgentStream(workerId);
    }
    if (
      params.agentStream &&
      workerId !== undefined &&
      run &&
      neverStarted(run) &&
      (await this.workerSupportsAgentStream(workerId))
    ) {
      // The claim is this worker's alone and the run holds no lock yet:
      // the runner reads the metadata when it takes the lock.
      await this.storage.setWorkflowMetadata({
        workflowId,
        patch: {
          [AGENT_STREAM_PROTOCOL_METADATA_KEY]: AGENT_STREAM_PROTOCOL_VERSION,
          [AGENT_STREAM_BYTES_METADATA_KEY]: 0,
        },
      });
    }
    return true;
  }

  private async workerSupportsAgentStream(workerId: string): Promise<boolean> {
    const workers = await this.workerRegistry.list({ status: "active" });
    return workers.some(
      (worker) =>
        worker.workerId === workerId &&
        worker.capabilities.includes(AGENT_STREAM_PROTOCOL_CAPABILITY),
    );
  }

  /** Recheck a worker's lock acquisition even if it bypassed the start queue. */
  async authorizeWorkerLock(workflowId: string): Promise<boolean> {
    return this.executionSecurity
      ? this.executionSecurity.authorizeStoredRun(workflowId, "worker-lock")
      : true;
  }

  /** A remote child create must carry and pass the inherited identity. */
  async authorizeWorkerChild(params: {
    readonly workflowId: string;
    readonly parentWorkflowId: string;
    readonly namespace?: string;
    readonly securityContext?: RunSecurityContext;
  }): Promise<boolean> {
    const parent = await this.storage.loadWorkflow(params.parentWorkflowId);
    let requested: RunSecurityContext | undefined;
    try {
      requested =
        params.securityContext === undefined
          ? undefined
          : normalizeRunSecurityContext(params.securityContext);
    } catch {
      return false;
    }
    if (!parent || !sameRunSecurityContext(parent.securityContext, requested)) {
      return false;
    }
    return this.executionSecurity
      ? this.executionSecurity.authorizeContext({
          workflowId: params.workflowId,
          ...(params.namespace !== undefined && { namespace: params.namespace }),
          ...(requested !== undefined && { securityContext: requested }),
          source: "child-create",
        })
      : true;
  }

  /**
   * True when runs of `name` are this layer's to wake and recover: it is the
   * chain's owner of the name, or no layer handles the name (a run whose
   * workers are all gone right now still waits for one).
   */
  private async owns(name: string): Promise<boolean> {
    const owner = await this.ownerOf(name);
    return owner === undefined || owner === this;
  }

  /**
   * The version a trigger starts. A requested version must be one some
   * live worker advertises (or a local definition's), or, while no worker
   * of the workflow is live, a known one (advertised within the retention,
   * or in the version registry). Without one: the promoted version when it
   * is available, else the newest available version (numeric / semver
   * order), else none. Live workers decide when there are any: a version
   * only an old, stopped worker served is not picked over them.
   */
  private async resolveVersion(params: {
    readonly name: string;
    readonly requested: string | undefined;
  }): Promise<string | undefined> {
    const { name, requested } = params;
    let available = await this.availableVersions({ name, fresh: false });
    if (requested !== undefined) {
      if (this.acceptAny || available.includes(requested)) return requested;
      // Never refuse on a cached read: a worker may have just advertised it.
      available = await this.availableVersions({ name, fresh: true });
      if (available.includes(requested)) return requested;
      throw new UnknownWorkflowVersionError({ workflowName: name, version: requested, available });
    }
    const active = await this.versionRegistry?.findActive?.(name);
    if (active && available.includes(active.version)) return active.version;
    return latestWorkflowVersion(available);
  }

  /**
   * Versions of `name` a run may be queued under: those live workers
   * advertise plus the local definition's; with neither (scaled to zero),
   * those known from earlier workers and the version registry.
   */
  private async availableVersions(params: {
    readonly name: string;
    readonly fresh: boolean;
  }): Promise<string[]> {
    const { name, fresh } = params;
    const versionsOf = (ads: readonly { name: string; version?: string }[]) =>
      ads.filter((a) => a.name === name && a.version !== undefined).map((a) => a.version as string);
    const live = (await this.names.live({ fresh })).filter((a) => a.name === name);
    const local = this.definitions ? findDefinition(this.definitions, name) : undefined;
    const available = versionsOf(live);
    if (local?.version !== undefined) available.push(local.version);
    if (live.length > 0 || local !== undefined) return available;
    const registered = (await this.versionRegistry?.versions(name)) ?? [];
    return [...new Set([...versionsOf(await this.names.known({ fresh })), ...registered])];
  }

  private report(event: QueuedWorkflowsErrorEvent): void {
    try {
      this.onError(event);
    } catch {
      // A throwing error hook must not take a background loop down.
    }
  }
}

/** `errorTag` of a run failed because its start could not be run (see `QueuedMaintenanceReport.unstartable`). */
export const RUN_UNSTARTABLE_ERROR_TAG = "RunUnstartableError";

function unstartableRunMessage(start: WorkflowStartRecord): string {
  const attempts = start.claimCount ?? 0;
  return (
    `the run could not be started: ${attempts} attempt${attempts === 1 ? "" : "s"} ` +
    `ended without completing` +
    (start.lastError !== undefined ? `; last: ${start.lastError}` : "")
  );
}

/** The run's first run, never picked up: no step ran and nothing started it. */
function neverStarted(run: WorkflowState): boolean {
  return (
    run.status === "pending" &&
    run.run === 1 &&
    run.startedAt === undefined &&
    Object.keys(run.steps).length === 0
  );
}

function runIdOf(workflowId: string): { workflowId?: string } {
  return workflowId.startsWith("(") ? {} : { workflowId };
}

function defaultOnError(event: QueuedWorkflowsErrorEvent): void {
  console.error(
    `[zorya] ${event.source} failed${event.workflowId ? ` (run ${event.workflowId})` : ""}:`,
    event.error,
  );
}
