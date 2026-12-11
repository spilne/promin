// ---------------------------------------------------------------------------
// ZoryaWorker — a process that hosts workflow code and drives whole runs.
//
// The worker advertises the workflows (and versions) it hosts, claims their
// starts from Zorya's start queue — only starts of a version it hosts — and
// drives each claimed run end to end with the engine (`createWorkflowRunner`)
// against Zorya's storage over `/rpc/storage`, fenced by the run lock. Zorya
// queues new runs, wake-ups (a due sleep, a delivered signal, a child run's
// end) and orphans for recovery; the worker just drives what it claims.
//
// Guarantees:
//   - at most `concurrency` runs are driven at once; a claim never takes
//     more starts than there are free slots
//   - a start is completed only once its run has ended or suspended; a run
//     that stopped short (its lock held elsewhere, a lost lock, a storage
//     outage) is released back to the queue, so it is driven again
//   - each claim is heartbeated; a lost claim aborts the run at its next
//     safe point (`run({ signal })`), so two workers never keep driving it
//   - `stop({ timeoutMs })` stops claiming, waits for runs in flight, then
//     abandons the rest and releases their starts for another worker
//   - start-up, advertising and every protocol call retry with backoff: a
//     worker started before Zorya, or across a Zorya restart, recovers on
//     its own and re-advertises
//   - new work is claimed at once: Zorya sends a "work available" message
//     over the control socket when it queues a start this worker can run,
//     and the worker claims (unless every slot is busy — a freed slot
//     claims anyway). A claim that fills every free slot claims again at
//     once. Polling stays the fallback for a lost message or a start
//     queued on another Zorya instance, at a slower, jittered cadence
//   - a start released with a delay (a sleep due soon, a run locked
//     elsewhere) is claimed again when the delay is up, not at the next poll
//   - a claim carries no input: the run is driven with its stored input
//   - every timer runs on the injected `WallClock`
//
// Step bodies are at-least-once: a run resumed after a crash re-runs the
// step that was in flight. Make them idempotent.
// ---------------------------------------------------------------------------

import {
  SystemWallClock,
  createWorkflowRunner,
  describeQueryHost,
  invokeQueryHandler,
  isTerminalWorkflowStatus,
  listQueryHandlers,
  workflowClosure,
  type RunLockOptions,
  type TimerHandle,
  type WallClock,
  type Workflow,
  type WorkflowRunner,
} from "@promin/workflow";
import { PollLoop, describeError, isNetworkError } from "@promin/workflow/distributed";
import type { WorkflowStartClaim, ZoryaClient } from "./zorya-client.ts";
import { WorkerControlSocket } from "./worker-control-socket.ts";
import { AgentRunLog } from "./agent-run-log.ts";
import type { SessionEventBus } from "@promin/agent";

/** Which part of the worker a reported error came from. */
export type ZoryaWorkerErrorPhase =
  | "advertise"
  | "claim"
  | "heartbeat"
  | "settle"
  | "run"
  /** Persisting an agent run's events (`agentBus`) failed; the live stream goes on. */
  | "agent-events"
  | "stop"
  /** The control socket could not connect, or dropped: no wake-ups until it is back. */
  | "control";

export interface ZoryaWorkerErrorEvent {
  readonly phase: ZoryaWorkerErrorPhase;
  readonly error: unknown;
  /** The run concerned, when there is one. */
  readonly workflowId?: string;
}

export interface ZoryaWorkerConfig {
  client: ZoryaClient;
  /**
   * Workflow definitions this worker hosts. Their `previousVersions` and the
   * children of their `.subworkflow()` steps are hosted too.
   */
  workflows: ReadonlyArray<Workflow<unknown, unknown>>;
  /** Stable worker id. Default: random UUID. */
  workerId?: string;
  /** Capability tags, recorded in the worker registry. */
  capabilities?: readonly string[];
  /** Most runs driven at once; claims never exceed the free slots. Default 10. */
  concurrency?: number;
  /**
   * Presence cadence (ms), jittered by +-20%. Each tick refreshes the
   * worker's registry heartbeat and advertisement in place (one request,
   * a primary-key update each); the full register + advertise is sent at
   * start-up and again only when the server lost the worker. Keep it well
   * under the server's advertisement TTL (60 s by default). Default 10_000.
   */
  heartbeatIntervalMs?: number;
  /**
   * Start-queue polling, the fallback to wake-ups. `intervalMs` is the idle
   * poll cadence: default `DEFAULT_POLL_INTERVAL_MS` (5 s) while the control
   * socket is open (wake-ups arrive), or the cadence the server names on
   * connect when its wake-ups reach every worker (30 s by default; see
   * `remoteWorkers.wakeups`), and `DEFAULT_POLL_INTERVAL_WITHOUT_WAKEUPS_MS`
   * (1 s) without the socket, or while it is not open (see
   * `disconnectedIntervalMs`). Setting `intervalMs` ignores the server's. `jitter` (default 0.2) spreads each idle wait over
   * `intervalMs × [1 - jitter, 1 + jitter]` so a fleet doesn't poll in
   * lockstep. A claim that filled every free slot claims again at once.
   * `claimHeartbeatMs` (default 30_000) keeps each claim alive; keep it well
   * under the server queue's reclaim window (120 s by default). `false`
   * disables claiming (the worker only advertises and serves control
   * commands).
   */
  pollWorkflowStarts?:
    | false
    | {
        intervalMs?: number;
        /**
         * Poll cadence while the control socket is not open (not yet
         * connected, dropped, refused): wake-ups can't arrive then. Default
         * `DEFAULT_POLL_INTERVAL_WITHOUT_WAKEUPS_MS`, never above `intervalMs`.
         */
        disconnectedIntervalMs?: number;
        jitter?: number;
        claimHeartbeatMs?: number;
      };
  /**
   * How long a start whose run is locked elsewhere waits before it can be
   * claimed again (ms). Default 5_000.
   */
  lockedRetryDelayMs?: number;
  /**
   * The run lock's lease (`WorkflowRunnerConfig.lock`). A run this worker
   * was driving when it died is recovered once the lease expires (the
   * server releases a dead worker's claimed starts when it declares it
   * dead). Default: `DEFAULT_WORKER_LOCK_DURATION_MS` (30 s) with a
   * `DEFAULT_WORKER_LOCK_HEARTBEAT_MS` (10 s) heartbeat — shorter than the
   * runner's own 120 s, so a killed worker's run is taken over sooner, for
   * one heartbeat per run every 10 s.
   */
  lock?: RunLockOptions;
  /**
   * Default timeout for each worker-driven step attempt (ms), so a step
   * that never settles (a hung call) fails and retries instead of pinning a
   * slot. Applies to steps whose body is user code (normal, branch, match,
   * map, parallel); journaled steps such as agent turns, sleeps, signal
   * waits and child runs are exempt. A workflow's `defaultStepTimeoutMs`
   * or a step's own `timeoutMs` wins (`null` on a step opts it out);
   * `null` here disables the default. Default:
   * `DEFAULT_WORKER_STEP_TIMEOUT_MS` (30 s).
   */
  defaultStepTimeoutMs?: number | null;
  /** Time source for every timer. Default: `SystemWallClock`. */
  clock?: WallClock;
  /** Optional sample-input lookup for dashboard trigger forms. */
  sampleInput?: (workflowName: string) => unknown;
  /**
   * Application version, surfaced on the Workers page so operators can
   * spot stragglers during a rolling deploy.
   */
  version?: string;
  /** Free-form labels surfaced on the Workers page. */
  labels?: Record<string, string>;
  /** Namespaces this worker serves (informational). */
  namespaces?: readonly string[];
  /**
   * Raw metadata — merged with auto-detected fields (hostname, pid,
   * runtime). Anything passed here overrides the auto-detected defaults.
   */
  metadata?: Record<string, unknown>;
  /**
   * The persistent worker → server WebSocket (`worker.control`): Zorya's
   * "work available" wake-ups, agent event streaming and workflow query
   * handlers. Default: on. `false` leaves the worker on polling alone (at
   * the faster default cadence).
   */
  controlSocket?:
    | boolean
    | {
        /** Initial reconnect delay. Default 250ms. */
        reconnectDelayMs?: number;
        /** Max reconnect delay. Default 30_000ms. */
        maxReconnectDelayMs?: number;
        /** WebSocket constructor. Default: the global `WebSocket`. Tests pass a fake. */
        WebSocketImpl?: typeof WebSocket;
      };
  /** Background failures. Default: logs (network blips tersely). */
  onError?: (event: ZoryaWorkerErrorEvent) => void;
}

/** Abort reason for a run whose start claim was lost. */
export class StartClaimLostError extends Error {
  readonly _tag = "StartClaimLostError";
  constructor(workflowId: string) {
    super(`Lost the start claim of run "${workflowId}"; another worker owns it now`);
    this.name = "StartClaimLostError";
  }
}

/** Abort reason for runs abandoned by `stop({ timeoutMs })`. */
export class ZoryaWorkerStoppingError extends Error {
  readonly _tag = "ZoryaWorkerStoppingError";
  constructor() {
    super("The worker is stopping");
    this.name = "ZoryaWorkerStoppingError";
  }
}

/** A run this worker is driving. */
/** A run started in this process with `run` (no start), holding a slot. */
interface LocalRun {
  readonly abort: AbortController;
  /** Settles once the run stopped, whatever its outcome. */
  readonly done: Promise<void>;
}

interface InFlightRun {
  readonly claim: WorkflowStartClaim;
  readonly abort: AbortController;
  /** Settles once the run stopped and its start was completed or released. */
  readonly done: Promise<void>;
  /** Set once the start must not be completed or released by the settle path. */
  settled: boolean;
}

/** Statuses a start is done for: the run ended or waits for a wake-up. */
function runIsAtRest(status: string): boolean {
  return status === "suspended" || isTerminalWorkflowStatus(status as never);
}

/** Idle poll cadence when Zorya's wake-ups reach the worker (control socket on). */
export const DEFAULT_POLL_INTERVAL_MS = 5_000;
/** Idle poll cadence without the control socket: polling is all there is. */
export const DEFAULT_POLL_INTERVAL_WITHOUT_WAKEUPS_MS = 1_000;
/** Longest idle poll cadence a server can ask for (ms). */
const MAX_ADVISED_POLL_INTERVAL_MS = 300_000;
/** Default spread of the idle poll wait (fraction of the interval). */
export const DEFAULT_POLL_JITTER = 0.2;

/**
 * Ceiling of the presence and claim loops' error backoff (ms): failures
 * back off past the idle poll rate, jittered, so a fleet doesn't hammer a
 * struggling server in step. A control socket that reconnects claims and
 * re-advertises at once, whatever the backoff.
 */
const MAX_ERROR_BACKOFF_MS = 30_000;
/** Default run-lock lease of a worker-driven run (ms). */
export const DEFAULT_WORKER_LOCK_DURATION_MS = 30_000;
/** Default run-lock heartbeat of a worker-driven run (ms). */
export const DEFAULT_WORKER_LOCK_HEARTBEAT_MS = 10_000;
/**
 * Share of a `stop({ timeoutMs })` budget kept for the handover — releasing
 * abandoned runs' starts and deregistering — after runs had their time.
 */
export const STOP_HANDOVER_SHARE = 0.25;
/** Most of a stop budget kept for the handover (ms). */
export const MAX_STOP_HANDOVER_MS = 2_000;

/** Counters of the claim path (`ZoryaWorker.stats`). */
export interface ZoryaWorkerStats {
  /** Claim requests sent. */
  readonly claimCalls: number;
  /** Starts claimed. */
  readonly claimed: number;
  /** "Work available" messages received. */
  readonly wakeups: number;
  /** Of those, how many arrived with every slot busy and were ignored. */
  readonly wakeupsIgnored: number;
  /** Whether the control socket is open now (wake-ups can arrive). */
  readonly controlSocketOpen: boolean;
  /** Failed or dropped control-socket connections. */
  readonly controlSocketFailures: number;
  /**
   * Runs this worker stopped driving after losing their lock (a step ran
   * past `lock.maxHoldMs`, or the lease lapsed) while user code kept going.
   * The slot and the run were handed back; the code runs until it settles,
   * its late writes fenced out.
   */
  readonly detachedRuns: number;
  /** Of `detachedRuns`, how many are still running user code now. */
  readonly detachedRunning: number;
}

/** Pending claim wake-ups for released starts; past it the poll covers them. */
const MAX_RELEASE_WAKEUPS = 1_024;

const SETTLE_RETRIES = 5;
/**
 * A run suspended on a sleep due within this long keeps its start until the
 * wake time instead of completing it (see `drive`).
 */
const HOLD_SUSPENDED_START_MS = 60_000;

/**
 * The worker's run-lock settings: the given ones over the worker defaults.
 * A lease set without a heartbeat gets one a third as long (never the
 * default 10 s, which could outlast a shorter lease).
 */
function workerLockOptions(lock: RunLockOptions | undefined): RunLockOptions {
  const durationMs = lock?.durationMs ?? DEFAULT_WORKER_LOCK_DURATION_MS;
  const heartbeatIntervalMs =
    lock?.heartbeatIntervalMs ??
    (lock?.durationMs !== undefined
      ? Math.max(1, Math.floor(durationMs / 3))
      : DEFAULT_WORKER_LOCK_HEARTBEAT_MS);
  return { ...lock, durationMs, heartbeatIntervalMs };
}

export class ZoryaWorker {
  readonly workerId: string;
  readonly client: ZoryaClient;
  readonly runner: WorkflowRunner;
  /**
   * Persistent WS to the Zorya server. Defined when `config.controlSocket`
   * is truthy. Public so feature integrations (agent streaming, query
   * handlers) can register command handlers + send frames.
   */
  readonly control?: WorkerControlSocket;
  /**
   * Active agent streams hosted on this worker, keyed by workflowId. The
   * value subscribes an observer and returns an unsubscribe function.
   */
  readonly streams = new Map<string, (observer: (event: unknown) => void) => () => void>();
  /** streamId → unsubscribe handle for an active server-pushed agent stream. */
  private readonly activeStreams = new Map<string, () => void>();
  private readonly config: ZoryaWorkerConfig;
  private readonly clock: WallClock;
  private readonly concurrency: number;
  /** Claim heartbeat in use: the configured one, held under the server's reclaim window. */
  private claimHeartbeatMs: number;
  /** Whether `claimHeartbeatMs` was set explicitly (an unsafe value is then reported). */
  private readonly claimHeartbeatConfigured: boolean;
  /** Reclaim window the server last reported; the heartbeat is held under it. */
  private reclaimAfterMs: number | undefined;
  /**
   * Id of a claim call that got no answer: the next call reuses it, so the
   * server hands back the starts that call claimed instead of stranding
   * them until its reclaim window.
   */
  private pendingClaimId: string | undefined;
  private readonly lockedRetryDelayMs: number;
  /** Every definition hosted (workflows, previous versions, children). */
  private readonly hosted: Workflow<unknown, unknown>[];
  /** name → version → definition (`VERSIONLESS` for definitions without one). */
  private readonly byNameAndVersion: Map<
    string,
    Map<string | typeof VERSIONLESS, Workflow<unknown, unknown>>
  >;
  /** name → the definition passed in `config.workflows` (new runs without a version). */
  private readonly primary: Map<string, Workflow<unknown, unknown>>;
  private readonly presence: PollLoop;
  private readonly claims?: PollLoop;
  private readonly inFlight = new Map<string, InFlightRun>();
  /** Event logs of the agent runs being driven (`agentBus`), by workflow id. */
  private readonly agentRuns = new Map<string, { log: AgentRunLog; unregister: () => void }>();
  /** Runs started with `run`, by workflow id: each holds a slot like a claimed run. */
  private readonly localRuns = new Map<string, LocalRun>();
  /** `run` calls waiting for a free slot, oldest first. */
  private slotWaiters: Array<{ grant: () => void; refuse: (error: Error) => void }> = [];
  private started = false;
  private stopping = false;
  /**
   * This start's registration id: a register retried after `stop` retired
   * the worker carries it and is ignored. Fresh on every `start`.
   */
  private incarnation: string = crypto.randomUUID();
  private advertised = false;
  /** The presence refresh in flight, if any (see `stop`). */
  private presenceRefresh: Promise<void> | undefined;
  private readyWaiters: Array<() => void> = [];
  private readonly startedAt: string;
  // Activity shown on the Workers page.
  private readonly activeRuns = new Map<string, { workflowName: string; startedAt: number }>();
  private completedCount = 0;
  private failedCount = 0;
  private readonly recentRuns: Array<{
    workflowId: string;
    workflowName: string;
    status: "completed" | "failed";
    durationMs: number;
    at: string;
  }> = [];
  private readonly RECENT_RUNS_CAP = 20;
  private readonly counters = {
    claimCalls: 0,
    claimed: 0,
    wakeups: 0,
    wakeupsIgnored: 0,
    controlSocketFailures: 0,
    detachedRuns: 0,
  };
  /** User code still running for runs detached on lock loss, by workflow id. */
  private readonly detached = new Map<string, Promise<unknown>>();
  private readonly pollOpenMs: number;
  private readonly pollFallbackMs: number;
  /** `pollWorkflowStarts.intervalMs` was set: the server's cadence is ignored. */
  private readonly pollIntervalConfigured: boolean;
  /** The cadence the connected server asked for, while its socket is open. */
  private pollAdvisedMs: number | undefined;
  private controlOpen = false;
  /** A control-socket failure was reported since it was last open. */
  private controlFailureReported = false;
  /** Due times (ms, ascending) at which a released start becomes claimable again. */
  private releaseWakeups: number[] = [];
  private releaseWakeTimer?: { handle: TimerHandle; dueAt: number };

  /** Start a fluent `ZoryaWorker` configuration (see `ZoryaWorkerBuilder`). */
  static builder(): ZoryaWorkerBuilder {
    return new ZoryaWorkerBuilder();
  }

  constructor(config: ZoryaWorkerConfig) {
    this.config = config;
    this.client = config.client;
    this.clock = config.clock ?? SystemWallClock;
    this.workerId = config.workerId ?? crypto.randomUUID();
    this.concurrency = Math.max(1, Math.floor(config.concurrency ?? 10));
    const poll =
      config.pollWorkflowStarts === false ? undefined : (config.pollWorkflowStarts ?? {});
    this.claimHeartbeatMs = poll?.claimHeartbeatMs ?? 30_000;
    this.claimHeartbeatConfigured = poll?.claimHeartbeatMs !== undefined;
    this.lockedRetryDelayMs = config.lockedRetryDelayMs ?? 5_000;
    this.hosted = workflowClosure(config.workflows);
    rejectQueueLimits(this.hosted);
    this.byNameAndVersion = buildVersionIndex(this.hosted);
    this.primary = new Map(config.workflows.map((w) => [w.name, w]));
    this.startedAt = this.clock.now().toISOString();
    this.runner = createWorkflowRunner({
      storage: config.client.storage,
      executorId: this.workerId,
      clock: this.clock,
      // Queue workers must surrender capacity after a lease loss even when a
      // user promise ignores abort. The old holder's writes remain fenced;
      // external effects retain the documented at-least-once ambiguity.
      lock: {
        ...workerLockOptions(config.lock),
        detachOnLockLoss: true,
        onDetach: ({ workflowId, work }) => this.trackDetached({ workflowId, work }),
      },
      defaultStepTimeoutMs:
        config.defaultStepTimeoutMs === undefined
          ? DEFAULT_WORKER_STEP_TIMEOUT_MS
          : config.defaultStepTimeoutMs,
    });

    this.presence = new PollLoop({
      name: `zorya-worker ${this.workerId} presence`,
      intervalMs: config.heartbeatIntervalMs ?? 10_000,
      // Spread a fleet's ticks so a restart's workers don't beat in step.
      jitter: DEFAULT_POLL_JITTER,
      clock: this.clock,
      maxBackoffMs: MAX_ERROR_BACKOFF_MS,
      tick: () => this.refreshPresence(),
      onError: (error, info) => {
        if (info.consecutiveFailures === 1 || !isNetworkError(error)) {
          this.report({ phase: "advertise", error });
        }
      },
    });
    const controlSocket = config.controlSocket ?? true;
    // With the control socket, the slow cadence applies only while it is
    // open (wake-ups arrive); until it opens, and whenever it drops, the
    // worker polls at the short cadence.
    this.pollOpenMs =
      poll?.intervalMs ??
      (controlSocket ? DEFAULT_POLL_INTERVAL_MS : DEFAULT_POLL_INTERVAL_WITHOUT_WAKEUPS_MS);
    this.pollIntervalConfigured = poll?.intervalMs !== undefined;
    this.pollFallbackMs = controlSocket
      ? Math.min(
          this.pollOpenMs,
          poll?.disconnectedIntervalMs ?? DEFAULT_POLL_INTERVAL_WITHOUT_WAKEUPS_MS,
        )
      : this.pollOpenMs;
    if (poll) {
      this.claims = new PollLoop({
        name: `zorya-worker ${this.workerId} claims`,
        intervalMs: this.pollFallbackMs,
        jitter: poll.jitter ?? DEFAULT_POLL_JITTER,
        clock: this.clock,
        maxBackoffMs: MAX_ERROR_BACKOFF_MS,
        tick: () => this.claimTick(),
        onError: (error, info) => {
          // The server is down: re-advertise as soon as it is back, since
          // a restarted server with in-memory stores forgot this worker.
          if (isNetworkError(error)) this.advertised = false;
          if (info.consecutiveFailures === 1 || !isNetworkError(error)) {
            this.report({ phase: "claim", error });
          }
        },
      });
    }

    if (controlSocket) {
      const csCfg = typeof controlSocket === "object" ? controlSocket : {};
      this.control = new WorkerControlSocket({
        url: this.client.url,
        workerId: this.workerId,
        capabilities: this.config.capabilities,
        claimsStarts: this.claims !== undefined,
        freeSlots: () => Math.max(0, this.freeSlots()),
        apiKey: this.client.apiKey,
        reconnectDelayMs: csCfg.reconnectDelayMs,
        maxReconnectDelayMs: csCfg.maxReconnectDelayMs,
        ...(csCfg.WebSocketImpl !== undefined && { WebSocketImpl: csCfg.WebSocketImpl }),
        clock: this.clock,
        onConnectionChange: (state) => this.onControlState(state),
        onPollInterval: (intervalMs) => this.onPollAdvice(intervalMs),
      });
      this.control.onWork(() => this.onWorkAvailable({ counted: true }));
      this.bindControlCommands(this.control);
    }
  }

  /**
   * Register a live event stream for a workflow this worker is hosting.
   * Returns the cleanup that unregisters it.
   */
  registerStream(
    workflowId: string,
    subscribe: (observer: (event: unknown) => void) => () => void,
  ): () => void {
    this.streams.set(workflowId, subscribe);
    return () => {
      if (this.streams.get(workflowId) === subscribe) this.streams.delete(workflowId);
    };
  }

  /**
   * The event bus of an agent run this worker is driving: pass it to the
   * hosted `agentAction` as `busFor`, so every run it drives, a resumed
   * one included, streams on its own:
   *
   * ```ts
   * const worker: ZoryaWorker = new ZoryaWorker({
   *   client,
   *   workflows: [agentAction({ ...research, busFor: (id) => worker.agentBus(id) })],
   * });
   * ```
   *
   * The first call for a run creates its bus and registers it as the run's
   * live stream (`/api/runs/:id/agent-stream`). Its non-transient events
   * are also appended to the run's `AGENT_EVENTS_STREAM`, so a viewer that
   * joins late, or watches through another instance, or after another
   * worker took the run over, is replayed what it missed. The bus is
   * dropped when this drive of the run ends. `undefined` for a run this
   * worker is not driving.
   */
  agentBus(workflowId: string): SessionEventBus | undefined {
    const existing = this.agentRuns.get(workflowId);
    if (existing) return existing.log.bus;
    if (!this.activeRuns.has(workflowId)) return undefined;
    const log = new AgentRunLog({
      workflowId,
      storage: this.client.storage,
      clock: this.clock,
      onError: (error) => this.report({ phase: "agent-events", workflowId, error }),
    });
    const unregister = this.registerStream(workflowId, (observer) => log.subscribe(observer));
    this.agentRuns.set(workflowId, { log, unregister });
    return log.bus;
  }

  /**
   * Start advertising and claiming. Returns at once: a server that is not
   * up yet is retried in the background (`ready()` resolves once the
   * worker has registered and advertised).
   */
  start(): void {
    if (this.started) return;
    this.started = true;
    this.stopping = false;
    this.incarnation = crypto.randomUUID();
    this.controlFailureReported = false;
    this.control?.start();
    void this.presence.start();
    void this.claims?.start();
  }

  /** Resolves once the worker has registered and advertised at least once since `start()`. */
  ready(): Promise<void> {
    if (this.advertised) return Promise.resolve();
    return new Promise<void>((resolve) => this.readyWaiters.push(resolve));
  }

  /** Runs being driven right now: claimed ones and those started with `run`. */
  get activeCount(): number {
    return this.inFlight.size + this.localRuns.size;
  }

  /** Claim-path counters since construction. */
  get stats(): ZoryaWorkerStats {
    return {
      ...this.counters,
      controlSocketOpen: this.controlOpen,
      detachedRunning: this.detached.size,
    };
  }

  /**
   * Stop claiming, wait for the runs in flight, deregister and unadvertise.
   * The worker withdraws its advertisements first. With `timeoutMs`, runs
   * still going at the one overall deadline are abandoned: their fenced
   * run locks and starts are released for another worker. A step already
   * running may still finish its external side effect, but its late state
   * write is rejected after the handover.
   *
   * Runs get the budget less a handover share (`STOP_HANDOVER_SHARE`, at
   * most `MAX_STOP_HANDOVER_MS`); the releases and the deregistration use
   * the rest, so a host that exits as soon as `stop` returns does not cut
   * them off, and runs are not left to wait out their lock lease.
   */
  async stop(params: { timeoutMs?: number } = {}): Promise<void> {
    if (!this.started) return;
    const now = this.clock.currentTimeMs();
    const budgetMs = params.timeoutMs === undefined ? undefined : Math.max(0, params.timeoutMs);
    const deadlineAt = budgetMs === undefined ? undefined : now + budgetMs;
    const runsDeadlineAt =
      budgetMs === undefined
        ? undefined
        : now +
          budgetMs -
          Math.min(MAX_STOP_HANDOVER_MS, Math.floor(budgetMs * STOP_HANDOVER_SHARE));
    this.started = false;
    this.stopping = true;
    const waiting = this.slotWaiters;
    this.slotWaiters = [];
    for (const waiter of waiting) waiter.refuse(new ZoryaWorkerStoppingError());
    this.releaseWakeTimer?.handle.clear();
    this.releaseWakeTimer = undefined;
    this.releaseWakeups = [];

    // Withdraw before waiting for user code: no new trigger or wake-up
    // should target a worker that has begun draining. These calls start now
    // but share the same overall deadline as every other shutdown phase.
    //
    // A presence refresh already sent re-registers the worker as active and
    // re-advertises it when it lands, so with one in flight the writes that
    // end the worker's life go after it; otherwise it would undo them. No
    // new refresh starts once stopping, so there is at most this one.
    const refreshing = this.presenceRefresh?.catch(() => {});
    const afterRefresh = (write: () => Promise<void>): Promise<void> =>
      refreshing ? refreshing.then(write) : write();
    const drainTask = afterRefresh(() => this.client.workerRegistry.drain(this.workerId)).catch(
      (error: unknown) => {
        this.report({ phase: "stop", error });
      },
    );
    const presenceStopTask = this.presence.stop();
    const unadvertiseTask = afterRefresh(() => this.client.unadvertise(this.workerId)).catch(
      (error: unknown) => {
        this.report({ phase: "stop", error });
      },
    );
    this.advertised = false;
    const claimStopTask = this.claims?.stop() ?? Promise.resolve();
    const controlStopTask = this.control?.stop() ?? Promise.resolve();
    this.controlOpen = false;
    this.claims?.setIntervalMs(this.pollFallbackMs);

    await this.waitUntil({ promises: [claimStopTask], deadlineAt: runsDeadlineAt });

    const running = [
      ...[...this.inFlight.values()].map((r) => r.done),
      ...[...this.localRuns.values()].map((r) => r.done),
    ];
    if (running.length > 0) {
      const finished = await this.waitUntil({ promises: running, deadlineAt: runsDeadlineAt });
      if (!finished) {
        // A run started with `run` has no start to release: aborted, the
        // runner releases its lock, and Zorya's recovery queues it for a
        // worker that hosts it.
        for (const run of this.localRuns.values()) run.abort.abort(new ZoryaWorkerStoppingError());
        for (const run of this.inFlight.values()) run.abort.abort(new ZoryaWorkerStoppingError());
        // Mark the starts released synchronously before the first await.
        // The runner's abort releases its run lock under the fence; neither
        // operation is allowed to extend the caller's one shutdown budget.
        const releases = [...this.inFlight.values()].map((run) =>
          this.releaseNow(run).catch((error: unknown) => {
            this.report({ phase: "stop", workflowId: run.claim.workflowId, error });
          }),
        );
        // An aborted local run settles once its runner released the lock.
        const abandoned = [...this.localRuns.values()].map((run) => run.done);
        await this.waitUntil({ promises: [...releases, ...abandoned], deadlineAt });
      }
    }

    // After a deferred drain lands too: a drain that arrived later would
    // turn the retired row back into a draining one.
    const deregister = () => this.client.workerRegistry.deregister(this.workerId);
    const deregisterTask = (refreshing ? drainTask.then(deregister) : deregister()).catch(
      (error: unknown) => {
        this.report({ phase: "stop", error });
      },
    );
    await this.waitUntil({
      promises: [
        drainTask,
        presenceStopTask,
        unadvertiseTask,
        claimStopTask,
        controlStopTask,
        deregisterTask,
      ],
      deadlineAt,
    });
  }

  /**
   * Run one workflow instance in this process, starting now rather than
   * through the start queue. The run holds one of the worker's
   * `concurrency` slots (waiting for one when all are busy), shows on the
   * Workers page, and `stop` waits for it and abandons it at the deadline
   * like a claimed run.
   *
   * The workflow must be one the worker hosts (by name and version; a
   * definition object built per call, such as an agent task's with its
   * own event bus, may be passed as long as the hosted one matches): after
   * a crash, or when the run suspends, Zorya queues it for a worker that
   * advertises it. The run id defaults to `<name>-<uuid>`.
   *
   * Zorya creates the run (the worker-plane start route) once the slot is
   * held, with this worker as its actor: the security policy may refuse
   * it, and the call then throws before anything runs. A run id that
   * already exists drives that run.
   */
  async run(params: {
    workflow: string | Workflow<unknown, unknown>;
    workflowId?: string;
    input?: unknown;
    namespace?: string;
    /** Provenance on the run: `"api"` (default), or `"agent"` for an agent task. */
    runSource?: "api" | "agent";
  }): Promise<unknown> {
    const def = this.hostedDefinition(params.workflow);
    const workflowId = params.workflowId ?? `${def.name}-${crypto.randomUUID()}`;
    if (this.localRuns.has(workflowId)) {
      throw new Error(`run "${workflowId}" is already running on this worker`);
    }
    const abort = new AbortController();
    let finished!: () => void;
    const local: LocalRun = { abort, done: new Promise<void>((r) => (finished = r)) };
    await this.acquireSlot({ workflowId, local });
    try {
      await this.client.startWorkerRun({
        workerId: this.workerId,
        workflowName: def.name,
        workflowId,
        ...(def.version !== undefined && { version: def.version }),
        ...(params.input !== undefined && { input: params.input }),
        ...(params.namespace !== undefined && { namespace: params.namespace }),
        ...(params.runSource !== undefined && { runSource: params.runSource }),
      });
      return await this.tracked({
        workflowId,
        workflowName: def.name,
        run: () =>
          // Zorya stored the input on the run; the runner reads it under
          // the lock, as for a claimed start.
          this.runner.run({
            workflow: def,
            workflowId,
            input: undefined,
            useStoredInput: true,
            signal: abort.signal,
          }),
      });
    } finally {
      this.localRuns.delete(workflowId);
      finished();
      this.slotFreed();
    }
  }

  /**
   * The definition `run` drives: a hosted one by name (the primary), or
   * the given object when the worker hosts its name and version. Anything
   * else is refused: no worker would resume it.
   */
  private hostedDefinition(
    workflow: string | Workflow<unknown, unknown>,
  ): Workflow<unknown, unknown> {
    if (typeof workflow === "string") {
      const def = this.primary.get(workflow);
      if (!def) throw new Error(`Unknown workflow "${workflow}": the worker does not host it`);
      return def;
    }
    if (!this.byNameAndVersion.get(workflow.name)?.has(workflow.version ?? VERSIONLESS)) {
      throw new Error(
        `the worker does not host workflow "${workflow.name}"` +
          (workflow.version !== undefined ? ` version "${workflow.version}"` : "") +
          `: add it to \`workflows\` so a worker can resume the run after a crash or a suspension`,
      );
    }
    return workflow;
  }

  /** Slots neither a claimed run nor a `run` call holds. */
  private freeSlots(): number {
    return this.concurrency - this.inFlight.size - this.localRuns.size;
  }

  /**
   * Take a slot for a `run` call, registering it, or wait for one: `run`
   * calls are served oldest first and ahead of claims. Refused once the
   * worker is stopping.
   */
  private acquireSlot(params: { workflowId: string; local: LocalRun }): Promise<void> {
    if (this.stopping) return Promise.reject(new ZoryaWorkerStoppingError());
    const take = () => this.localRuns.set(params.workflowId, params.local);
    if (this.slotWaiters.length === 0 && this.freeSlots() > 0) {
      take();
      return Promise.resolve();
    }
    return new Promise<void>((resolve, reject) => {
      this.slotWaiters.push({
        grant: () => {
          take();
          resolve();
        },
        refuse: reject,
      });
    });
  }

  /** A slot was freed: hand it to a waiting `run` call, else claim now. */
  private slotFreed(): void {
    while (this.slotWaiters.length > 0 && this.freeSlots() > 0) this.slotWaiters.shift()!.grant();
    // Claim again now instead of after the idle wait.
    if (this.freeSlots() > 0) this.claims?.wake();
  }

  // -------------------------------------------------------------------------
  // Presence: register + advertise, retried until it works, then periodic.
  // -------------------------------------------------------------------------

  private async refreshPresence(): Promise<void> {
    const refresh = this.sendPresence();
    this.presenceRefresh = refresh;
    try {
      await refresh;
    } finally {
      if (this.presenceRefresh === refresh) this.presenceRefresh = undefined;
    }
  }

  /**
   * Register and advertise in full on start-up and whenever the server
   * lost the worker (declared it dead, expired its advertisement, or
   * restarted); otherwise touch both in place, a primary-key update
   * each. A stopping worker sends nothing: each would mark it active
   * again (see `stop`).
   */
  private async sendPresence(): Promise<void> {
    if (this.stopping) return;
    if (this.advertised) {
      const { registered, advertised } = await this.client.touchPresence(this.workerId);
      if (registered && advertised) return;
    }
    if (this.stopping) return;
    await this.client.workerRegistry.register({
      workerId: this.workerId,
      capabilities: this.config.capabilities ?? [],
      concurrency: this.concurrency,
      metadata: this.buildMetadata(),
      incarnation: this.incarnation,
    });
    if (this.stopping) return;
    await this.client.advertise({
      workerId: this.workerId,
      workflows: this.hosted,
      ...(this.config.sampleInput !== undefined && { sampleInput: this.config.sampleInput }),
    });
    if (!this.advertised) {
      this.advertised = true;
      const waiters = this.readyWaiters;
      this.readyWaiters = [];
      for (const wake of waiters) wake();
      this.claims?.wake();
    }
  }

  // -------------------------------------------------------------------------
  // Claims
  // -------------------------------------------------------------------------

  private async claimTick(): Promise<"again" | "idle"> {
    if (this.stopping) return "idle";
    if (!this.advertised) {
      // Re-advertise first (start-up, or the server came back).
      this.presence.wake();
      return "idle";
    }
    // Claim as many as there are free slots (the protocol caps one claim
    // at 100); a full batch claims again at once, so a backlog drains at
    // the worker's concurrency, not one batch per poll.
    const free = this.freeSlots();
    if (free <= 0) return "idle";
    const limit = Math.min(free, 100);
    this.counters.claimCalls++;
    const claimId = (this.pendingClaimId ??= crypto.randomUUID());
    const claims = await this.client.claimWorkflowStarts({
      workflowSpecs: this.workflowSpecs(),
      workerId: this.workerId,
      limit,
      claimId,
    });
    // Answered: the next call claims afresh.
    this.pendingClaimId = undefined;
    if (claims.reclaimAfterMs !== undefined) this.agreeClaimHeartbeat(claims.reclaimAfterMs);
    this.counters.claimed += claims.length;
    if (this.stopping) {
      await Promise.all(
        claims.map((claim) =>
          this.client
            .releaseWorkflowStart({ id: claim.id, claimToken: claim.claimToken, delayMs: 0 })
            .catch((error: unknown) => {
              this.report({ phase: "settle", workflowId: claim.workflowId, error });
            }),
        ),
      );
      return "idle";
    }
    for (const claim of claims) this.launch(claim);
    // The server routes wake-ups to workers with room.
    this.control?.reportFreeSlots(Math.max(0, this.freeSlots()));
    return claims.length === limit ? "again" : "idle";
  }

  /**
   * Hold the claim heartbeat at a third of the server's reclaim window at
   * most, so a claim stays alive through a missed beat or two. An explicit
   * `claimHeartbeatMs` above that is reported once and lowered.
   */
  private agreeClaimHeartbeat(reclaimAfterMs: number): void {
    if (this.reclaimAfterMs === reclaimAfterMs || !(reclaimAfterMs > 0)) return;
    this.reclaimAfterMs = reclaimAfterMs;
    const ceiling = Math.max(1, Math.floor(reclaimAfterMs / 3));
    if (this.claimHeartbeatMs <= ceiling) return;
    if (this.claimHeartbeatConfigured) {
      this.report({
        phase: "heartbeat",
        error: new Error(
          `claimHeartbeatMs ${this.claimHeartbeatMs} is too close to the server's reclaim window ` +
            `(${reclaimAfterMs} ms): using ${ceiling} ms`,
        ),
      });
    }
    this.claimHeartbeatMs = ceiling;
  }

  /**
   * Zorya queued work this worker can run (or the control socket just
   * connected): claim now instead of at the next poll. With every slot
   * busy the notice is ignored — the slot that frees claims anyway.
   */
  private onWorkAvailable(params: { counted: boolean }): void {
    if (params.counted) this.counters.wakeups++;
    if (!this.started || this.stopping || !this.claims) return;
    if (this.freeSlots() <= 0) {
      if (params.counted) this.counters.wakeupsIgnored++;
      return;
    }
    this.claims.wake();
  }

  /**
   * The control socket opened, dropped, or failed to connect. While it is
   * not open no wake-up can arrive, so the claim loop polls at the short
   * cadence; a failure is reported once per outage (a refused upgrade, a
   * proxy without WebSocket support and an auth mismatch all look alike).
   */
  /**
   * The connected server's wake-ups reach every worker, so its idle polls
   * only cover a lost message: poll at the cadence it names (bounded),
   * unless `pollWorkflowStarts.intervalMs` was set.
   */
  private onPollAdvice(intervalMs: number): void {
    if (this.pollIntervalConfigured || !this.controlOpen) return;
    this.pollAdvisedMs = Math.min(
      MAX_ADVISED_POLL_INTERVAL_MS,
      Math.max(this.pollFallbackMs, Math.floor(intervalMs)),
    );
    this.claims?.setIntervalMs(this.pollAdvisedMs);
  }

  private onControlState(state: "open" | "closed" | "reconnecting"): void {
    if (state === "open") {
      this.controlOpen = true;
      this.controlFailureReported = false;
      this.claims?.setIntervalMs(this.pollOpenMs);
      // Wake-ups sent while the socket was down are lost: claim now.
      this.onWorkAvailable({ counted: false });
      return;
    }
    const wasOpen = this.controlOpen;
    this.controlOpen = false;
    // The cadence held for that connection: the next server says its own.
    this.pollAdvisedMs = undefined;
    // Streams belong to the connection that asked for them: the server the
    // socket reaches next (maybe another instance) asks again for what it
    // still wants, under its own ids.
    for (const unsubscribe of this.activeStreams.values()) unsubscribe();
    this.activeStreams.clear();
    this.claims?.setIntervalMs(this.pollFallbackMs);
    if (state === "reconnecting") this.counters.controlSocketFailures++;
    if (wasOpen) this.onWorkAvailable({ counted: false });
    if (!this.controlFailureReported && this.started && !this.stopping) {
      this.controlFailureReported = true;
      this.report({
        phase: "control",
        error: new Error(
          `control socket to ${this.client.url}/ws/worker is not connected; ` +
            `no wake-ups, polling every ${this.pollFallbackMs} ms until it reconnects`,
        ),
      });
    }
  }

  /**
   * A start released with `delayMs` is claimable again then: claim at that
   * time rather than at the next poll. One timer, for the earliest due
   * time; bounded (past the bound the poll covers it).
   */
  private wakeClaimsAfter(delayMs: number): void {
    if (!this.claims || this.stopping || delayMs <= 0) return;
    if (this.releaseWakeups.length >= MAX_RELEASE_WAKEUPS) return;
    const dueAt = this.clock.currentTimeMs() + delayMs;
    const at = this.releaseWakeups.findIndex((t) => t > dueAt);
    if (at === -1) this.releaseWakeups.push(dueAt);
    else this.releaseWakeups.splice(at, 0, dueAt);
    this.armReleaseWakeTimer();
  }

  private armReleaseWakeTimer(): void {
    const next = this.releaseWakeups[0];
    if (next === undefined || this.stopping) return;
    if (this.releaseWakeTimer && this.releaseWakeTimer.dueAt <= next) return;
    this.releaseWakeTimer?.handle.clear();
    const handle = this.clock.setTimeout(
      () => {
        this.releaseWakeTimer = undefined;
        const now = this.clock.currentTimeMs();
        let due = 0;
        while (due < this.releaseWakeups.length && this.releaseWakeups[due]! <= now) due++;
        this.releaseWakeups.splice(0, due);
        this.onWorkAvailable({ counted: false });
        this.armReleaseWakeTimer();
      },
      Math.max(0, next - this.clock.currentTimeMs()),
    );
    this.releaseWakeTimer = { handle, dueAt: next };
  }

  private launch(claim: WorkflowStartClaim): void {
    const abort = new AbortController();
    const entry: InFlightRun = {
      claim,
      abort,
      settled: false,
      done: Promise.resolve(),
    };
    (entry as { done: Promise<void> }).done = this.drive(entry).finally(() => {
      this.inFlight.delete(claim.id);
      this.slotFreed();
    });
    this.inFlight.set(claim.id, entry);
  }

  /** Drive one claimed run, then complete or release its start. */
  private async drive(entry: InFlightRun): Promise<void> {
    const { claim, abort } = entry;
    const ref = { id: claim.id, claimToken: claim.claimToken };
    const def = this.resolveWorkflow({ name: claim.workflowName, version: claim.version });
    if (!def) {
      // The claim filter should never hand out a start this worker can't
      // run; give it back for a worker that can.
      this.report({
        phase: "run",
        workflowId: claim.workflowId,
        error: new Error(
          `no hosted definition for "${claim.workflowName}"` +
            (claim.version !== undefined ? ` version "${claim.version}"` : ""),
        ),
      });
      await this.settle({
        entry,
        action: "release",
        delayMs: this.lockedRetryDelayMs,
        error: `no hosted definition for "${claim.workflowName}"${
          claim.version !== undefined ? ` version "${claim.version}"` : ""
        }`,
      });
      return;
    }

    const heartbeat = this.clock.setInterval(() => {
      void this.client.heartbeatWorkflowStart(ref).then(
        (current) => {
          if (current || abort.signal.aborted) return;
          entry.settled = true;
          abort.abort(new StartClaimLostError(claim.workflowId));
        },
        (error: unknown) =>
          this.report({ phase: "heartbeat", workflowId: claim.workflowId, error }),
      );
    }, this.claimHeartbeatMs);

    let outcome: { error: unknown } | undefined;
    try {
      await this.tracked({
        workflowId: claim.workflowId,
        workflowName: claim.workflowName,
        run: () =>
          // The start carries no input: Zorya created the run with it, and
          // the runner reads it with the run's state under the lock.
          this.runner.run({
            workflow: def,
            workflowId: claim.workflowId,
            input: undefined,
            useStoredInput: true,
            signal: abort.signal,
          }),
      });
    } catch (error) {
      outcome = { error };
    } finally {
      heartbeat.clear();
    }
    if (entry.settled) return; // claim lost: the new claimant owns the start

    // The run returned its result: it completed, nothing to read back.
    if (!outcome) {
      await this.settle({ entry, action: "complete" });
      return;
    }
    // The run is gone (deleted while queued): nothing to drive; drop the start.
    if ((outcome.error as { _tag?: string } | undefined)?._tag === "WorkflowRunNotFoundError") {
      this.report({ phase: "run", workflowId: claim.workflowId, error: outcome.error });
      await this.settle({ entry, action: "complete" });
      return;
    }
    const rest = await this.loadRest({ workflowId: claim.workflowId, error: outcome.error });
    if (rest !== undefined && runIsAtRest(rest.status)) {
      // Suspended on a sleep due soon (by this worker's clock): keep the
      // start, claimable at the wake time. Zorya's scan, on its own clock,
      // may already find the sleep due; completing would have it enqueue
      // the run again and again until this worker's clock agrees.
      const dueInMs =
        rest.status === "suspended" && rest.nextWakeAt !== undefined
          ? rest.nextWakeAt - this.clock.currentTimeMs()
          : undefined;
      if (dueInMs !== undefined && dueInMs > 0 && dueInMs <= HOLD_SUSPENDED_START_MS) {
        const delayMs = Math.ceil(dueInMs);
        if (await this.settle({ entry, action: "release", delayMs })) this.wakeClaimsAfter(delayMs);
        return;
      }
      await this.settle({ entry, action: "complete" });
      return;
    }
    // The run stopped short: its lock is held elsewhere, the lock was lost,
    // a checkpoint failed, or this worker abandoned it. Give the start back.
    const tag = (outcome.error as { _tag?: string } | undefined)?._tag;
    if (tag !== "WorkflowLockError" && tag !== "WorkflowLockLostError") {
      this.report({ phase: "run", workflowId: claim.workflowId, error: outcome.error });
    }
    const delayMs =
      tag === "WorkflowLockError" ? this.lockedRetryDelayMs : this.stopping ? 0 : 1_000;
    // A failed attempt counts against the start (it backs off, and is
    // parked after too many): an error, or a step that outlived maxHoldMs.
    // A busy or lost lock, or a stopping worker, says nothing about it.
    const cause = (outcome.error as { cause?: { _tag?: string } } | undefined)?.cause;
    const heldTooLong = cause?._tag === "WorkflowMaxHoldExceededError";
    const failed =
      !this.stopping &&
      tag !== "WorkflowLockError" &&
      (tag !== "WorkflowLockLostError" || heldTooLong);
    const released = await this.settle({
      entry,
      action: "release",
      delayMs,
      ...(failed && { error: runFailureText(heldTooLong ? cause : outcome.error) }),
    });
    // The queue backs a failed start off on its own curve: no early claim
    // here, which would also hand this worker its own failed start first.
    if (released && !failed) this.wakeClaimsAfter(delayMs);
  }

  /**
   * The run's status and, when it is parked on sleeps only, the earliest
   * wake time, retried with backoff; undefined when it can't be read. Reads
   * the status alone unless the run is suspended on something other than a
   * signal: only then are its steps (and their results) loaded, for the
   * sleeps' wake times.
   */
  private async loadRest(params: {
    workflowId: string;
    error: unknown;
  }): Promise<{ status: string; nextWakeAt?: number } | undefined> {
    const { workflowId } = params;
    const suspension = params.error as { _tag?: string; reason?: string } | undefined;
    const onSignal =
      suspension?._tag === "WorkflowSuspendedError" && suspension.reason === "signal";
    for (let attempt = 0; attempt < SETTLE_RETRIES; attempt++) {
      try {
        const status = await this.client.storage.loadWorkflowStatus(workflowId);
        if (!status) return undefined;
        if (status.status !== "suspended" || onSignal) return { status: status.status };
        const state = await this.client.storage.loadWorkflow(workflowId);
        if (!state) return undefined;
        // Only a run parked on sleeps alone: a signal can arrive any time.
        const steps = Object.values(state.steps);
        let nextWakeAt: number | undefined;
        if (!steps.some((step) => step.status === "waiting_for_signal")) {
          for (const step of steps) {
            const at = step.status === "sleeping" ? step.wakeAt : undefined;
            if (at && (nextWakeAt === undefined || at.getTime() < nextWakeAt)) {
              nextWakeAt = at.getTime();
            }
          }
        }
        return { status: state.status, ...(nextWakeAt !== undefined && { nextWakeAt }) };
      } catch (error) {
        if (attempt === SETTLE_RETRIES - 1) {
          this.report({ phase: "settle", workflowId, error });
          return undefined;
        }
        await this.sleep(250 * 2 ** attempt);
      }
    }
    return undefined;
  }

  /**
   * Complete or release the start, retried with backoff. A start that still
   * can't be settled is left to the server: its claim goes stale, and the
   * start is claimed again.
   */
  private async settle(params: {
    entry: InFlightRun;
    action: "complete" | "release";
    delayMs?: number;
    error?: string;
  }): Promise<boolean> {
    const { entry, action } = params;
    const ref = { id: entry.claim.id, claimToken: entry.claim.claimToken };
    for (let attempt = 0; attempt < SETTLE_RETRIES && !entry.settled; attempt++) {
      try {
        const current =
          action === "complete"
            ? await this.client.completeWorkflowStart(ref)
            : await this.client.releaseWorkflowStart({
                ...ref,
                ...(params.delayMs !== undefined && { delayMs: params.delayMs }),
                ...(params.error !== undefined && { error: params.error }),
              });
        entry.settled = true;
        return current;
      } catch (error) {
        if (attempt === SETTLE_RETRIES - 1) {
          this.report({ phase: "settle", workflowId: entry.claim.workflowId, error });
          return false;
        }
        await this.sleep(250 * 2 ** attempt);
      }
    }
    return false;
  }

  /** Release a run's start at once (stop timeout); the run unwinds on its own. */
  private async releaseNow(entry: InFlightRun): Promise<void> {
    if (entry.settled) return;
    entry.settled = true;
    await this.client.releaseWorkflowStart({
      id: entry.claim.id,
      claimToken: entry.claim.claimToken,
      delayMs: 0,
    });
  }

  // -------------------------------------------------------------------------
  // Definitions and versions
  // -------------------------------------------------------------------------

  /**
   * The (name, versions) the claim filter routes by. A workflow hosted
   * without an explicit version serves any version (`versions: []`).
   */
  private workflowSpecs(): Array<{ name: string; versions: readonly string[] }> {
    const out: Array<{ name: string; versions: readonly string[] }> = [];
    for (const [name, byVersion] of this.byNameAndVersion) {
      const explicit: string[] = [];
      let hasVersionless = false;
      for (const key of byVersion.keys()) {
        if (key === VERSIONLESS) hasVersionless = true;
        else explicit.push(key);
      }
      out.push({ name, versions: hasVersionless ? [] : explicit });
    }
    return out;
  }

  /**
   * The definition for a run of `name` at `version`: exactly that version,
   * else a versionless definition; a run without a version gets the
   * primary definition. Never a definition picked by step name.
   */
  private resolveWorkflow(params: {
    name: string;
    version: string | undefined;
  }): Workflow<unknown, unknown> | undefined {
    const byVersion = this.byNameAndVersion.get(params.name);
    if (!byVersion) return undefined;
    if (params.version !== undefined) {
      return byVersion.get(params.version) ?? byVersion.get(VERSIONLESS);
    }
    return (
      this.primary.get(params.name) ?? byVersion.get(VERSIONLESS) ?? [...byVersion.values()][0]
    );
  }

  // -------------------------------------------------------------------------
  // Helpers
  // -------------------------------------------------------------------------

  /** Run `run`, tracking it on the Workers page and in the outcome counters. */
  private async tracked<T>(params: {
    workflowId: string;
    workflowName: string;
    run: () => Promise<T>;
  }): Promise<T> {
    const startedAt = this.clock.currentTimeMs();
    this.activeRuns.set(params.workflowId, { workflowName: params.workflowName, startedAt });
    try {
      const result = await params.run();
      this.completedCount += 1;
      this.recordRecent({ ...params, status: "completed", startedAt });
      return result;
    } catch (err) {
      const tag = (err as { _tag?: string } | undefined)?._tag;
      // A suspension, a lock held elsewhere or an abandoned run is not a failure.
      if (
        tag !== "WorkflowSuspendedError" &&
        tag !== "WorkflowLockError" &&
        tag !== "WorkflowLockLostError" &&
        tag !== "WorkflowRunNotFoundError"
      ) {
        this.failedCount += 1;
        this.recordRecent({ ...params, status: "failed", startedAt });
      }
      throw err;
    } finally {
      this.activeRuns.delete(params.workflowId);
      const agentRun = this.agentRuns.get(params.workflowId);
      if (agentRun) {
        this.agentRuns.delete(params.workflowId);
        agentRun.unregister();
        await agentRun.log.close();
      }
    }
  }

  private recordRecent(params: {
    workflowId: string;
    workflowName: string;
    status: "completed" | "failed";
    startedAt: number;
  }): void {
    this.recentRuns.unshift({
      workflowId: params.workflowId,
      workflowName: params.workflowName,
      status: params.status,
      durationMs: this.clock.currentTimeMs() - params.startedAt,
      at: this.clock.now().toISOString(),
    });
    if (this.recentRuns.length > this.RECENT_RUNS_CAP) {
      this.recentRuns.length = this.RECENT_RUNS_CAP;
    }
  }

  private sleep(ms: number): Promise<void> {
    return new Promise<void>((resolve) => this.clock.setTimeout(resolve, ms));
  }

  /** Wait for all promises within one absolute shutdown deadline. */
  private async waitUntil(params: {
    promises: Promise<void>[];
    deadlineAt: number | undefined;
  }): Promise<boolean> {
    if (params.deadlineAt === undefined) {
      await Promise.all(params.promises);
      return true;
    }
    const remainingMs = params.deadlineAt - this.clock.currentTimeMs();
    if (remainingMs <= 0) return false;
    let timer: { clear(): void } | undefined;
    const timeout = new Promise<false>((resolve) => {
      timer = this.clock.setTimeout(() => resolve(false), remainingMs);
    });
    const finished = Promise.all(params.promises).then(() => true as const);
    const result = await Promise.race([finished, timeout]);
    timer?.clear();
    return result;
  }

  private report(event: ZoryaWorkerErrorEvent): void {
    try {
      if (this.config.onError) this.config.onError(event);
      else defaultOnError({ workerId: this.workerId, event });
    } catch {
      // A throwing error hook must not take a loop down.
    }
  }

  /**
   * The metadata record sent on register: auto-detected runtime info plus
   * live activity, overridden by user-supplied metadata on key collisions.
   */
  /** Count a run detached on lock loss and watch its user code until it settles. */
  private trackDetached(params: { workflowId: string; work: Promise<unknown> }): void {
    const { workflowId, work } = params;
    this.counters.detachedRuns++;
    this.detached.set(workflowId, work);
    const done = () => {
      if (this.detached.get(workflowId) === work) this.detached.delete(workflowId);
    };
    work.then(done, done);
  }

  private buildMetadata(): Record<string, unknown> {
    const cfg = this.config;
    const auto: Record<string, unknown> = {
      workflowNames: [...new Set(this.hosted.map((w) => w.name))],
      workflowVersions: [
        ...new Set(this.hosted.map((w) => w.version).filter((v): v is string => !!v)),
      ],
      capabilities: cfg.capabilities ?? [],
      concurrency: this.concurrency,
      startedAt: this.startedAt,
      runtime: detectRuntime(),
      activeRuns: [...this.activeRuns.entries()].map(([id, rec]) => ({
        workflowId: id,
        workflowName: rec.workflowName,
        startedAt: new Date(rec.startedAt).toISOString(),
      })),
      activeCount: this.activeRuns.size,
      // User code still running for runs handed back on lock loss.
      detachedRuns: [...this.detached.keys()],
      detachedCount: this.detached.size,
      completedCount: this.completedCount,
      failedCount: this.failedCount,
      recentRuns: [...this.recentRuns],
    };
    if (typeof process !== "undefined" && typeof process.pid === "number") {
      auto.pid = process.pid;
    }
    const hostname = tryGetHostname();
    if (hostname) auto.hostname = hostname;
    if (cfg.version) auto.version = cfg.version;
    if (cfg.labels && Object.keys(cfg.labels).length > 0) auto.labels = cfg.labels;
    if (cfg.namespaces && cfg.namespaces.length > 0) auto.namespaces = [...cfg.namespaces];
    return { ...auto, ...cfg.metadata };
  }

  private bindControlCommands(control: WorkerControlSocket): void {
    // Agent streams: the server's AgentStreamHub broadcasts these when a
    // dashboard SSE client subscribes / unsubscribes. Workers that aren't
    // hosting the workflow answer `{ hosted: false }`.
    control.onCommand("agent-stream-start", (args) => {
      const { streamId, workflowId } = args as { streamId: string; workflowId: string };
      const subscribe = this.streams.get(workflowId);
      if (!subscribe) return { hosted: false };
      this.activeStreams.get(streamId)?.();
      const unsub = subscribe((event) => {
        this.control?.sendFrame(streamId, event);
      });
      this.activeStreams.set(streamId, unsub);
      return { hosted: true };
    });
    control.onCommand("agent-stream-stop", (args) => {
      const { streamId } = args as { streamId: string };
      const unsub = this.activeStreams.get(streamId);
      if (unsub) {
        unsub();
        this.activeStreams.delete(streamId);
      }
      return { ok: true };
    });
    // Query handlers registered by a run this worker drives
    // (`ctx.setQueryHandler`). `{ hosted: false }` lets the server's
    // broadcast find the worker that drives the run; `live` and
    // `openedAtMs` let it prefer the worker holding the run now over one
    // still keeping a suspended run's handlers.
    control.onCommand("query", async (args) => {
      const {
        workflowId,
        name,
        args: queryArgs,
      } = args as { workflowId: string; name: string; args?: unknown };
      const host = describeQueryHost(workflowId);
      if (!host) return { hosted: false };
      // A handler that throws still answers as this host, so the server
      // can tell the live host's error from a stale host's answer.
      try {
        const result = await invokeQueryHandler({ workflowId, name, args: queryArgs });
        return { hosted: true, ...host, result };
      } catch (err) {
        return { hosted: true, ...host, error: err instanceof Error ? err.message : String(err) };
      }
    });
    control.onCommand("query-list", (args) => {
      const { workflowId } = args as { workflowId: string };
      const host = describeQueryHost(workflowId);
      if (!host) return { hosted: false };
      return { hosted: true, ...host, handlers: listQueryHandlers(workflowId) };
    });
  }
}

/**
 * Sentinel for workflows built without an explicit `version`. The runtime
 * doesn't substitute a default — it skips the version-mismatch check — so
 * these keep their own bucket rather than pretending to be version "1".
 */
const VERSIONLESS = Symbol("versionless");

/** `name → version → definition` over every hosted definition. */
/** Default `ZoryaWorkerConfig.defaultStepTimeoutMs`: 30 s per step attempt. */
export const DEFAULT_WORKER_STEP_TIMEOUT_MS = 30_000;

/**
 * Refuse workflows that declare `queue` limits (a concurrency cap or a
 * group, on the workflow or a step): a ZoryaWorker drives each run's steps
 * inline and enforces neither, so the limit would be silently ignored.
 */
function rejectQueueLimits(workflows: readonly Workflow<unknown, unknown>[]): void {
  const limited = (queue: { concurrencyLimit?: number; group?: unknown } | undefined) =>
    queue !== undefined && (queue.concurrencyLimit !== undefined || queue.group !== undefined);
  for (const wf of workflows) {
    const definition = wf._definition;
    const where = limited(definition.queue)
      ? "the workflow"
      : definition.steps
          .filter((step) => limited(step.queue))
          .map((step) => `step "${step.name}"`)[0];
    if (where === undefined) continue;
    throw new Error(
      `workflow "${wf.name}"${wf.version !== undefined ? ` version "${wf.version}"` : ""}: ` +
        `${where} declares a \`queue\` limit (concurrencyLimit or group), which a ZoryaWorker ` +
        `does not enforce; remove it, or run the workflow where the step queue enforces it`,
    );
  }
}

function buildVersionIndex(
  workflows: ReadonlyArray<Workflow<unknown, unknown>>,
): Map<string, Map<string | typeof VERSIONLESS, Workflow<unknown, unknown>>> {
  const out = new Map<string, Map<string | typeof VERSIONLESS, Workflow<unknown, unknown>>>();
  for (const def of workflows) {
    let inner = out.get(def.name);
    if (!inner) {
      inner = new Map();
      out.set(def.name, inner);
    }
    const key = def.version ?? VERSIONLESS;
    if (!inner.has(key)) inner.set(key, def);
  }
  return out;
}

function defaultOnError(params: { workerId: string; event: ZoryaWorkerErrorEvent }): void {
  const { workerId, event } = params;
  const where = event.workflowId ? ` (run ${event.workflowId})` : "";
  if (isNetworkError(event.error)) {
    console.warn(
      `[zorya-worker ${workerId}] ${event.phase}${where}: server unreachable, retrying — ${describeError(event.error)}`,
    );
    return;
  }
  if (event.phase === "control") {
    console.warn(`[zorya-worker ${workerId}] ${describeError(event.error)}`);
    return;
  }
  console.error(`[zorya-worker ${workerId}] ${event.phase} failed${where}:`, event.error);
}

function detectRuntime(): string {
  const bunVersion = (globalThis as { Bun?: { version?: string } }).Bun?.version;
  if (bunVersion) return `bun-${bunVersion}`;
  const nodeVersion = (globalThis as { process?: { versions?: { node?: string } } }).process
    ?.versions?.node;
  if (nodeVersion) return `node-${nodeVersion}`;
  return "unknown";
}

function tryGetHostname(): string | undefined {
  try {
    // Required lazily so browser bundles that include this module don't fail at load.
    // eslint-disable-next-line @typescript-eslint/no-require-imports
    const os = require("node:os") as { hostname?: () => string };
    return os.hostname?.();
  } catch {
    return undefined;
  }
}

/**
 * Fluent builder for a `ZoryaWorker`; start one with `ZoryaWorker.builder()`.
 * Each setter sets the `ZoryaWorkerConfig` field of the same name (see there
 * for defaults). `.workflow()` / `.workflows()` accumulate across calls.
 * `build()` checks that `client()` and at least one workflow were given.
 *
 * ```ts
 * const worker = ZoryaWorker.builder()
 *   .client(new ZoryaClient({ url, apiKey }))
 *   .workflows(orderWorkflow, paymentWorkflow)
 *   .capabilities(["payments"])
 *   .concurrency(4)
 *   .build();
 *
 * worker.start();
 * await worker.ready();
 * ```
 */
export class ZoryaWorkerBuilder {
  private config: Partial<ZoryaWorkerConfig> = {};

  /** Required. The Zorya server this worker connects to. */
  client(client: ZoryaClient): this {
    return this.set({ client });
  }

  /** Add workflow definitions this worker hosts. Accumulates across calls. */
  workflows(...workflows: ReadonlyArray<Workflow<unknown, unknown>>): this {
    return this.set({ workflows: [...(this.config.workflows ?? []), ...workflows] });
  }

  /** Add one workflow definition this worker hosts. */
  workflow(workflow: Workflow<unknown, unknown>): this {
    return this.workflows(workflow);
  }

  /** Stable worker id. Default: random UUID. */
  workerId(workerId: string): this {
    return this.set({ workerId });
  }

  /** Capability tags, recorded in the worker registry. */
  capabilities(capabilities: readonly string[]): this {
    return this.set({ capabilities });
  }

  /** Most runs driven at once. Default 10. */
  concurrency(concurrency: number): this {
    return this.set({ concurrency });
  }

  /** Registry heartbeat and re-advertise cadence (ms). Default 10_000. */
  heartbeatIntervalMs(heartbeatIntervalMs: number): this {
    return this.set({ heartbeatIntervalMs });
  }

  /** Start-queue polling, or `false` to only advertise and serve control commands. */
  pollWorkflowStarts(
    pollWorkflowStarts: NonNullable<ZoryaWorkerConfig["pollWorkflowStarts"]>,
  ): this {
    return this.set({ pollWorkflowStarts });
  }

  /** Wait before a start whose run is locked elsewhere can be claimed again (ms). */
  lockedRetryDelayMs(lockedRetryDelayMs: number): this {
    return this.set({ lockedRetryDelayMs });
  }

  /** The run lock's lease. */
  lock(lock: RunLockOptions): this {
    return this.set({ lock });
  }

  /** Default timeout for each worker-driven step attempt (default 30 s); `null` disables it. */
  defaultStepTimeoutMs(defaultStepTimeoutMs: number | null): this {
    return this.set({ defaultStepTimeoutMs });
  }

  /** Time source for every timer. Default: `SystemWallClock`. */
  clock(clock: WallClock): this {
    return this.set({ clock });
  }

  /** Sample-input lookup for dashboard trigger forms. */
  sampleInput(sampleInput: (workflowName: string) => unknown): this {
    return this.set({ sampleInput });
  }

  /** Application version, surfaced on the Workers page. */
  version(version: string): this {
    return this.set({ version });
  }

  /** Free-form labels surfaced on the Workers page. */
  labels(labels: Record<string, string>): this {
    return this.set({ labels });
  }

  /** Namespaces this worker serves (informational). */
  namespaces(namespaces: readonly string[]): this {
    return this.set({ namespaces });
  }

  /** Raw metadata, merged over the auto-detected fields. */
  metadata(metadata: Record<string, unknown>): this {
    return this.set({ metadata });
  }

  /** The worker → server control WebSocket: `false`, `true` or its options. Default: on. */
  controlSocket(controlSocket: NonNullable<ZoryaWorkerConfig["controlSocket"]>): this {
    return this.set({ controlSocket });
  }

  /** Background failures. Default: logs. */
  onError(onError: (event: ZoryaWorkerErrorEvent) => void): this {
    return this.set({ onError });
  }

  /** The config built so far. Throws if `client()` or a workflow is missing. */
  buildConfig(): ZoryaWorkerConfig {
    const { client, workflows } = this.config;
    if (!client) throw new Error("ZoryaWorker.builder(): client() is required");
    if (!workflows || workflows.length === 0) {
      throw new Error("ZoryaWorker.builder(): at least one workflow() is required");
    }
    return { ...this.config, client, workflows };
  }

  /** Build the worker (not started). Throws if `client()` or a workflow is missing. */
  build(): ZoryaWorker {
    return new ZoryaWorker(this.buildConfig());
  }

  private set(fields: Partial<ZoryaWorkerConfig>): this {
    this.config = { ...this.config, ...fields };
    return this;
  }
}

/** A failed run's error as its start's `lastError`: the tag and the first message line. */
function runFailureText(error: unknown): string {
  const tag = (error as { _tag?: string } | undefined)?._tag;
  const message = describeError(error);
  if (!message) return tag ?? "the run failed";
  return tag !== undefined && !message.startsWith(tag) ? `${tag}: ${message}` : message;
}
