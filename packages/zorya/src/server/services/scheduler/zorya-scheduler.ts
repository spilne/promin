// ---------------------------------------------------------------------------
// ZoryaScheduler — owns SchedulerStorage + the embedded tick loop. Wires
// ZoryaWorkflows.trigger as the default dispatch target and routes
// agent-targeted ticks through an AgentScheduleDispatcher (typically the
// ZoryaAgents class).
//
// Honest about coupling: the scheduler IS the dispatch hub for both
// workflow-targeted and agent-targeted schedules. Folding in
// buildAgentAwareFire (previously in server.ts) means the host doesn't
// need to special-case agent schedules in the server config.
//
// Every dispatch only STARTS work. A workflow tick creates its run and
// returns; an agent tick starts the turn and returns, and the turn's
// outcome is reported later (`phase: "turn"`). The poll never holds its
// lease across a run or an LLM turn.
// ---------------------------------------------------------------------------

import { SystemWallClock, type RunSecurityContext, type WallClock } from "@promin/workflow";
import type {
  DurableScheduleConfig,
  ScheduleTick,
  SchedulerStorage,
} from "@promin/workflow/scheduler";
import { scheduleTickRunId } from "@promin/workflow/scheduler";
import {
  agentScheduleRecoveryTarget,
  isAgentSchedule,
  type DispatchAgentScheduleResult,
} from "@promin/agent";
import {
  SchedulerLoop,
  logSchedulerLoopError,
  type SchedulerLoopConfig,
  type SchedulerLoopErrorEvent,
} from "../scheduler-loop.ts";
import type { ZoryaWorkflows } from "../workflows/index.ts";
import {
  ScheduleExecutionSecurity,
  type SecurityContext,
  type AuthorizedScheduleIdentity,
  type ScheduleExecutionSecurityConfig,
} from "../../security/index.ts";

/** A started agent turn; `done` settles when the turn ends and never rejects. */
export interface AgentScheduleStart {
  readonly done: Promise<DispatchAgentScheduleResult>;
}

/**
 * Minimal contract ZoryaScheduler needs from an agent service to route
 * agent-targeted schedule ticks. ZoryaAgents implements this.
 */
export interface AgentScheduleDispatcher {
  /**
   * Start the agent turn for `tick` and resolve once it is under way —
   * never after the turn. Reject when it could not start; the tick is then
   * delivered again. The turn must run under
   * `scheduleTickRunId(tick)` so a redelivered tick finds it.
   */
  dispatchSchedule(
    tick: ScheduleTick,
    schedule: DurableScheduleConfig,
    identity?: AuthorizedScheduleIdentity,
    reauthorize?: () => Promise<void>,
  ): Promise<AgentScheduleStart>;
}

export interface ZoryaSchedulerConfig {
  storage: SchedulerStorage;
  /** Workflow service — provides the default trigger. */
  workflows: ZoryaWorkflows;
  /**
   * Optional agent dispatcher — when set, ticks where isAgentSchedule()
   * returns true route through `agents.dispatchSchedule()` instead of the
   * default workflow trigger.
   */
  agents?: AgentScheduleDispatcher;
  /** Stable id for leader election. Default: random UUID. */
  instanceId?: string;
  /** Poll interval in ms. Default: 1000. */
  pollIntervalMs?: number;
  /** Leader-lock TTL in ms. Default: 3 × pollIntervalMs. */
  leaderLockTtlMs?: number;
  /** Deadline for one tick's dispatch in ms. Default: 30 000. */
  dispatchTimeoutMs?: number;
  /** Cap on the retry backoff of a schedule whose dispatch failed. Default: 60 000. */
  maxDispatchBackoffMs?: number;
  /** Single-namespace mode. Mutually exclusive with `namespaces`. */
  namespace?: string;
  /** Multi-namespace mode. */
  namespaces?: "all" | readonly (string | undefined)[];
  /** Hash partitioning across multiple instances. */
  partition?: { index: number; count: number };
  /** Max schedules per poll. Default: 100. */
  batchSize?: number;
  /** Max concurrent dispatches per tick. Default: 10. */
  dispatchConcurrency?: number;
  /**
   * Custom dispatch override. When set, bypasses the workflows / agents
   * routing entirely. Return `{ handled: false }` to fall through to the
   * default workflow path. Like every dispatch it must start the work and
   * return, not wait for it.
   */
  fire?: (
    tick: ScheduleTick,
    schedule: DurableScheduleConfig,
  ) => Promise<{ handled: boolean } | void>;
  /** Time source for the embedded tick loop. Default: `SystemWallClock`. */
  clock?: WallClock;
  /**
   * Poll, dispatch, commit and agent-turn failures. Default: logs with
   * `console.error`.
   */
  onError?: (event: SchedulerLoopErrorEvent) => void;
}

export class ZoryaScheduler {
  readonly storage: SchedulerStorage;
  /**
   * Namespace a schedule created without one lands in: the single
   * namespace this scheduler polls, or the global namespace.
   */
  readonly defaultNamespace?: string;
  private readonly namespaces: "all" | ReadonlySet<string | undefined>;
  private readonly agents: AgentScheduleDispatcher | undefined;
  private readonly clock: WallClock;
  private readonly loop: SchedulerLoop;
  private readonly onError: (event: SchedulerLoopErrorEvent) => void;
  private executionSecurity?: ScheduleExecutionSecurity;
  private readonly dispatchIdentities = new WeakMap<
    DurableScheduleConfig,
    AuthorizedScheduleIdentity
  >();
  /** Agent turns started by this instance and still running, by run id. */
  private readonly turns = new Set<string>();

  constructor(config: ZoryaSchedulerConfig) {
    this.storage = config.storage;
    this.agents = config.agents;
    this.clock = config.clock ?? SystemWallClock;
    this.onError = config.onError ?? logSchedulerLoopError;
    if (config.namespace !== undefined) this.defaultNamespace = config.namespace;
    this.namespaces =
      config.namespaces === "all" ? "all" : new Set(config.namespaces ?? [config.namespace]);

    const userFire = config.fire;
    const agents = config.agents;

    // Compose the fire handler:
    //   1. user override (if provided) — wins
    //   2. agent schedule? → start the turn through agents.dispatchSchedule
    //   3. otherwise fall through to workflows.trigger via the loop's default
    const fire: NonNullable<SchedulerLoopConfig["fire"]> = async (tick, schedule) => {
      if (userFire) {
        const result = await userFire(tick, schedule);
        const handled = result === undefined ? true : result.handled;
        if (handled) return { handled: true };
      }
      if (agents && isAgentSchedule(schedule)) {
        const executionSecurity = this.executionSecurity;
        await this.startTurn({
          agents,
          tick,
          schedule,
          identity: this.dispatchIdentities.get(schedule),
          ...(executionSecurity !== undefined && {
            reauthorize: async () => {
              await executionSecurity.authorizeDispatch(schedule);
            },
          }),
        });
        return { handled: true };
      }
      return { handled: false }; // fall through to loop's default trigger path
    };

    const loopConfig: SchedulerLoopConfig = {
      storage: config.storage,
      trigger: (name, input, opts) => config.workflows.trigger(name, input, opts),
      fire,
      prepareDispatch: async (_tick, schedule) => {
        if (!this.executionSecurity) return schedule;
        const authorized = await this.executionSecurity.authorizeDispatch(schedule);
        this.dispatchIdentities.set(authorized.schedule, authorized.identity);
        return authorized.schedule;
      },
      onError: (event) => this.report(event),
    };
    if (config.instanceId !== undefined) loopConfig.instanceId = config.instanceId;
    if (config.pollIntervalMs !== undefined) loopConfig.pollIntervalMs = config.pollIntervalMs;
    if (config.leaderLockTtlMs !== undefined) loopConfig.leaderLockTtlMs = config.leaderLockTtlMs;
    if (config.dispatchTimeoutMs !== undefined)
      loopConfig.dispatchTimeoutMs = config.dispatchTimeoutMs;
    if (config.maxDispatchBackoffMs !== undefined)
      loopConfig.maxDispatchBackoffMs = config.maxDispatchBackoffMs;
    if (config.namespace !== undefined) loopConfig.namespace = config.namespace;
    if (config.namespaces !== undefined) loopConfig.namespaces = config.namespaces;
    if (config.partition !== undefined) loopConfig.partition = config.partition;
    if (config.batchSize !== undefined) loopConfig.batchSize = config.batchSize;
    if (config.dispatchConcurrency !== undefined)
      loopConfig.dispatchConcurrency = config.dispatchConcurrency;
    if (config.clock !== undefined) loopConfig.clock = config.clock;

    this.loop = new SchedulerLoop(loopConfig);
  }

  /** Installed by ZoryaServer once its security implementation is known. */
  configureExecutionSecurity(config: ScheduleExecutionSecurityConfig): void {
    this.executionSecurity = new ScheduleExecutionSecurity(config);
  }

  /** Resolve and authorize a service-account assignment for route writes. */
  async assignedSecurityContext(params: {
    readonly scheduleId: string;
    readonly namespaceId: string;
    readonly caller?: SecurityContext;
    readonly serviceAccountId?: string;
    readonly runAsUserId?: string;
    readonly resourceId?: string;
  }): Promise<RunSecurityContext | undefined> {
    if (!this.executionSecurity) return undefined;
    return await this.executionSecurity.assignedContext(params);
  }

  /**
   * Whether this scheduler polls `namespace` (`undefined` is the global
   * namespace). A schedule in a namespace no scheduler polls never fires,
   * so the API refuses to create one.
   */
  servesNamespace(namespace: string | undefined): boolean {
    return this.namespaces === "all" || this.namespaces.has(namespace);
  }

  /** Powers POST /api/schedules/:id/emit. */
  async fireOnce(scheduleId: string): Promise<ScheduleTick | null> {
    return this.loop.fireOnce(scheduleId);
  }

  /** Drive one tick synchronously. Exposed for tests. */
  async tickOnce(): Promise<ScheduleTick[]> {
    return this.loop.tickOnce();
  }

  /**
   * Restart an interrupted agent tick after the scheduler already committed
   * its occurrence. The stored schedule is loaded and authorized again; its
   * incarnation and execution target must still match so a delete, recreate,
   * or semantic edit cannot inherit an old run. Returns `gone` when that
   * exact agent schedule no longer exists.
   */
  async redeliverAgentTick(params: {
    readonly scheduleId: string;
    readonly incarnation: string;
    readonly tickNumber: number;
    readonly scheduledAt: Date;
    readonly target: string;
  }): Promise<"started" | "gone"> {
    // Bracket the config read with incarnation reads. A delete/recreate can
    // otherwise pair an old state with a new config that never coexisted.
    const before = await this.storage.loadScheduleState(params.scheduleId);
    const stored = await this.storage.loadSchedule(params.scheduleId);
    const after = await this.storage.loadScheduleState(params.scheduleId);
    if (
      !stored ||
      !before ||
      !after ||
      before.incarnation !== params.incarnation ||
      after.incarnation !== params.incarnation ||
      !isAgentSchedule(stored)
    ) {
      return "gone";
    }
    const agents = this.agents;
    if (!agents) {
      throw new Error(
        `agent schedule "${params.scheduleId}" cannot be redelivered: no agent dispatcher`,
      );
    }

    let schedule: DurableScheduleConfig = stored;
    let identity: AuthorizedScheduleIdentity | undefined;
    let reauthorize: (() => Promise<void>) | undefined;
    const executionSecurity = this.executionSecurity;
    if (executionSecurity) {
      const authorized = await executionSecurity.authorizeDispatch(schedule);
      schedule = authorized.schedule;
      identity = authorized.identity;
      reauthorize = async () => {
        await executionSecurity.authorizeDispatch(schedule);
      };
    }
    // The normal scheduler path stamps the post-authorization schedule, so
    // legacy assignments adopted by security compare in the same shape here.
    if (!isAgentSchedule(schedule) || agentScheduleRecoveryTarget(schedule) !== params.target) {
      return "gone";
    }
    const tick: ScheduleTick = {
      scheduleId: params.scheduleId,
      ...(schedule.name !== undefined && { scheduleName: schedule.name }),
      scheduledAt: params.scheduledAt,
      firedAt: new Date(this.clock.currentTimeMs()),
      incarnation: params.incarnation,
      tickNumber: params.tickNumber,
      ...(schedule.metadata !== undefined && { metadata: schedule.metadata }),
    };
    await this.startTurn({
      agents,
      tick,
      schedule,
      ...(identity !== undefined && { identity }),
      ...(reauthorize !== undefined && { reauthorize }),
    });
    return "started";
  }

  async start(): Promise<void> {
    this.loop.start();
  }

  /** Stop polling. Agent turns already started run on to their end. */
  async stop(): Promise<void> {
    await this.loop.stop();
  }

  /**
   * Start an agent turn and return once it is under way. A tick redelivered
   * while its turn still runs here is a no-op; one redelivered after the
   * turn ended lands on the same run id, which the runner answers from
   * storage.
   */
  private async startTurn(params: {
    agents: AgentScheduleDispatcher;
    tick: ScheduleTick;
    schedule: DurableScheduleConfig;
    identity?: AuthorizedScheduleIdentity;
    reauthorize?: () => Promise<void>;
  }): Promise<void> {
    const { agents, tick, schedule } = params;
    const runId = scheduleTickRunId(tick);
    if (this.turns.has(runId)) return;
    this.turns.add(runId);
    let started: AgentScheduleStart;
    try {
      started = await agents.dispatchSchedule(tick, schedule, params.identity, params.reauthorize);
    } catch (error) {
      this.turns.delete(runId);
      throw error;
    }
    void started.done
      .then(
        (result) => {
          if (!result.ok && result.error !== undefined) {
            this.report({
              phase: "turn",
              scheduleId: tick.scheduleId,
              tickNumber: tick.tickNumber,
              error: new Error(result.error),
            });
          }
        },
        (error: unknown) =>
          this.report({
            phase: "turn",
            scheduleId: tick.scheduleId,
            tickNumber: tick.tickNumber,
            error,
          }),
      )
      .finally(() => this.turns.delete(runId));
  }

  private report(event: SchedulerLoopErrorEvent): void {
    try {
      this.onError(event);
    } catch {
      // A throwing error hook must not take the loop down with it.
    }
  }
}
