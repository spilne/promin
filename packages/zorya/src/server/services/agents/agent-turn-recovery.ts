// ---------------------------------------------------------------------------
// AgentTurnRecovery — settles agent runs whose process stopped.
//
// Agent turns are durable runs, but their workflows are built per request
// from the agent's recipe, so workflow-layer orphan recovery (which resumes
// registered definitions) passes them by. Left alone, an interrupted thread
// turn or scheduled tick stays `running` forever. Gateway one-shots are not
// safe to resume: their caller and per-call tool boundary are gone.
//
// This loop finds runs with a known agent origin — `pending` or `running`,
// their run lock free or expired, unchanged for a grace period. Thread turns
// continue under the same id, scheduled ticks re-enter the scheduler under
// their deterministic id, and gateway one-shots end with a distinct failure
// tag. Unstamped runs are left to their owning workflow or parent.
//
// A recovered turn takes its thread's turn lease like any other turn. While
// the lease of the process that died has not expired the thread is busy and
// the turn is left for a later sweep, so recovery starts within the lease
// TTL (plus the run lock's duration and the grace period) of the crash.
//
// In a cluster one instance sweeps at a time (leader lease
// `zorya/agent-turn-recovery`); without one this process does.
// ---------------------------------------------------------------------------

import {
  AGENT_RUN_METADATA,
  AGENT_TURN_WORKFLOW_TYPE,
  LocalAgent,
  ThreadNotFoundError,
  ThreadTurnNotFoundError,
  TurnInProgressError,
  threadTurnOfRun,
  type HeldTurnLease,
  type ThreadTurnRef,
} from "@promin/agent";
import {
  SystemWallClock,
  isTerminalWorkflowStatus,
  type WallClock,
  type WorkflowState,
  type WorkflowStorage,
} from "@promin/workflow";
import { scheduleTickRunId } from "@promin/workflow/scheduler";
import type { Principal, ZoryaSecurity } from "../../security/index.ts";
import type { TurnStreamHub, TurnStreamOwner } from "../../routes/agents/agent-sse.ts";
import { leaderElectionFor, type ZoryaCluster } from "../workflows/cluster.ts";
import { LeaderLoop, forEachOrphanedRun, type OrphanRef } from "../workflows/run-maintenance.ts";
import type { ZoryaAgents } from "./zorya-agents.ts";
import type { ZoryaScheduler } from "../scheduler/index.ts";

/** Default interval between recovery sweeps. */
export const DEFAULT_TURN_RECOVERY_INTERVAL_MS = 15_000;
/** Default time a run must have been unchanged before it counts as interrupted. */
export const DEFAULT_TURN_RECOVERY_GRACE_MS = 10_000;
/** Default number of turns recovered at once. */
export const DEFAULT_TURN_RECOVERY_CONCURRENCY = 4;
/** Short lease used to fence direct terminal recovery writes. */
const TURN_RECOVERY_WRITE_LOCK_MS = 30_000;

/** Error tag used when a disconnected gateway one-shot is ended safely. */
export const AGENT_RUN_INTERRUPTED_ERROR_TAG = "AgentRunInterruptedError";

/** What a sweep did with one interrupted turn. */
export type TurnRecoveryOutcome =
  /** The run was resumed, handed back to its owner, or was already terminal. */
  | "recovered"
  /** Another driver holds the workflow lock; the run is left for a later sweep. */
  | "run_busy"
  /** The thread's turn lease is held; the turn is left for a later sweep. */
  | "thread_busy"
  /** The agent is disabled; the turn is left until it is enabled again. */
  | "agent_disabled"
  /** The turn can never continue (agent or thread gone, starter unknown) and was cancelled. */
  | "cancelled"
  /** A gateway one-shot lost its caller and was ended rather than resumed unsafely. */
  | "interrupted"
  /** Continuing it failed; the run's own state says how. */
  | "failed";

export interface TurnRecoveryEvent {
  readonly workflowId: string;
  readonly turn?: ThreadTurnRef;
  readonly origin: "thread" | "schedule" | "invoke";
  readonly outcome: TurnRecoveryOutcome;
  /** Why, for `cancelled`, `interrupted` and `failed`. */
  readonly reason?: string;
}

export interface AgentTurnRecoveryOptions {
  /** Interval between sweeps, ms. Default 15 s. */
  readonly intervalMs?: number;
  /**
   * How long a run must have been unchanged before it counts as
   * interrupted, ms. Default 10 s. A run whose lock is live is never
   * touched, whatever its age.
   */
  readonly graceMs?: number;
  /** Turns recovered at once. Default 4. */
  readonly concurrency?: number;
  /** Called for every interrupted turn a sweep looked at. */
  readonly onTurn?: (event: TurnRecoveryEvent) => void;
}

export interface AgentTurnRecoveryConfig extends AgentTurnRecoveryOptions {
  readonly agents: ZoryaAgents;
  /** The storage agent runs use (the server's workflow storage). */
  readonly storage: WorkflowStorage;
  /** Scheduler used to redeliver interrupted scheduled runs through their original path. */
  readonly scheduler?: ZoryaScheduler;
  /** Set on a clustered server: one instance sweeps at a time. */
  readonly cluster?: ZoryaCluster;
  /** Re-resolves the identity a turn was started under, on a secured server. */
  readonly security?: ZoryaSecurity;
  /** Time source. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
  /** Durable turn stream hub used to publish a recovered turn's output. */
  readonly turnStreams?: TurnStreamHub;
  /** A failed sweep or turn lands here. Default: `console.error`. */
  readonly onError?: (message: string, error: unknown) => void;
}

type AgentRunOrigin =
  | { readonly kind: "invoke"; readonly agentId: string }
  | {
      readonly kind: "schedule";
      readonly agentId: string;
      readonly scheduleId: string;
      readonly incarnation: string;
      readonly tickNumber: number;
      readonly scheduledAt: number;
      readonly target: string;
    };

function agentRunOriginOf(
  metadata: Readonly<Record<string, unknown>> | undefined,
): AgentRunOrigin | null {
  const kind = metadata?.[AGENT_RUN_METADATA.origin];
  const agentId = metadata?.[AGENT_RUN_METADATA.agentId];
  if (typeof agentId !== "string" || agentId.trim().length === 0) return null;
  if (kind === "invoke") return { kind, agentId };
  if (kind !== "schedule") return null;
  const scheduleId = metadata?.[AGENT_RUN_METADATA.scheduleId];
  const incarnation = metadata?.[AGENT_RUN_METADATA.scheduleIncarnation];
  const tickNumber = metadata?.[AGENT_RUN_METADATA.scheduleTick];
  const scheduledAt = metadata?.[AGENT_RUN_METADATA.scheduleAt];
  const target = metadata?.[AGENT_RUN_METADATA.scheduleTarget];
  if (
    typeof scheduleId !== "string" ||
    scheduleId.trim().length === 0 ||
    typeof incarnation !== "string" ||
    incarnation.trim().length === 0 ||
    typeof tickNumber !== "number" ||
    !Number.isSafeInteger(tickNumber) ||
    tickNumber < 0 ||
    typeof scheduledAt !== "number" ||
    !Number.isFinite(scheduledAt) ||
    !Number.isFinite(new Date(scheduledAt).getTime()) ||
    typeof target !== "string" ||
    target.length === 0
  ) {
    return null;
  }
  return { kind, agentId, scheduleId, incarnation, tickNumber, scheduledAt, target };
}

export class AgentTurnRecovery {
  private readonly agents: ZoryaAgents;
  private readonly storage: WorkflowStorage;
  private readonly scheduler: ZoryaScheduler | undefined;
  private readonly security: ZoryaSecurity | undefined;
  private readonly turnStreams: TurnStreamHub | undefined;
  private readonly clock: WallClock;
  private readonly graceMs: number;
  private readonly concurrency: number;
  private readonly onTurn: ((event: TurnRecoveryEvent) => void) | undefined;
  private readonly onError: (message: string, error: unknown) => void;
  private readonly loop: LeaderLoop;
  /** Turns this process is recovering right now. */
  private readonly recovering = new Map<string, Promise<void>>();

  constructor(config: AgentTurnRecoveryConfig) {
    this.agents = config.agents;
    this.storage = config.storage;
    this.scheduler = config.scheduler;
    this.security = config.security;
    this.turnStreams = config.turnStreams;
    this.clock = config.clock ?? SystemWallClock;
    this.graceMs = config.graceMs ?? DEFAULT_TURN_RECOVERY_GRACE_MS;
    this.concurrency = Math.max(1, config.concurrency ?? DEFAULT_TURN_RECOVERY_CONCURRENCY);
    this.onTurn = config.onTurn;
    this.onError =
      config.onError ?? ((message, error) => console.error(`[zorya] ${message}`, error));
    const intervalMs = config.intervalMs ?? DEFAULT_TURN_RECOVERY_INTERVAL_MS;
    this.loop = new LeaderLoop({
      name: "zorya-agent-turn-recovery",
      intervalMs,
      clock: this.clock,
      leaderElection: leaderElectionFor({
        cluster: config.cluster,
        key: "agent-turn-recovery",
        intervalMs,
      }),
      tick: async () => {
        await this.sweepAsLeader();
      },
      onError: (error) => this.onError("agent turn recovery sweep failed", error),
    });
  }

  start(): void {
    this.loop.start();
  }

  /** Stop sweeping, give up the leadership and wait for the turns being recovered. */
  async stop(): Promise<void> {
    await this.loop.stop();
    await Promise.all(this.recovering.values());
  }

  /**
   * One sweep now (tests, operators): resolves once every interrupted turn
   * found has been handed on; the turns run in the background. Skipped
   * when another instance holds the recovery leadership.
   */
  async sweep(): Promise<{
    readonly found: number;
    readonly skipped?: "not_leader";
  }> {
    if (!(await this.loop.acquire())) return { found: 0, skipped: "not_leader" };
    return { found: await this.sweepAsLeader() };
  }

  /** Resolves when the turns this process is recovering have settled. */
  async idle(): Promise<void> {
    while (this.recovering.size > 0) await Promise.all(this.recovering.values());
  }

  private async sweepAsLeader(): Promise<number> {
    let found = 0;
    await forEachOrphanedRun({
      storage: this.storage,
      clock: this.clock,
      graceMs: this.graceMs,
      stopped: () => this.loop.stopping,
      keepGoing: () => this.loop.stillLeading(),
      visit: async (run) => {
        const turn = threadTurnOfRun(run.metadata);
        const rawOrigin = run.metadata?.[AGENT_RUN_METADATA.origin];
        const origin = agentRunOriginOf(run.metadata);
        // An explicit but malformed/unknown origin is not ours to guess at.
        if ((rawOrigin !== undefined && !origin) || (!turn && !origin)) return;
        // The complete provenance must agree with fields outside the caller-
        // supplied metadata bag before agent recovery owns this run.
        if (origin) {
          const state = await this.storage.loadWorkflow(run.workflowId);
          if (!state || state.workflowType !== AGENT_TURN_WORKFLOW_TYPE) return;
        }
        if (origin?.kind === "invoke" && run.workflowName !== origin.agentId) return;
        if (
          origin?.kind === "schedule" &&
          run.workflowId !==
            scheduleTickRunId({
              scheduleId: origin.scheduleId,
              incarnation: origin.incarnation,
              tickNumber: origin.tickNumber,
            })
        ) {
          return;
        }
        if (this.recovering.has(run.workflowId)) return;
        found++;
        while (this.recovering.size >= this.concurrency) {
          await Promise.race(this.recovering.values());
        }
        const eventBase = {
          workflowId: run.workflowId,
          ...(turn !== null && { turn }),
          origin: origin?.kind ?? ("thread" as const),
        };
        const done = this.recover({
          run,
          ...(turn !== null && { turn }),
          ...(origin && { origin }),
        })
          .then(
            (result) => this.report({ ...eventBase, ...result }),
            (error: unknown) => {
              this.onError(`agent turn recovery of ${run.workflowId} failed`, error);
              this.report({
                ...eventBase,
                outcome: "failed",
                reason: error instanceof Error ? error.message : String(error),
              });
            },
          )
          .finally(() => this.recovering.delete(run.workflowId));
        this.recovering.set(run.workflowId, done);
      },
    });
    return found;
  }

  private report(event: TurnRecoveryEvent): void {
    try {
      this.onTurn?.(event);
    } catch {
      // An observer hook does not change what recovery does.
    }
  }

  private async recover(params: {
    readonly run: OrphanRef;
    readonly turn?: ThreadTurnRef;
    readonly origin?: AgentRunOrigin;
  }): Promise<{ outcome: TurnRecoveryOutcome; reason?: string }> {
    const { run, turn, origin } = params;
    const state = await this.storage.loadWorkflow(run.workflowId);
    // Settled, or taken up by a send that named its turn key, since the listing.
    if (!state || isTerminalWorkflowStatus(state.status)) return { outcome: "recovered" };

    if (origin?.kind === "invoke") {
      const reason = "the process running this agent run stopped";
      return this.interrupt({ state, reason });
    }
    if (origin?.kind === "schedule") {
      const scheduler = this.scheduler;
      if (!scheduler) throw new Error("scheduled agent run recovery has no scheduler");
      try {
        const result = await scheduler.redeliverAgentTick({
          scheduleId: origin.scheduleId,
          incarnation: origin.incarnation,
          tickNumber: origin.tickNumber,
          scheduledAt: new Date(origin.scheduledAt),
          target: origin.target,
        });
        if (result === "gone") {
          return this.cancel({
            state,
            reason: `agent schedule "${origin.scheduleId}" no longer matches the interrupted tick's execution target`,
          });
        }
        return { outcome: "recovered" };
      } catch (error) {
        if (error instanceof TurnInProgressError) return { outcome: "thread_busy" };
        throw error;
      }
    }
    if (!turn) throw new Error(`agent run "${run.workflowId}" has no recoverable turn`);
    const namespaceId = state.namespace;
    if (namespaceId === undefined) {
      return this.cancel({
        state,
        reason: "the turn's run names no namespace",
      });
    }
    const recipe = await this.agents.registry.get({ id: turn.agentId });
    if (!recipe)
      return this.cancel({
        state,
        reason: `agent "${turn.agentId}" no longer exists`,
      });
    if (recipe.enabled === false) return { outcome: "agent_disabled" };

    let principal: Principal | undefined;
    if (this.security) {
      // A secured server runs nothing without an identity it can resolve now.
      const starter = state.securityContext;
      if (!starter)
        return this.cancel({
          state,
          reason: "the turn has no starter identity",
        });
      principal = await this.security.resolvePrincipal(starter.effective ?? starter.actor);
      if (!principal) {
        return this.cancel({
          state,
          reason: "the turn's starter can no longer be resolved",
        });
      }
    }

    let held: HeldTurnLease | undefined;
    const gate = this.agents.turnGate;
    if (gate) {
      try {
        held = await gate.hold({
          key: { namespaceId, threadId: turn.threadId },
          ownerId: this.agents.workerId,
          policy: "strict",
        });
      } catch (error) {
        if (error instanceof TurnInProgressError) return { outcome: "thread_busy" };
        throw error;
      }
    }
    try {
      const resourceId = turn.resourceId;
      const instance =
        resourceId !== undefined ? await this.agents.instances?.get(resourceId) : undefined;
      const resolved = await this.agents.resolve(recipe, {
        namespaceId,
        ...(resourceId !== undefined && { resourceId }),
        ...(principal !== undefined && { principal }),
        ...(state.securityContext !== undefined && {
          securityContext: state.securityContext,
        }),
      });
      if (!(resolved instanceof LocalAgent)) {
        return this.cancel({
          state,
          reason: `agent "${turn.agentId}" no longer runs locally`,
        });
      }
      const agent = resolved.withScope({
        namespaceId,
        ...(resourceId !== undefined && { resourceId }),
        ...(instance?.ownerId !== undefined && { ownerId: instance.ownerId }),
      });
      let thread;
      try {
        thread = await agent.thread(turn.threadId, {
          createIfMissing: false,
          ...(state.securityContext !== undefined && {
            securityContext: state.securityContext,
          }),
        });
      } catch (error) {
        if (error instanceof ThreadNotFoundError) {
          return this.cancel({
            state,
            reason: "the turn's thread no longer exists",
          });
        }
        throw error;
      }
      if (!thread.recoverTurn) {
        return this.cancel({
          state,
          reason: "the agent's threads cannot continue a turn",
        });
      }
      try {
        const out = await thread.recoverTurn(
          run.workflowId,
          held ? { fence: held.fence } : undefined,
        );
        if (this.turnStreams?.persistenceEnabled) {
          const owner: TurnStreamOwner | undefined =
            turn.resourceId === undefined
              ? undefined
              : {
                  agentId: turn.agentId,
                  namespaceId,
                  resourceId: turn.resourceId,
                  threadId: turn.threadId,
                };
          const stream = this.turnStreams.start({
            id: run.workflowId,
            runId: run.workflowId,
            ...(owner !== undefined && { owner }),
            out,
            meta: { threadId: turn.threadId, turnId: run.workflowId },
            announce: false,
            recovery: true,
          });
          await stream.settled;
          await out.text;
        } else {
          await out.text;
        }
      } catch (error) {
        if (error instanceof ThreadTurnNotFoundError) {
          return this.cancel({ state, reason: error.message });
        }
        const tag = (error as { _tag?: unknown } | null)?._tag;
        // Suspended on an approval: that is where the turn waits now. Driven
        // by someone else: a send with the turn's key got there first.
        if (tag === "WorkflowSuspendedError" || tag === "WorkflowLockError") {
          return { outcome: "recovered" };
        }
        return {
          outcome: "failed",
          reason: error instanceof Error ? error.message : String(error),
        };
      }
      return { outcome: "recovered" };
    } finally {
      await held?.release();
    }
  }

  /** End a turn that can never continue, so it stops counting as in flight. */
  private async cancel(params: {
    readonly state: WorkflowState;
    readonly reason: string;
  }): Promise<{ outcome: TurnRecoveryOutcome; reason?: string }> {
    return this.withTerminalWrite(
      params.state.workflowId,
      params.state.run,
      async (state, guard) => {
        if (isTerminalWorkflowStatus(state.status)) return { outcome: "recovered" };
        await this.storage.cancelWorkflow({
          workflowId: state.workflowId,
          cascade: true,
          ...(guard !== undefined && { guard }),
        });
        return { outcome: "cancelled", reason: params.reason };
      },
    );
  }

  /** Fail a disconnected gateway call only while holding its workflow lock. */
  private async interrupt(params: {
    readonly state: WorkflowState;
    readonly reason: string;
  }): Promise<{ outcome: TurnRecoveryOutcome; reason?: string }> {
    return this.withTerminalWrite(
      params.state.workflowId,
      params.state.run,
      async (state, guard) => {
        if (isTerminalWorkflowStatus(state.status)) return { outcome: "recovered" };
        await this.storage.failWorkflow({
          workflowId: state.workflowId,
          error: params.reason,
          errorTag: AGENT_RUN_INTERRUPTED_ERROR_TAG,
          ...(guard !== undefined && { guard }),
        });
        return { outcome: "interrupted", reason: params.reason };
      },
    );
  }

  /** Acquire and fence terminal writes; a live driver always wins the race. */
  private async withTerminalWrite(
    workflowId: string,
    expectedRun: number,
    write: (
      state: WorkflowState,
      guard: { readonly fenceToken: string } | undefined,
    ) => Promise<{ outcome: TurnRecoveryOutcome; reason?: string }>,
  ): Promise<{ outcome: TurnRecoveryOutcome; reason?: string }> {
    const locked = await this.storage.tryLockAndLoad({
      workflowId,
      lockDurationMs: TURN_RECOVERY_WRITE_LOCK_MS,
    });
    if (!locked.locked) return { outcome: "run_busy" };
    const guard = locked.token !== undefined ? { fenceToken: locked.token } : undefined;
    try {
      if (!locked.state || locked.state.run !== expectedRun) return { outcome: "recovered" };
      return await write(locked.state, guard);
    } finally {
      await this.storage
        .releaseLock({ workflowId, ...(guard !== undefined && { guard }) })
        .catch(() => undefined);
    }
  }
}
