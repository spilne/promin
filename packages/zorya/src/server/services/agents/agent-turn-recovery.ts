// ---------------------------------------------------------------------------
// AgentTurnRecovery — carries on thread turns whose process stopped.
//
// A thread turn is a durable run, but its workflow is built per request
// from the agent's recipe, so the workflow layers' orphan recovery (which
// resumes runs of registered definitions) passes it by. Left alone, a turn
// interrupted by a crash or a kill stays `running` forever: the user's
// message sits in the thread without an answer, a scheduled turn is lost,
// and a turn caught between recording an approval and suspending on it
// blocks its thread.
//
// This loop finds those runs — `pending` or `running`, their run lock free
// or expired, unchanged for a grace period — by the thread identity each
// turn's run carries in its metadata, resolves the agent again and
// continues the turn under the same run id (`AgentThread.recoverTurn`).
// Replay reads what the turn already did from its journal, so nothing runs
// twice.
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
import type { Principal, ZoryaSecurity } from "../../security/index.ts";
import type { TurnStreamHub, TurnStreamOwner } from "../../routes/agents/agent-sse.ts";
import { leaderElectionFor, type ZoryaCluster } from "../workflows/cluster.ts";
import { LeaderLoop, forEachOrphanedRun, type OrphanRef } from "../workflows/run-maintenance.ts";
import type { ZoryaAgents } from "./zorya-agents.ts";

/** Default interval between recovery sweeps. */
export const DEFAULT_TURN_RECOVERY_INTERVAL_MS = 15_000;
/** Default time a run must have been unchanged before it counts as interrupted. */
export const DEFAULT_TURN_RECOVERY_GRACE_MS = 10_000;
/** Default number of turns recovered at once. */
export const DEFAULT_TURN_RECOVERY_CONCURRENCY = 4;

/** What a sweep did with one interrupted turn. */
export type TurnRecoveryOutcome =
  /** The turn ran on to its end (or to its next suspension). */
  | "recovered"
  /** The thread's turn lease is held; the turn is left for a later sweep. */
  | "thread_busy"
  /** The agent is disabled; the turn is left until it is enabled again. */
  | "agent_disabled"
  /** The turn can never continue (agent or thread gone, starter unknown) and was cancelled. */
  | "cancelled"
  /** Continuing it failed; the run's own state says how. */
  | "failed";

export interface TurnRecoveryEvent {
  readonly workflowId: string;
  readonly turn: ThreadTurnRef;
  readonly outcome: TurnRecoveryOutcome;
  /** Why, for `cancelled` and `failed`. */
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
  /** The storage thread turns run on (the server's workflow storage). */
  readonly storage: WorkflowStorage;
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

export class AgentTurnRecovery {
  private readonly agents: ZoryaAgents;
  private readonly storage: WorkflowStorage;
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
        if (!turn || this.recovering.has(run.workflowId)) return;
        found++;
        while (this.recovering.size >= this.concurrency) {
          await Promise.race(this.recovering.values());
        }
        const done = this.recover({ run, turn })
          .then(
            (result) => this.report({ workflowId: run.workflowId, turn, ...result }),
            (error: unknown) => {
              this.onError(`agent turn recovery of ${run.workflowId} failed`, error);
              this.report({
                workflowId: run.workflowId,
                turn,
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
    readonly turn: ThreadTurnRef;
  }): Promise<{ outcome: TurnRecoveryOutcome; reason?: string }> {
    const { run, turn } = params;
    const state = await this.storage.loadWorkflow(run.workflowId);
    // Settled, or taken up by a send that named its turn key, since the listing.
    if (!state || isTerminalWorkflowStatus(state.status)) return { outcome: "recovered" };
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
  }): Promise<{ outcome: TurnRecoveryOutcome; reason: string }> {
    await this.storage.cancelWorkflow({
      workflowId: params.state.workflowId,
      cascade: true,
    });
    return { outcome: "cancelled", reason: params.reason };
  }
}
