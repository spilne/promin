// ---------------------------------------------------------------------------
// `startAgentSchedule` / `dispatchAgentSchedule` — reference dispatch for
// tick events written by `createDurableSchedulerTools`. Wire
// `startAgentSchedule` from the host's scheduler-loop dispatch so
// agent-targeted ticks become fresh agent invocations.
//
// Contract
// --------
// Schedules created by the agent tool stamp metadata with:
//
//   metadata: {
//     agentTrigger: true,
//     agentId: string,
//     task: string,
//     namespaceId: string,
//     resourceId?: string,
//     threadId?: string,
//     createdByAgent: string,
//   }
//
// `startAgentSchedule` reads those fields, resolves the recipe, and
// starts one turn — into the original thread when `threadId` is present,
// or as a one-shot `agent.invoke` otherwise — returning once the turn is
// under way; a scheduler loop uses it so a poll never waits on the model.
// `dispatchAgentSchedule` does the same and awaits the turn.
//
// Task source UX
// --------------
// The dispatcher passes `source: { kind: "scheduled", firedAt }` on
// the AgentInput; the agent loop's framing helper prepends a
// `[Scheduled trigger at <iso>]` header to the task before sending it
// to the model. The header signals "this isn't a live user typing"
// so the model can adapt tone — and the wording lives in one place
// (frame-task.ts), not in every dispatch caller.
// ---------------------------------------------------------------------------

import type { ScheduleTick, DurableScheduleConfig } from "@promin/workflow/scheduler";
import { scheduleTickRunId } from "@promin/workflow/scheduler";
import type { RunSecurityContext } from "@promin/workflow";
import {
  THREAD_AGENT_METADATA_KEY,
  type Agent,
  type FinishReason,
  type AgentRunOutput,
} from "../agent/types.ts";
import { AGENT_RUN_METADATA } from "../agent/local-agent.ts";
import type { AgentTurnGate, HeldTurnLease } from "../lease/agent-turn-gate.ts";
import type { AgentRegistry, RegisteredAgent } from "../registry/types.ts";

export interface AgentScheduleMetadata {
  readonly agentTrigger: true;
  readonly agentId: string;
  readonly task: string;
  readonly namespaceId: string;
  readonly resourceId?: string;
  readonly threadId?: string;
  readonly createdByAgent: string;
}

/**
 * Type guard — returns true when the schedule was written by the
 * agent scheduler tool. Hosts that wire the dispatch hook check this
 * before running the helper, so non-agent schedules go through their
 * normal `metadata.workflowName` path.
 */
export function isAgentSchedule(
  schedule: DurableScheduleConfig,
): schedule is DurableScheduleConfig & { metadata: AgentScheduleMetadata } {
  const m = schedule.metadata as Partial<AgentScheduleMetadata> | undefined;
  if (!m) return false;
  if (m.agentTrigger !== true) return false;
  if (typeof m.agentId !== "string") return false;
  if (typeof m.task !== "string") return false;
  if (typeof m.namespaceId !== "string") return false;
  return true;
}

/**
 * Stable snapshot of the execution boundary a scheduled agent tick was
 * created under. Schedule updates keep their incarnation, so recovery also
 * compares this key before replaying an old tick under a possibly different
 * agent, task, tenant scope, thread, or principal assignment.
 */
export function agentScheduleRecoveryTarget(
  schedule: DurableScheduleConfig & { metadata: AgentScheduleMetadata },
): string {
  const { metadata, securityContext } = schedule;
  return JSON.stringify({
    agentId: metadata.agentId,
    task: metadata.task,
    namespaceId: metadata.namespaceId,
    resourceId: metadata.resourceId ?? null,
    threadId: metadata.threadId ?? null,
    securityContext:
      securityContext === undefined
        ? null
        : {
            actor: {
              kind: securityContext.actor.kind,
              id: securityContext.actor.id,
            },
            effective:
              securityContext.effective === undefined
                ? null
                : {
                    kind: securityContext.effective.kind,
                    id: securityContext.effective.id,
                  },
          },
  });
}

export interface DispatchAgentScheduleDeps {
  readonly registry: AgentRegistry;
  /**
   * Resolve a recipe to a live Agent. Optional `scope` carries the
   * schedule's namespace + resource so hosts can resolve recipe-level
   * credentialRefs (BYOK) at this boundary; ignored by hosts that
   * don't care.
   */
  readonly resolve: (
    recipe: RegisteredAgent,
    scope?: {
      readonly namespaceId?: string;
      readonly resourceId?: string;
      readonly securityContext?: RunSecurityContext;
    },
  ) => Agent | Promise<Agent>;
  /**
   * Optional hook fired BEFORE the agent invocation runs. Hosts can
   * use it to write an audit row, increment a metrics counter, or
   * short-circuit by returning false (skip dispatch).
   */
  readonly beforeFire?: (ctx: ScheduleFireContext) => Promise<boolean | void> | boolean | void;
  /**
   * Final admission gate after recipe resolution, agent materialization,
   * thread lookup and lease acquisition, immediately before invoke/send.
   */
  readonly beforeInvoke?: (ctx: ScheduleFireContext) => Promise<void> | void;
  /**
   * Optional hook fired after the agent invocation completes (or fails).
   */
  readonly afterFire?: (
    ctx: ScheduleFireContext,
    result: ScheduleTurnResult,
  ) => Promise<void> | void;
  /**
   * The thread turn gate the host's gateway holds. A tick into a thread
   * takes the thread's turn lease for the whole turn, so it never runs
   * beside a live conversation turn; a busy thread rejects with
   * `TurnInProgressError` (the scheduler delivers the tick again later).
   */
  readonly turnGate?: AgentTurnGate;
  /** Lease owner id. Default `"scheduler"`. */
  readonly ownerId?: string;
}

export interface ScheduleFireContext {
  readonly tick: ScheduleTick;
  readonly metadata: AgentScheduleMetadata;
  readonly recipe: RegisteredAgent;
}

type ScheduleTurnResult =
  | { ok: true; text: string }
  | { ok: false; error: string; text?: string; finishReason?: FinishReason };

export interface DispatchAgentScheduleResult {
  readonly finishReason?: FinishReason;
  readonly ok: boolean;
  readonly skipped?: "not_agent_schedule" | "recipe_not_found" | "recipe_disabled" | "before_hook";
  readonly text?: string;
  readonly error?: string;
}

/**
 * A started schedule turn. `done` settles when the turn ends and never
 * rejects: a failed turn resolves `{ ok: false, error }`.
 */
export interface StartedAgentSchedule {
  readonly ok: true;
  readonly runId: string;
  readonly done: Promise<DispatchAgentScheduleResult>;
}

/**
 * Start the agent turn for a schedule tick and return once it is under
 * way, without waiting for the model. Use it from a scheduler loop: the
 * poll must not hold its lease across an LLM turn.
 *
 * Resolves `{ ok: false, skipped }` when the schedule is not an agent
 * schedule, the recipe is gone or disabled, or `beforeFire` declined; rejects when the
 * recipe can't be resolved to an agent or its thread can't be opened —
 * the caller can then deliver the tick again. The turn runs under the
 * deterministic `scheduleTickRunId` run id.
 */
export async function startAgentSchedule(
  tick: ScheduleTick,
  schedule: DurableScheduleConfig,
  deps: DispatchAgentScheduleDeps,
): Promise<StartedAgentSchedule | DispatchAgentScheduleResult> {
  if (!isAgentSchedule(schedule)) {
    return { ok: false, skipped: "not_agent_schedule" };
  }
  const meta = schedule.metadata;

  const recipe = await deps.registry.get({ id: meta.agentId });
  if (!recipe) {
    return { ok: false, skipped: "recipe_not_found", error: `recipe "${meta.agentId}"` };
  }
  // The kill switch holds for scheduled turns too: the tick is recorded as
  // skipped, not run.
  if (!recipe.enabled) {
    return { ok: false, skipped: "recipe_disabled", error: `recipe "${meta.agentId}" is disabled` };
  }

  const ctx: ScheduleFireContext = { tick, metadata: meta, recipe };

  if (deps.beforeFire) {
    const proceed = await deps.beforeFire(ctx);
    if (proceed === false) {
      return { ok: false, skipped: "before_hook" };
    }
  }

  const resolved = await deps.resolve(recipe, {
    namespaceId: meta.namespaceId,
    ...(meta.resourceId !== undefined && { resourceId: meta.resourceId }),
    ...(schedule.securityContext !== undefined && {
      securityContext: schedule.securityContext,
    }),
  });
  const agent = resolved.withScope({
    namespaceId: meta.namespaceId,
    ...(meta.resourceId !== undefined && { resourceId: meta.resourceId }),
  });
  const input = {
    task: meta.task,
    source: {
      kind: "scheduled" as const,
      firedAt: tick.scheduledAt,
      scheduleId: tick.scheduleId,
    },
  };

  // Deterministic run id — same `scheduleTickRunId(tick)` shape used
  // by the workflow-trigger path. Two effects: (1) the schedule history
  // route's join `wf_workflows.workflow_id = scheduleTickRunId(...)` finds
  // the agent's run row directly, no special-case needed; (2) a
  // redelivered tick lands on the same workflow row, and the runner's
  // terminal gate answers a finished turn from storage instead of
  // billing the model again.
  const runId = scheduleTickRunId(tick);
  const runMetadata = {
    [AGENT_RUN_METADATA.origin]: "schedule",
    [AGENT_RUN_METADATA.agentId]: meta.agentId,
    [AGENT_RUN_METADATA.scheduleId]: tick.scheduleId,
    [AGENT_RUN_METADATA.scheduleIncarnation]: tick.incarnation,
    [AGENT_RUN_METADATA.scheduleTick]: tick.tickNumber,
    [AGENT_RUN_METADATA.scheduleAt]: tick.scheduledAt.getTime(),
    [AGENT_RUN_METADATA.scheduleTarget]: agentScheduleRecoveryTarget(schedule),
  } as const;

  // A turn into a thread holds the thread's turn lease until it settles.
  const held = meta.threadId
    ? await holdTurnLease({
        deps,
        key: { namespaceId: meta.namespaceId, threadId: meta.threadId },
      })
    : undefined;
  const release = async () => {
    await held?.release();
  };
  let turn: Promise<AgentRunOutput>;
  try {
    // A thread this tick creates is stamped with the recipe it runs, so the
    // agent's gateway can list and open it like any other of its threads.
    const thread = meta.threadId
      ? await agent.thread(meta.threadId, {
          metadata: { [THREAD_AGENT_METADATA_KEY]: recipe.id },
          ...(schedule.securityContext !== undefined && {
            securityContext: schedule.securityContext,
          }),
        })
      : undefined;
    await deps.beforeInvoke?.(ctx);
    // Kick the turn off; only its outcome is awaited, in `done`.
    turn = Promise.resolve(
      thread
        ? thread.send(input, {
            runId,
            runMetadata,
            ...(held !== undefined && { fence: held.fence }),
          })
        : agent.invoke(input, {
            runId,
            runMetadata,
            ...(schedule.securityContext !== undefined && {
              securityContext: schedule.securityContext,
            }),
          }),
    );
  } catch (err) {
    await release();
    throw err;
  }
  const done = (async (): Promise<DispatchAgentScheduleResult> => {
    let result: ScheduleTurnResult;
    try {
      const out = await turn;
      const [text, finishReason] = await Promise.all([out.text, out.finishReason]);
      result =
        finishReason === "stop"
          ? { ok: true, text }
          : {
              ok: false,
              text,
              finishReason,
              error: `agent run finished with reason: ${finishReason}`,
            };
    } catch (err) {
      result = { ok: false, error: err instanceof Error ? err.message : String(err) };
    }
    await release();
    try {
      await deps.afterFire?.(ctx, result);
    } catch {
      // An observer hook does not change the turn's outcome.
    }
    return result;
  })();
  return { ok: true, runId, done };
}

/**
 * Take the thread's turn lease when a gate is configured and keep it
 * renewed until the returned lease is released.
 */
async function holdTurnLease(params: {
  deps: DispatchAgentScheduleDeps;
  key: { namespaceId: string; threadId: string };
}): Promise<HeldTurnLease | undefined> {
  const gate = params.deps.turnGate;
  if (!gate) return undefined;
  return gate.hold({
    key: params.key,
    ownerId: params.deps.ownerId ?? "scheduler",
    policy: "strict",
  });
}

/** Run one schedule turn to the end: `startAgentSchedule`, then await it. */
export async function dispatchAgentSchedule(
  tick: ScheduleTick,
  schedule: DurableScheduleConfig,
  deps: DispatchAgentScheduleDeps,
): Promise<DispatchAgentScheduleResult> {
  const started = await startAgentSchedule(tick, schedule, deps);
  if (!("done" in started)) return started;
  return await started.done;
}
