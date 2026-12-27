import { SystemWallClock, WorkflowLockError, type WallClock } from "@promin/workflow";
import type { Agent, AgentEvent, AgentRunOutput } from "../agent/types.ts";
import {
  ApprovalNotReadyError,
  ThreadAwaitingApprovalError,
} from "../approvals/pending-approval-store.ts";
import { describeJob } from "../jobs/jobs-ability.ts";
import type { AgentJob } from "../jobs/types.ts";
import {
  TurnInProgressError,
  type AgentTurnGate,
  type HeldTurnLease,
  type TurnFence,
} from "../lease/agent-turn-gate.ts";
import type {
  AgentChannel,
  AgentInbox,
  ApprovalRequest,
  ChannelInput,
  ChannelOutcome,
  ChannelTurn,
  HostNotice,
  InboxItem,
} from "./types.ts";

const DEFAULT_POLL_MS = 1_000;
const DEFAULT_MAX_ATTEMPTS = 10;
const DEFAULT_RETRY_MS = 1_000;
const MAX_RETRY_MS = 5 * 60_000;

export type AgentHostEvent =
  | { readonly type: "turn-started"; readonly item: InboxItem }
  | { readonly type: "turn-ended"; readonly item: InboxItem; readonly outcome: string }
  | { readonly type: "turn-lost"; readonly item: InboxItem }
  | { readonly type: "error"; readonly error: unknown; readonly item?: InboxItem };

export interface AgentHostConfig {
  readonly agent: Pick<Agent, "thread">;
  readonly namespaceId: string;
  readonly channel: AgentChannel;
  readonly inbox: AgentInbox;
  /** Its lease store must be shared by all hosts of the agent. */
  readonly gate: AgentTurnGate;
  /** Unique among the running hosts. */
  readonly ownerId: string;
  /** Threads this host works on at the same time. Default 4. */
  readonly concurrency?: number;
  /**
   * Attempts at an item before it is given up. Default 10. To wait for a run
   * that another host still has is no attempt.
   */
  readonly maxAttempts?: number;
  /** Wait before the second attempt; each later one waits twice as long, up to 5 minutes. Default 1 second. */
  readonly retryMs?: number;
  /** May this person decide on this call? Default: everybody in the thread may. */
  readonly mayDecide?: (params: {
    readonly by: string;
    readonly threadId: string;
    readonly approval: ApprovalRequest;
  }) => boolean | Promise<boolean>;
  readonly onEvent?: (event: AgentHostEvent) => void;
  readonly pollMs?: number;
  readonly clock?: WallClock;
}

/**
 * Runs an agent for the threads of a channel. Start as many hosts as you
 * like: they share the inbox, and the lease decides who works on a thread.
 * When a host dies, another one continues its turns where they were.
 */
export class AgentHost {
  private readonly config: AgentHostConfig;
  private readonly clock: WallClock;
  private readonly running = new Map<string, RunningThread>();
  private stopped = true;
  private wake: () => void = () => {};
  private loop: Promise<void> = Promise.resolve();

  constructor(config: AgentHostConfig) {
    this.config = config;
    this.clock = config.clock ?? SystemWallClock;
  }

  start(): void {
    if (!this.stopped) return;
    this.stopped = false;
    this.loop = this.poll();
  }

  /** Take no new items, and wait for the turns that run. */
  async drain(): Promise<void> {
    this.stopped = true;
    this.wake();
    await this.loop;
    await Promise.all([...this.running.values()].map(({ work }) => work));
  }

  /**
   * Stop every turn and let go of its thread at once, for a process that
   * ends now. Nobody is told: another host takes the turns over.
   */
  async handOver(): Promise<void> {
    this.stopped = true;
    this.wake();
    // Before the lease is free: a turn that ran on could undo the work of the next host.
    for (const { leave } of this.running.values())
      leave.abort(new Error("The turn is handed over."));
    await Promise.all([...this.running.values()].map(({ held }) => held.release()));
  }

  private async poll(): Promise<void> {
    while (!this.stopped) {
      try {
        await this.takeThreads();
      } catch (error) {
        this.config.onEvent?.({ type: "error", error });
      }
      if (!this.stopped) await this.pause();
    }
  }

  private async takeThreads(): Promise<void> {
    const { inbox, concurrency = 4 } = this.config;
    const full = () => this.stopped || this.running.size >= concurrency;
    const limit = concurrency * 10;
    // Other hosts may hold the first ones, however many those are.
    for (let offset = 0; !full(); offset += limit) {
      const threads = await inbox.waitingThreads({ limit, offset });
      for (const threadId of threads) {
        if (full()) return;
        if (!this.running.has(threadId)) await this.take(threadId);
      }
      if (threads.length < limit) return;
    }
  }

  private async take(threadId: string): Promise<void> {
    const { gate, namespaceId, ownerId, onEvent } = this.config;
    const held = await gate
      .hold({ key: { namespaceId, threadId }, ownerId, policy: "strict" })
      .catch((error: unknown) => {
        if (error instanceof TurnInProgressError) return undefined;
        throw error;
      });
    if (!held) return;
    if (this.stopped) return held.release();
    const leave = new AbortController();
    const signal = AbortSignal.any([held.fence.signal, leave.signal]);
    const work = this.workOn({ threadId, fence: { ...held.fence, signal } })
      .catch((error: unknown) => onEvent?.({ type: "error", error }))
      .finally(async () => {
        await held.release();
        this.running.delete(threadId);
        this.wake();
      });
    this.running.set(threadId, { held, leave, work });
  }

  private pause(): Promise<void> {
    return new Promise((resolve) => {
      const timer = this.clock.setTimeout(() => resolve(), this.config.pollMs ?? DEFAULT_POLL_MS);
      this.wake = () => {
        timer.clear();
        resolve();
      };
    });
  }

  private async workOn(params: { threadId: string; fence: TurnFence }): Promise<void> {
    const { threadId, fence } = params;
    const { inbox, onEvent } = this.config;
    while (!this.stopped && !fence.signal.aborted) {
      const item = await inbox.next({ threadId });
      if (!item) return;
      onEvent?.({ type: "turn-started", item });
      const outcome = await this.turn({ item, fence });
      if (outcome === "later" || outcome === "locked") await this.retry({ item, outcome });
      if (outcome === "lost" || outcome === "later" || outcome === "locked") {
        onEvent?.({ type: "turn-lost", item });
        return;
      }
      if (outcome === "held") {
        await inbox.hold({ id: item.id });
      } else {
        await inbox.done({ id: item.id });
        if (outcome !== "waiting" && outcome !== "blocked" && outcome !== "refused") {
          await inbox.releaseHeld({ threadId });
        }
      }
      onEvent?.({ type: "turn-ended", item, outcome });
    }
  }

  private async retry(params: { item: InboxItem; outcome: "later" | "locked" }): Promise<void> {
    const { inbox, retryMs = DEFAULT_RETRY_MS } = this.config;
    const { id, attempts } = params.item;
    if (params.outcome === "locked") {
      await inbox.retry({ id, delayMs: retryMs, uncounted: true });
    } else {
      const delayMs = Math.min(MAX_RETRY_MS, retryMs * 2 ** (attempts - 1));
      await inbox.retry({ id, delayMs });
    }
  }

  /** `lost`: another host has the thread. `later`: try again. `locked`: another run is not over yet. */
  private async turn(params: {
    item: InboxItem;
    fence: TurnFence;
  }): Promise<ChannelOutcome["type"] | "lost" | "later" | "locked"> {
    const { item, fence } = params;
    const { inbox, channel, maxAttempts = DEFAULT_MAX_ATTEMPTS, onEvent } = this.config;
    const { signal: lost } = fence;
    const stop = new AbortController();
    const stopPoll = this.clock.setInterval(() => {
      inbox.stopRequested({ id: item.id }).then(
        (requested) => requested && stop.abort(new Error("Stopped by the user")),
        () => {},
      );
    }, this.config.pollMs ?? DEFAULT_POLL_MS);
    let turn: ChannelTurn | undefined;
    try {
      turn = await channel.open({
        item,
        inbox,
        saveState: (state) => inbox.saveState({ id: item.id, state }),
      });
      if (item.outcome) {
        await turn.end(item.outcome);
        return item.outcome.type;
      }
      let outcome: ChannelOutcome;
      try {
        if (item.attempts > maxAttempts) {
          throw new Error("This message keeps taking its worker down.");
        }
        outcome = (await inbox.stopRequested({ id: item.id }))
          ? { type: "stopped" }
          : await this.run({ item, turn, fence, stop: stop.signal });
      } catch (error) {
        if (lost.aborted) return "lost";
        if (stop.signal.aborted) outcome = { type: "stopped" };
        else {
          // The run lock of a dead host can outlive its lease for a moment.
          if (isLocked(error)) return "locked";
          onEvent?.({ type: "error", error, item });
          outcome = { type: "failed", error };
        }
      }
      if (lost.aborted) return "lost";
      // A held notice gets its turn later. Any other turn is over, whatever becomes of the answer.
      if (outcome.type !== "held") await inbox.saveOutcome({ id: item.id, outcome });
      await turn.end(outcome);
      return outcome.type;
    } catch (error) {
      if (lost.aborted) return "lost";
      onEvent?.({ type: "error", error, item });
      // The channel does not answer. A finished turn is not run again: its outcome is saved.
      return item.attempts < maxAttempts ? "later" : "failed";
    } finally {
      stopPoll.clear();
      turn?.close?.();
    }
  }

  private async run(params: {
    item: InboxItem;
    turn: ChannelTurn;
    fence: TurnFence;
    stop: AbortSignal;
  }): Promise<ChannelOutcome> {
    const { item, turn, fence, stop } = params;
    const { agent, namespaceId, onEvent } = this.config;
    const notice = item.kind === "notice" ? (item.payload as HostNotice) : undefined;
    const input: ChannelInput | null = notice
      ? { type: "message", task: notice.text, from: notice.startedBy ?? "" }
      : turn.input;
    if (!input) return { type: "ignored" };
    const from = input.type === "message" ? input.from : "";
    const thread = await agent.thread(item.threadId, {
      namespaceId,
      // A decision continues a turn that has its own.
      ...(from !== "" && { securityContext: { actor: { kind: "user" as const, id: from } } }),
    });
    const options = { fence, signal: stop };
    let run: AgentRunOutput;
    if (input.type === "decision") {
      const { toolCallId, approved, by } = input;
      const open = (await thread.pendingApprovals?.()) ?? [];
      const approval = open.find((candidate) => candidate.toolCallId === toolCallId);
      // On a later attempt it may be decided already, with the turn still to finish.
      if (!approval && item.attempts === 1) return { type: "ignored" };
      if (approval && !(await this.mayDecide({ by, threadId: item.threadId, approval }))) {
        return { type: "refused", by };
      }
      await turn.decided?.().catch((error: unknown) => onEvent?.({ type: "error", error, item }));
      run = thread.resumeStream!(toolCallId, { approved, by }, options);
    } else {
      // The same key on every attempt continues the turn instead of starting another.
      run = thread.stream({ task: input.task }, { ...options, turnKey: item.id });
    }

    const approvals: ApprovalRequest[] = [];
    const text = run.text.then(
      (value) => ({ value }),
      (error: unknown) => ({ error }),
    );
    for await (const event of run.fullStream as AsyncIterable<AgentEvent>) {
      turn.onEvent?.(event);
      if (event.type === "approval-requested") {
        const { toolCallId, toolName, input: toolInput } = event;
        approvals.push({ toolCallId, toolName, input: toolInput });
      }
    }
    const result = await text;
    if (stop.aborted) return { type: "stopped" };
    if (approvals.length > 0) return { type: "waiting", approvals };
    if ("error" in result) {
      if (isLocked(result.error)) throw result.error;
      // An earlier turn waits for a decision. This one did not start.
      if (result.error instanceof ThreadAwaitingApprovalError) {
        return { type: notice ? "held" : "blocked" };
      }
      const waiting = (await thread.pendingApprovals?.()) ?? [];
      if (waiting.length === 0) throw result.error;
      return { type: "waiting", approvals: waiting };
    }
    return { type: "answered", text: result.value, finishReason: await run.finishReason };
  }

  private mayDecide(params: {
    by: string;
    threadId: string;
    approval: ApprovalRequest;
  }): boolean | Promise<boolean> {
    return this.config.mayDecide?.(params) ?? true;
  }
}

interface RunningThread {
  readonly held: HeldTurnLease;
  /** Ends the turn as if the lease was lost. */
  readonly leave: AbortController;
  readonly work: Promise<void>;
}

/** For `AgentJobWorker.report`: the end of a job becomes a message in its thread, once. */
export function reportJobsTo(inbox: AgentInbox): (job: AgentJob) => Promise<void> {
  return async (job) => {
    const notice: HostNotice = {
      text: `[Message from the system, not from a person]\n${describeJob(job)}`,
      startedBy: job.startedBy,
    };
    await inbox.add({
      id: `${job.id}:ended`,
      threadId: job.thread.threadId,
      kind: "notice",
      payload: notice,
    });
  };
}

function isLocked(error: unknown): boolean {
  for (let cause = error; cause instanceof Error; cause = cause.cause) {
    if (cause instanceof WorkflowLockError || cause instanceof ApprovalNotReadyError) return true;
  }
  return false;
}
