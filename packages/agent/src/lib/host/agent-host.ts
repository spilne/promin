import { SystemWallClock, WorkflowLockError, type WallClock } from "@promin/workflow";
import type { Agent, AgentEvent, AgentRunOutput } from "../agent/types.ts";
import { describeJob } from "../jobs/jobs-ability.ts";
import type { AgentJob } from "../jobs/types.ts";
import {
  TurnInProgressError,
  type AgentTurnGate,
  type HeldTurnLease,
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

export type AgentHostEvent =
  | { readonly type: "turn-started"; readonly item: InboxItem }
  | { readonly type: "turn-ended"; readonly item: InboxItem; readonly outcome: string }
  | { readonly type: "turn-lost"; readonly item: InboxItem }
  | { readonly type: "error"; readonly error: unknown; readonly item?: InboxItem };

export interface AgentHostConfig {
  readonly agent: Agent;
  readonly namespaceId: string;
  readonly channel: AgentChannel;
  readonly inbox: AgentInbox;
  /** Its lease store must be shared by all hosts of the agent. */
  readonly gate: AgentTurnGate;
  /** Unique among the running hosts. */
  readonly ownerId: string;
  /** Threads this host works on at the same time. Default 4. */
  readonly concurrency?: number;
  /** Attempts at an item before it is given up. Default 10. */
  readonly maxAttempts?: number;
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
  private readonly running = new Map<string, { held: HeldTurnLease; work: Promise<void> }>();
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
   * Let go of every thread at once, for a process that ends now. Exit right
   * after it: another host takes the turns over.
   */
  async handOver(): Promise<void> {
    this.stopped = true;
    this.wake();
    await Promise.all([...this.running.values()].map(({ held }) => held.release()));
  }

  private async poll(): Promise<void> {
    const { inbox, gate, namespaceId, ownerId, concurrency = 4 } = this.config;
    while (!this.stopped) {
      try {
        // More than fit, because others may hold the first ones.
        for (const threadId of await inbox.waitingThreads({ limit: concurrency * 10 })) {
          if (this.stopped || this.running.size >= concurrency) break;
          if (this.running.has(threadId)) continue;
          const held = await gate
            .hold({ key: { namespaceId, threadId }, ownerId, policy: "strict" })
            .catch((error: unknown) => {
              if (error instanceof TurnInProgressError) return undefined;
              throw error;
            });
          if (!held) continue;
          const work = this.workOn({ threadId, held })
            .catch((error: unknown) => this.config.onEvent?.({ type: "error", error }))
            .finally(async () => {
              await held.release();
              this.running.delete(threadId);
              this.wake();
            });
          this.running.set(threadId, { held, work });
        }
      } catch (error) {
        this.config.onEvent?.({ type: "error", error });
      }
      if (!this.stopped) await this.pause();
    }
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

  private async workOn(params: { threadId: string; held: HeldTurnLease }): Promise<void> {
    const { threadId, held } = params;
    const { inbox, onEvent } = this.config;
    while (!this.stopped && !held.fence.signal.aborted) {
      const item = await inbox.next({ threadId });
      if (!item) return;
      onEvent?.({ type: "turn-started", item });
      const outcome = await this.turn({ item, held });
      if (outcome === "lost" || outcome === "later") {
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

  /** `lost`: another host has the thread. `later`: try again. */
  private async turn(params: {
    item: InboxItem;
    held: HeldTurnLease;
  }): Promise<ChannelOutcome["type"] | "lost" | "later"> {
    const { item, held } = params;
    const { inbox, channel, maxAttempts = DEFAULT_MAX_ATTEMPTS, onEvent } = this.config;
    const { signal: lost } = held.fence;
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
      let outcome: ChannelOutcome;
      try {
        if (item.attempts > maxAttempts) {
          throw new Error("This message keeps taking its worker down.");
        }
        outcome = (await inbox.stopRequested({ id: item.id }))
          ? { type: "stopped" }
          : await this.run({ item, turn, held, stop: stop.signal });
      } catch (error) {
        if (lost.aborted) return "lost";
        if (stop.signal.aborted) outcome = { type: "stopped" };
        else {
          onEvent?.({ type: "error", error, item });
          // The run lock of a dead host can outlive its lease for a moment.
          if (isLocked(error) && item.attempts < maxAttempts) return "later";
          outcome = { type: "failed", error };
        }
      }
      if (lost.aborted) return "lost";
      await turn.end(outcome);
      return outcome.type;
    } catch (error) {
      if (lost.aborted) return "lost";
      onEvent?.({ type: "error", error, item });
      // The channel does not answer. A finished turn is not run again: its key is known.
      return item.attempts < maxAttempts ? "later" : "failed";
    } finally {
      stopPoll.clear();
      turn?.close?.();
    }
  }

  private async run(params: {
    item: InboxItem;
    turn: ChannelTurn;
    held: HeldTurnLease;
    stop: AbortSignal;
  }): Promise<ChannelOutcome> {
    const { item, turn, held, stop } = params;
    const { agent, namespaceId } = this.config;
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
    const open = (await thread.pendingApprovals?.()) ?? [];
    const options = { fence: held.fence, signal: stop };
    let run: AgentRunOutput;
    if (input.type === "decision") {
      const { toolCallId, approved, by } = input;
      const approval = open.find((candidate) => candidate.toolCallId === toolCallId);
      // On a later attempt it may be decided already, with the turn still to finish.
      if (!approval && item.attempts === 1) return { type: "ignored" };
      if (approval && !(await this.mayDecide({ by, threadId: item.threadId, approval }))) {
        return { type: "refused", by };
      }
      await turn.decided?.();
      run = thread.resumeStream!(toolCallId, { approved, by }, options);
    } else {
      if (notice && open.length > 0 && item.attempts === 1) return { type: "held" };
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
      const waiting = (await thread.pendingApprovals?.()) ?? [];
      if (waiting.length === 0) throw result.error;
      if (open.length > 0 && input.type === "message") return { type: "blocked" };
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
    if (cause instanceof WorkflowLockError) return true;
  }
  return false;
}
