import { createHash } from "node:crypto";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import { z } from "zod";
import type { AgentAbility } from "../ability/ability.ts";
import { callKey, threadOf } from "../ability/tool-thread.ts";
import type { FileThread } from "../files/types.ts";
import { tool, type AgentTool } from "../tool.ts";
import type { AgentJob, AgentJobStore, NewAgentJob } from "./types.ts";

const DEFAULT_WAIT_MS = 10_000;
const POLL_MS = 500;

export interface AgentJobsConfig {
  readonly store: AgentJobStore;
  /**
   * How long a tool that starts a job waits for its end before it lets the
   * model go on. Default 10 seconds.
   */
  readonly waitMs?: number;
  /** Most the jobs of one conversation may cost together. Default: no limit. */
  readonly threadBudgetUsd?: number;
  readonly clock?: WallClock;
}

/**
 * Background work of a conversation. The model sees and cancels it with these
 * tools; other abilities start it with `start`. An `AgentJobWorker` runs it
 * and tells the conversation about its end.
 */
export class AgentJobs implements AgentAbility {
  readonly name = "Background jobs";
  readonly instructions =
    "Some work takes long and runs as a job: it goes on after your turn. You get a message in this " +
    "conversation when it ends, so do not wait or poll for it. Say what you started, and finish " +
    "your turn when nothing else is left to do.";
  readonly tools: ReadonlyArray<AgentTool>;
  readonly store: AgentJobStore;
  private readonly config: AgentJobsConfig;
  private readonly clock: WallClock;

  constructor(config: AgentJobsConfig) {
    this.config = config;
    this.store = config.store;
    this.clock = config.clock ?? SystemWallClock;
    this.tools = [
      tool({
        name: "list_jobs",
        description: "List the background jobs of this conversation, newest first.",
        idempotent: true,
        parameters: z.object({}),
        execute: async (_, ctx) => {
          const jobs = await this.store.list({ thread: threadOf(ctx), limit: 20 });
          return jobs.length === 0 ? "There are no jobs." : jobs.map(describeJob).join("\n\n");
        },
      }),
      tool({
        name: "cancel_job",
        description: "Stop a background job. What it finished before stays.",
        idempotent: true,
        parameters: z.object({ job: z.string().min(1).describe("Id of the job") }),
        execute: async ({ job: shortId }, ctx) => {
          const jobs = await this.store.list({ thread: threadOf(ctx) });
          const job = jobs.find((candidate) => candidate.id === shortId);
          if (!job) return `This conversation has no job ${shortId}.`;
          return (await this.store.cancel({ id: job.id }))
            ? `Job ${job.id} is being cancelled.`
            : `Job ${job.id} had ended before: ${job.status}.`;
        },
      }),
    ] as AgentTool[];
  }

  /** The id of the job that a tool call starts: the same when the call is repeated. */
  idFor(ctx: Parameters<typeof callKey>[0]): string {
    const { namespaceId } = threadOf(ctx);
    const key = JSON.stringify([namespaceId, callKey(ctx)]);
    return `job-${createHash("sha256").update(key).digest("hex").slice(0, 12)}`;
  }

  /** Start a job and wait a moment for it. Gives the text for the model. */
  async start(params: {
    readonly job: NewAgentJob;
    readonly signal?: AbortSignal;
  }): Promise<string> {
    const { job, signal } = params;
    const { threadBudgetUsd, waitMs = DEFAULT_WAIT_MS } = this.config;
    const created = await this.store.create({
      job,
      ...(threadBudgetUsd !== undefined && { threadBudgetUsd }),
    });
    if (created === "over_budget") {
      const spent = await this.store.cost({ thread: job.thread });
      return (
        `Not started: it may cost ${usd(job.maxCostUsd ?? 0)}, and this conversation has used or ` +
        `set aside ${usd(spent)} of its ${usd(threadBudgetUsd!)}. Tell the user.`
      );
    }
    const deadline = this.clock.currentTimeMs() + waitMs;
    for (;;) {
      const current = await this.store.get({ id: job.id });
      if (current && current.status !== "queued" && current.status !== "running") {
        await this.store.markReported({ id: job.id });
        return describeJob(current);
      }
      if (this.clock.currentTimeMs() >= deadline) {
        return `Started job ${job.id}. It goes on in the background; you get a message when it ends.`;
      }
      await new Promise<void>((resolve) => this.clock.setTimeout(() => resolve(), POLL_MS));
      signal?.throwIfAborted();
    }
  }

  /** What the jobs of a thread cost, running ones at their most. */
  cost(thread: FileThread): Promise<number> {
    return this.store.cost({ thread });
  }
}

/** A job as text for the model: in tool results, and in the message about its end. */
export function describeJob(job: AgentJob): string {
  const running = job.status === "running" || job.status === "queued";
  const cost = job.costUsd > 0 ? `, ${running ? "up to " : ""}${usd(job.costUsd)}` : "";
  const head = `Job ${job.id} "${job.title}": ${job.status}${cost}.`;
  return job.result ? `${head}\n${job.result}` : head;
}

function usd(amount: number): string {
  return `$${amount.toFixed(amount < 1 ? 3 : 2)}`;
}
