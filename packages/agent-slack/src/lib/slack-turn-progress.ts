import type { AgentEvent, ToolCall } from "@promin/agent";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import type { SlackBlock, SlackClient, SlackThread } from "./slack-client.ts";

/** `chat.update` allows about 50 calls a minute, shared by every running turn. */
const DEFAULT_UPDATE_INTERVAL_MS = 3_000;
/** Slack ends a `processing` session after an hour without a new status. */
const DEFAULT_KEEP_ALIVE_MS = 20 * 60 * 1000;
const MAX_PLAN_TASKS = 50;
const MAX_TITLE_LENGTH = 150;

export type SlackTurnOutcome = "done" | "waiting" | "stopped" | "failed";

export interface SlackTurnProgressConfig {
  readonly client: SlackClient;
  readonly thread: SlackThread;
  /** Names a session this turn creates. */
  readonly sessionTitle?: string;
  /**
   * One line about a tool call, for everybody in the channel. Default: the
   * tool's name. A description made from the input may show what is in it.
   */
  readonly describe?: (call: ToolCall) => string;
  /** The progress message of an earlier attempt at this turn, to go on with it. */
  readonly messageTs?: string;
  /** Called once with the new progress message; store it to pass as `messageTs`. */
  readonly onMessage?: (message: { readonly ts: string }) => void | Promise<void>;
  /** A Slack call failed. Showing progress never fails the turn itself. */
  readonly onError?: (error: unknown) => void;
  readonly updateIntervalMs?: number;
  readonly keepAliveMs?: number;
  readonly clock?: WallClock;
}

interface Task {
  readonly id: string;
  readonly title: string;
  status: "in_progress" | "complete" | "error";
}

/**
 * Shows one agent turn in its Slack thread: that the agent is working, and
 * each tool call as it starts and ends.
 *
 * The calls are one plan block, edited in place. Slack's streaming ends after
 * ten minutes, which a coding task outlasts. A turn without tool calls posts
 * nothing here; Slack's own "Working..." covers it.
 */
export class SlackTurnProgress {
  private readonly config: SlackTurnProgressConfig;
  private readonly clock: WallClock;
  private readonly tasks = new Map<string, Task>();
  private messageTs: string | undefined;
  private outcome: SlackTurnOutcome | undefined;
  private keepAlive: { clear(): void } | undefined;
  private timer: { clear(): void } | undefined;
  private writing: Promise<void> = Promise.resolve();
  private lastWriteAt = Number.NEGATIVE_INFINITY;

  constructor(config: SlackTurnProgressConfig) {
    this.config = config;
    this.clock = config.clock ?? SystemWallClock;
    this.messageTs = config.messageTs;
  }

  async start(): Promise<void> {
    this.keepAlive = this.clock.setInterval(
      () => void this.setStatus("processing"),
      this.config.keepAliveMs ?? DEFAULT_KEEP_ALIVE_MS,
    );
    await this.setStatus("processing");
  }

  /** Feed it every event of the run's `fullStream`. */
  handle(event: AgentEvent): void {
    if (this.outcome !== undefined) return;
    if (event.type === "tool-call") {
      if (this.tasks.has(event.call.id)) return;
      this.tasks.set(event.call.id, {
        id: event.call.id,
        title: this.title(event.call),
        status: "in_progress",
      });
    } else if (event.type === "tool-result") {
      const task = this.tasks.get(event.result.toolCallId);
      if (!task) return;
      task.status = event.result.failed ? "error" : "complete";
    } else {
      return;
    }
    this.schedule();
  }

  /** Show the end of the turn and hand the thread back to the user. */
  async finish(outcome: SlackTurnOutcome): Promise<void> {
    if (this.outcome !== undefined) return;
    this.outcome = outcome;
    this.keepAlive?.clear();
    this.timer?.clear();
    this.timer = undefined;
    for (const task of this.tasks.values()) {
      if (task.status === "in_progress" && outcome !== "waiting") {
        task.status = outcome === "done" ? "complete" : "error";
      }
    }
    await this.write();
    await this.setStatus(outcome === "waiting" ? "suspended" : "active");
  }

  /** Stop without a word: another worker shows this turn now. */
  abandon(): void {
    this.outcome ??= "stopped";
    this.keepAlive?.clear();
    this.timer?.clear();
  }

  private title(call: ToolCall): string {
    let title: string | undefined;
    try {
      title = this.config.describe?.(call);
    } catch (error) {
      this.config.onError?.(error);
    }
    const line = (title || call.name).replace(/\s+/g, " ").trim();
    return line.length > MAX_TITLE_LENGTH ? `${line.slice(0, MAX_TITLE_LENGTH - 1)}…` : line;
  }

  /** At most one write per interval, always of the newest state. */
  private schedule(): void {
    if (this.timer) return;
    const interval = this.config.updateIntervalMs ?? DEFAULT_UPDATE_INTERVAL_MS;
    const wait = Math.max(0, this.lastWriteAt + interval - this.clock.currentTimeMs());
    this.timer = this.clock.setTimeout(() => {
      this.timer = undefined;
      void this.write();
    }, wait);
  }

  private write(): Promise<void> {
    this.writing = this.writing.then(async () => {
      if (this.tasks.size === 0) return;
      this.lastWriteAt = this.clock.currentTimeMs();
      const { client, thread } = this.config;
      const message = this.render();
      try {
        if (this.messageTs !== undefined) {
          await client.updateMessage({ channel: thread.channel, ts: this.messageTs, ...message });
          return;
        }
        const { ts } = await client.postMessage({ thread, ...message });
        this.messageTs = ts;
        await this.config.onMessage?.({ ts });
      } catch (error) {
        this.config.onError?.(error);
      }
    });
    return this.writing;
  }

  private render(): { text: string; blocks: SlackBlock[] } {
    const all = [...this.tasks.values()];
    const steps = `${all.length} step${all.length === 1 ? "" : "s"}`;
    const title = {
      working: "Working",
      done: `Done in ${steps}`,
      waiting: `Waiting for you after ${steps}`,
      stopped: `Stopped after ${steps}`,
      failed: `Failed after ${steps}`,
    }[this.outcome ?? "working"];
    const hidden = all.length > MAX_PLAN_TASKS ? all.length - MAX_PLAN_TASKS + 1 : 0;
    const shown = all.slice(hidden).map((task) => ({
      task_id: task.id,
      title: task.title,
      status: task.status,
    }));
    const earlier = { task_id: "earlier", title: `${hidden} earlier steps`, status: "complete" };
    return {
      text: title,
      blocks: [{ type: "plan", title, tasks: hidden > 0 ? [earlier, ...shown] : shown }],
    };
  }

  private async setStatus(status: "processing" | "active" | "suspended"): Promise<void> {
    const { client, thread, sessionTitle } = this.config;
    try {
      await client.setSessionStatus({
        thread,
        status,
        ...(sessionTitle && { title: sessionTitle }),
      });
    } catch (error) {
      this.config.onError?.(error);
    }
  }
}
