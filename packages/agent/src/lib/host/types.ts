import type { AgentEvent, FinishReason } from "../agent/types.ts";
import type { MessageContent } from "../content-part.ts";

/** Something the agent has to deal with in one thread, in the order it came. */
export interface InboxItem {
  readonly id: string;
  readonly threadId: string;
  /** `event`: from the channel. `notice`: from the host, such as the end of a job. */
  readonly kind: "event" | "notice";
  /** JSON: what the channel stored, or a `HostNotice`. */
  readonly payload: unknown;
  /** Times it was taken, this one included. */
  readonly attempts: number;
  /** What the channel noted about it, for a later attempt. */
  readonly state: unknown;
  /** How its turn ended, once it did. A later attempt only has to tell people. */
  readonly outcome: ChannelOutcome | null;
}

export interface HostNotice {
  /** For the model. */
  readonly text: string;
  /** Whose request led to it: the turn runs with that person's access. */
  readonly startedBy: string | null;
}

/**
 * Durable queue in front of an agent, for one namespace. Whoever holds the
 * lease of a thread works through its items one by one, so a follow-up waits
 * for the turn before it and any worker can go on with what another one left.
 */
export interface AgentInbox {
  /** `false` when the id is known: channels deliver more than once. */
  add(item: {
    readonly id: string;
    readonly threadId: string;
    readonly payload: unknown;
    readonly kind?: "event" | "notice";
  }): Promise<boolean>;
  /** Ask to stop what was sent to the thread before this moment. */
  requestStop(params: { readonly id: string; readonly threadId: string }): Promise<void>;
  stopRequested(params: { readonly id: string }): Promise<boolean>;
  /**
   * Threads whose oldest open item can be worked on, the longest waiting
   * first. `offset` skips that many.
   */
  waitingThreads(params: { readonly limit: number; readonly offset?: number }): Promise<string[]>;
  /** The oldest open item. It stays open until `done`. `null` while it waits for its `retry`. */
  next(params: { readonly threadId: string }): Promise<InboxItem | null>;
  saveState(params: { readonly id: string; readonly state: unknown }): Promise<void>;
  /** JSON of it is kept, so an error in it becomes text. */
  saveOutcome(params: { readonly id: string; readonly outcome: ChannelOutcome }): Promise<void>;
  /**
   * Give the item again after `delayMs`, measured on the clock of the inbox.
   * What came after it waits too. `uncounted`: this was no attempt.
   */
  retry(params: {
    readonly id: string;
    readonly delayMs: number;
    readonly uncounted?: boolean;
  }): Promise<void>;
  /** Set an item aside until `releaseHeld`. It does not count as an attempt. */
  hold(params: { readonly id: string }): Promise<void>;
  releaseHeld(params: { readonly threadId: string }): Promise<void>;
  done(params: { readonly id: string }): Promise<void>;
  /** Events that were dealt with, newest first. */
  handled(params: { readonly threadId: string; readonly limit: number }): Promise<InboxItem[]>;
}

/** What an event asks for. */
export type ChannelInput =
  | {
      readonly type: "message";
      readonly task: MessageContent;
      /** Who sent it, as access rules know them. */
      readonly from: string;
    }
  | {
      readonly type: "decision";
      readonly toolCallId: string;
      readonly approved: boolean;
      readonly by: string;
    };

export interface ApprovalRequest {
  readonly toolCallId: string;
  readonly toolName: string;
  readonly input: unknown;
}

/** How a turn ended, for the people in the thread. */
export type ChannelOutcome =
  | { readonly type: "answered"; readonly text: string; readonly finishReason: FinishReason }
  /** The turn goes on when a person has decided. */
  | { readonly type: "waiting"; readonly approvals: ReadonlyArray<ApprovalRequest> }
  /** A message came while an earlier turn waits for a decision. It was not worked on. */
  | { readonly type: "blocked" }
  /** The person may not decide this. The approval stays open. */
  | { readonly type: "refused"; readonly by: string }
  | { readonly type: "stopped" }
  | { readonly type: "failed"; readonly error: unknown }
  /** A notice that waits until the open approval is decided. It comes again. */
  | { readonly type: "held" }
  /** There was nothing to do, such as a second click on a button. */
  | { readonly type: "ignored" };

/** One turn as people see it. */
export interface ChannelTurn {
  /** What the event asks for; `null` for a notice, or an event without a request. */
  readonly input: ChannelInput | null;
  /** The decision counts now. A failure is reported, and the turn goes on. */
  readonly decided?: () => Promise<void>;
  /** Every event of the run, to show progress. Must not throw. */
  readonly onEvent?: (event: AgentEvent) => void;
  /** Tell people. Not called when another worker took the thread over. */
  readonly end: (outcome: ChannelOutcome) => Promise<void>;
  /** Always called last: free timers and connections. */
  readonly close?: () => void;
}

/** Where people talk to the agent: Slack, a web chat, a ticket system. */
export interface AgentChannel {
  /**
   * Read an item and show that work on it starts. It is called again for a
   * later attempt, with what was given to `saveState`.
   */
  open(params: {
    readonly item: InboxItem;
    readonly inbox: AgentInbox;
    readonly saveState: (state: unknown) => Promise<void>;
  }): Promise<ChannelTurn>;
}
