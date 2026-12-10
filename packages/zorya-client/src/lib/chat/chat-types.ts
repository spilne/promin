// ---------------------------------------------------------------------------
// Wire types of the Zorya agent thread routes, as the chat client returns
// them, and the typed events of a streamed turn.
// ---------------------------------------------------------------------------

import type { Message } from "@promin/agent/browser";

/** Token accounting of a turn. */
export interface ChatUsage {
  readonly inputTokens: number;
  readonly outputTokens: number;
  readonly cacheReadTokens?: number;
  readonly cacheWriteTokens?: number;
}

/**
 * Why a turn ended: `stop`, `tool_use`, `length`, `max_steps`,
 * `budget_exceeded`, `output_invalid`, `stalled`, `cancelled` or `error`.
 */
export type ChatFinishReason = string;

/** A thread in a listing. */
export interface ChatThreadSummary {
  readonly id: string;
  readonly resourceId: string | null;
  readonly title: string | null;
  readonly metadata: Readonly<Record<string, unknown>>;
  /** Unix ms; null while active. */
  readonly archivedAt: number | null;
  readonly messageCount: number;
  /** Unix ms. */
  readonly lastActiveAt: number;
  /** Unix ms. */
  readonly createdAt: number;
}

/** One page of the caller's threads. */
export interface ChatThreadPage {
  readonly threads: ReadonlyArray<ChatThreadSummary>;
  /** Pass as `cursor` for the next page; absent on the last page. */
  readonly nextCursor?: string;
}

/** A tool approval a thread's turn waits for. */
export interface ChatApproval {
  readonly toolCallId: string;
  readonly toolName: string;
  readonly input: unknown;
  /** Elevated approvals need an approver other than the requester. */
  readonly elevated: boolean | null;
  /** Unix ms. */
  readonly requestedAt: number;
  /** Unix ms; null when it never expires. */
  readonly expiresAt: number | null;
  /** `pending`, or a decision that has not reached the turn yet (decide again to finish). */
  readonly status: "pending" | "approved" | "rejected" | "expired";
}

/** One thread: its title, metadata and the approvals its turns wait for. */
export interface ChatThread {
  readonly threadId: string;
  readonly resourceId: string | null;
  readonly title: string | null;
  readonly metadata: Readonly<Record<string, unknown>>;
  readonly approvals: ReadonlyArray<ChatApproval>;
}

/** A created (or already existing) thread. */
export interface CreatedChatThread extends ChatThread {
  /** False when the caller already owned a thread of that id. */
  readonly isNew: boolean;
  /** Set when the scope was resolved from `ownerId`. */
  readonly instanceId?: string;
}

/** One page of a thread's messages, oldest first. */
export interface ChatMessagePage {
  readonly threadId: string;
  readonly messages: ReadonlyArray<Message>;
  /**
   * The sequence number of the first message after this page, when the
   * page was read forward (`fromSeq`) and was full. Messages are numbered
   * 1, 2, 3, … per thread.
   */
  readonly nextFromSeq?: number;
}

/** A non-streamed turn: its answer, or the approvals it suspended on. */
export type ChatTurnResult =
  | {
      readonly kind: "completed";
      readonly threadId: string;
      readonly isNew: boolean;
      readonly text: string;
      readonly finishReason: ChatFinishReason;
      readonly usage: ChatUsage;
      readonly instanceId?: string;
    }
  | {
      readonly kind: "suspended";
      readonly threadId: string;
      readonly approvals: ReadonlyArray<ChatApproval>;
      readonly instanceId?: string;
    };

/** Fields every streamed event carries. */
interface ChatEventBase {
  /** The event's id, `<turnId>:<seq>` — resume after it with `resumeTurn({ lastEventId })`. */
  readonly eventId?: string;
}

/** A streamed turn's events. */
export type ChatTurnEvent =
  | (ChatEventBase & {
      /** The turn started (or was attached to): its ids. */
      readonly type: "turn-start";
      readonly threadId: string;
      readonly turnId?: string;
      readonly isNew?: boolean;
      readonly instanceId?: string;
    })
  | (ChatEventBase & {
      readonly type: "text-delta";
      readonly delta: string;
      /** The delta's sequence number, the one a `reset` refers to. */
      readonly seq?: number;
    })
  | (ChatEventBase & {
      /** Recovery restarted an unfinished model call: drop the deltas from `fromSeq` on. */
      readonly type: "reset";
      readonly fromSeq: number;
    })
  | (ChatEventBase & {
      readonly type: "tool-call";
      readonly toolCallId: string;
      readonly toolName: string;
      readonly input: unknown;
    })
  | (ChatEventBase & {
      readonly type: "tool-result";
      readonly toolCallId: string;
      readonly toolName: string;
      /** The result as the model saw it (a structured output is JSON text). */
      readonly content: string;
      readonly failed: boolean;
      /**
       * Resources the call changed, as the tool declares them (`affects`):
       * refresh what the UI shows of them. Absent when it declares none.
       */
      readonly affects?: ReadonlyArray<string>;
      /**
       * What the UI should do now, as the tool declares it (`clientEffects`):
       * open a record, apply a filter. `type` and the other fields are the
       * host's own contract. Absent when the tool declares none.
       */
      readonly effects?: ReadonlyArray<
        { readonly type: string } & Readonly<Record<string, unknown>>
      >;
    })
  | (ChatEventBase & {
      /** A tool call waits for a decision (`decideApproval`). */
      readonly type: "approval-required";
      readonly toolCallId: string;
      readonly toolName: string;
      readonly input: unknown;
    })
  | (ChatEventBase & {
      /** A knowledge source failed; the turn went on without it. */
      readonly type: "retriever-failed";
      readonly bindingId: string;
      readonly timedOut: boolean;
    })
  | (ChatEventBase & {
      /** The turn's token accounting; sent right before `done`. */
      readonly type: "usage";
      readonly usage: ChatUsage;
    })
  | (ChatEventBase & {
      /** The turn stopped to wait for approvals: decide them to resume it. */
      readonly type: "suspended";
      readonly approvals: ReadonlyArray<{ readonly toolCallId: string; readonly toolName: string }>;
    })
  | (ChatEventBase & {
      readonly type: "done";
      readonly text: string;
      readonly finishReason: ChatFinishReason;
      readonly usage: ChatUsage;
    })
  | (ChatEventBase & {
      /**
       * The turn failed, or its stream could not go on: `error` is a code
       * (`stream_failed`, `slow_consumer`, `replay_unavailable`,
       * `connection_lost`, `approval_expired`, …); `message` the turn's
       * failure text when the server sent one.
       */
      readonly type: "error";
      readonly error: string;
      readonly message?: string;
      readonly requestId?: string;
    });

// ---------------------------------------------------------------------------
// The chat endpoint (`POST /api/agents/:id/chat`): what its AI SDK UI
// message stream carries besides the standard chunks. Type an AI SDK chat
// with them: `UIMessage<ChatStreamMetadata, { [APPROVAL_REQUIRED_DATA]: ChatApprovalRequiredData }>`.
// ---------------------------------------------------------------------------

/** Name of the data part that lists a turn's pending approvals (its part type is `data-approval-required`). */
export const APPROVAL_REQUIRED_DATA = "approval-required";

/** `data` of the approval-required part; its `approvals` is empty once they are decided. */
export interface ChatApprovalRequiredData {
  readonly threadId?: string;
  readonly turnId?: string;
  readonly approvals: ReadonlyArray<{
    readonly toolCallId: string;
    readonly toolName: string;
    readonly input?: unknown;
  }>;
}

/** `messageMetadata` of the stream's `start` and `finish` chunks. */
export interface ChatStreamMetadata {
  readonly threadId?: string;
  readonly turnId?: string;
  /** The turn's own finish reason (`finish` only), e.g. `max_steps` or `budget_exceeded`. */
  readonly finishReason?: ChatFinishReason;
  readonly usage?: ChatUsage;
}

/** Event types after which a turn's stream has nothing more to say. */
export const TERMINAL_CHAT_EVENTS: ReadonlySet<ChatTurnEvent["type"]> = new Set([
  "done",
  "suspended",
  "error",
]);
