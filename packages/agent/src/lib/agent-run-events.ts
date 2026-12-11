// ---------------------------------------------------------------------------
// The wire contract of an agent run's event log: how a worker numbers the
// `SessionEvent`s of a run it drives, sends them live and persists them in
// the run's workflow stream, and how a reader orders and de-duplicates
// them.
//
// Each drive of a run (its start, and each resume: after a crash, a
// takeover by another worker or a suspension) is an epoch, stamped with
// the driver's clock when it starts; its events are numbered from 0. An
// event is identified by `(epoch, seq)`, which orders a run's events across
// drives, whichever worker drove them: a takeover waits for the run lock's
// lease to expire, longer than any sane clock skew between hosts.
//
// Persisted: the non-transient events (turn, LLM call, tool and approval
// lifecycle), in batches. Transient ones (token deltas, tool progress) are
// live only: a reader that joins late sees the structure and the answers,
// not each token.
// ---------------------------------------------------------------------------

import type { SessionEvent } from "./session-logger.ts";

/** Workflow stream holding the persisted events of an agent run. */
export const AGENT_EVENTS_STREAM = "agent-events";

/** One event of a run's log, as sent live and as read back. */
export interface SequencedAgentEvent {
  /** The drive that emitted it: the driver's clock (ms) when it started. */
  readonly epoch: number;
  /** Its position within the drive, from 0. */
  readonly seq: number;
  readonly event: SessionEvent;
}

/** One persisted chunk of `AGENT_EVENTS_STREAM`. */
export interface AgentEventBatch {
  readonly epoch: number;
  /** `seq` of each event, in order. */
  readonly seqs: readonly number[];
  readonly events: readonly SessionEvent[];
}

/** Negative, zero or positive as `a` comes before, with or after `b`. */
export function compareAgentEventIds(
  a: Pick<SequencedAgentEvent, "epoch" | "seq">,
  b: Pick<SequencedAgentEvent, "epoch" | "seq">,
): number {
  return a.epoch !== b.epoch ? a.epoch - b.epoch : a.seq - b.seq;
}

/** The SSE `id` of an event: `<epoch>.<seq>`. */
export function formatAgentEventId(id: Pick<SequencedAgentEvent, "epoch" | "seq">): string {
  return `${id.epoch}.${id.seq}`;
}

/** Parse an SSE `Last-Event-ID` written by `formatAgentEventId`; `undefined` when malformed. */
export function parseAgentEventId(
  raw: string | null | undefined,
): Pick<SequencedAgentEvent, "epoch" | "seq"> | undefined {
  const match = raw === null || raw === undefined ? null : /^(\d+)\.(\d+)$/.exec(raw.trim());
  if (!match) return undefined;
  const epoch = Number(match[1]);
  const seq = Number(match[2]);
  return Number.isSafeInteger(epoch) && Number.isSafeInteger(seq) ? { epoch, seq } : undefined;
}

/** The value as a `SequencedAgentEvent`, or `undefined` when it isn't one. */
export function asSequencedAgentEvent(value: unknown): SequencedAgentEvent | undefined {
  if (typeof value !== "object" || value === null) return undefined;
  const v = value as Partial<SequencedAgentEvent>;
  return Number.isSafeInteger(v.epoch) &&
    Number.isSafeInteger(v.seq) &&
    typeof v.event === "object" &&
    v.event !== null
    ? (v as SequencedAgentEvent)
    : undefined;
}

/** The events of one persisted chunk, or none when it is malformed. */
export function agentEventsOfBatch(payload: unknown): SequencedAgentEvent[] {
  if (typeof payload !== "object" || payload === null) return [];
  const b = payload as Partial<AgentEventBatch>;
  if (
    !Number.isSafeInteger(b.epoch) ||
    !Array.isArray(b.seqs) ||
    !Array.isArray(b.events) ||
    b.seqs.length !== b.events.length
  ) {
    return [];
  }
  const out: SequencedAgentEvent[] = [];
  for (let i = 0; i < b.events.length; i++) {
    const seq = b.seqs[i];
    const event = b.events[i];
    if (Number.isSafeInteger(seq) && typeof event === "object" && event !== null) {
      out.push({ epoch: b.epoch!, seq: seq!, event });
    }
  }
  return out;
}
