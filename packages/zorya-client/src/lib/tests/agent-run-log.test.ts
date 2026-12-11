// ---------------------------------------------------------------------------
// AgentRunLog: events are numbered within the drive and passed to live
// observers; non-transient ones are persisted in batches (by time and by
// size), each append with a chunk id, within a byte bound; a failed append
// is reported and the next one tried; close flushes.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { AGENT_EVENTS_STREAM, agentEventsOfBatch, type SequencedAgentEvent } from "@promin/agent";
import { FakeWallClock, type AppendStreamChunkParams } from "@promin/workflow";
import { AgentRunLog } from "../agent-run-log.ts";

function setup(params: { flushBytes?: number; maxBytes?: number; failAppends?: number } = {}) {
  const clock = FakeWallClock.create(1_000);
  const appends: AppendStreamChunkParams[] = [];
  const errors: unknown[] = [];
  let failures = params.failAppends ?? 0;
  const log = new AgentRunLog({
    workflowId: "run-1",
    clock,
    storage: {
      appendStreamChunk: async (p) => {
        if (failures > 0) {
          failures--;
          throw new Error("storage down");
        }
        appends.push(p);
        return { chunkIndex: appends.length };
      },
    },
    flushMs: 250,
    flushBytes: params.flushBytes ?? 4_096,
    ...(params.maxBytes !== undefined && { maxBytes: params.maxBytes }),
    onError: (e) => errors.push(e),
  });
  const persisted = () => appends.flatMap((a) => agentEventsOfBatch(a.payload));
  return { clock, log, appends, errors, persisted };
}

const flush = async () => {
  for (let i = 0; i < 20; i++) await Promise.resolve();
};

describe("AgentRunLog", () => {
  it("numbers events within the drive and passes every one to live observers", () => {
    const { log } = setup();
    const seen: SequencedAgentEvent[] = [];
    log.subscribe((e) => seen.push(e));
    log.bus.emit({ type: "turn.start", turn: 0, task: "t" });
    log.bus.emit({ type: "token.delta", turn: 0, delta: "hi" });
    expect(seen.map((e) => [e.epoch, e.seq, e.event.type])).toEqual([
      [1_000, 0, "turn.start"],
      [1_000, 1, "token.delta"],
    ]);
  });

  it("persists non-transient events in a batch after the flush delay", async () => {
    const { clock, log, appends, persisted } = setup();
    log.bus.emit({ type: "turn.start", turn: 0, task: "t" });
    log.bus.emit({ type: "token.delta", turn: 0, delta: "hi" });
    log.bus.emit({ type: "turn.aborted", turn: 0, reason: "signal" });
    await flush();
    expect(appends).toHaveLength(0);
    clock.advance(250);
    await flush();
    expect(appends).toHaveLength(1);
    expect(appends[0]).toMatchObject({
      workflowId: "run-1",
      streamId: AGENT_EVENTS_STREAM,
      appendedBy: "external",
      chunkId: "1000.0",
    });
    // The token delta went live only; the ids keep their gap.
    expect(persisted().map((e) => [e.seq, e.event.type])).toEqual([
      [0, "turn.start"],
      [2, "turn.aborted"],
    ]);
  });

  it("flushes early at the byte threshold and stops persisting past the bound", async () => {
    const { log, appends, persisted } = setup({ flushBytes: 1, maxBytes: 300 });
    for (let i = 0; i < 10; i++) log.bus.emit({ type: "turn.start", turn: 0, task: `t${i}` });
    await flush();
    // One append per event (each crosses 1 byte), until 300 bytes are used.
    expect(appends.length).toBeGreaterThan(1);
    expect(appends.length).toBeLessThan(10);
    expect(persisted().map((e) => e.seq)).toEqual(appends.map((_, i) => i));
  });

  it("reports a failed append and persists the next batch", async () => {
    const { clock, log, errors, persisted } = setup({ failAppends: 1 });
    log.bus.emit({ type: "turn.start", turn: 0, task: "lost" });
    clock.advance(250);
    await flush();
    log.bus.emit({ type: "turn.aborted", turn: 0, reason: "signal" });
    clock.advance(250);
    await flush();
    expect(errors).toHaveLength(1);
    expect(persisted().map((e) => e.event.type)).toEqual(["turn.aborted"]);
  });

  it("close persists what is buffered, waits for it, and records nothing after", async () => {
    const { log, appends, persisted } = setup();
    const seen: SequencedAgentEvent[] = [];
    log.subscribe((e) => seen.push(e));
    log.bus.emit({ type: "turn.start", turn: 0, task: "t" });
    await log.close();
    expect(appends).toHaveLength(1);
    log.bus.emit({ type: "turn.aborted", turn: 0, reason: "signal" });
    await flush();
    expect(persisted()).toHaveLength(1);
    expect(seen).toHaveLength(1);
  });

  it("replays the drive's latest events to an observer that subscribes mid-drive", () => {
    const { log } = setup();
    for (let i = 0; i < 3; i++) log.bus.emit({ type: "token.delta", turn: 0, delta: `d${i}` });
    const seen: number[] = [];
    log.subscribe((e) => seen.push(e.seq));
    log.bus.emit({ type: "turn.aborted", turn: 0, reason: "signal" });
    expect(seen).toEqual([0, 1, 2, 3]);
  });

  it("keeps only the latest backlogBytes for a late observer", () => {
    const clock = FakeWallClock.create(0);
    const log = new AgentRunLog({
      workflowId: "run-1",
      clock,
      storage: { appendStreamChunk: async () => ({ chunkIndex: 0 }) },
      backlogBytes: 200,
      onError: () => {},
    });
    for (let i = 0; i < 20; i++) log.bus.emit({ type: "token.delta", turn: 0, delta: `d${i}` });
    const seen: number[] = [];
    log.subscribe((e) => seen.push(e.seq));
    expect(seen.length).toBeGreaterThan(0);
    expect(seen.length).toBeLessThan(20);
    // The most recent ones, in order.
    expect(seen.at(-1)).toBe(19);
    expect(seen).toEqual([...seen].sort((a, b) => a - b));
  });
});
