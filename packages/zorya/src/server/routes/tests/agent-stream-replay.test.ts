// ---------------------------------------------------------------------------
// GET /api/runs/:id/agent-stream — persisted events: a client is replayed
// what workers persisted to the run's AGENT_EVENTS_STREAM, in event order,
// before the live events; each event goes out once, with its id; a
// reconnect resumes after its Last-Event-ID; events persisted while no
// live host feeds the client (a takeover by a worker attached elsewhere)
// arrive through the poll; an ended run ends the feed.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import {
  AGENT_EVENTS_STREAM,
  formatAgentEventId,
  type AgentEventBatch,
  type SequencedAgentEvent,
  type SessionEvent,
} from "@promin/agent";
import { FakeWallClock, InMemoryWorkflowStorage } from "@promin/workflow";
import type { AgentStreamHub, StreamSink } from "../../services/agent-stream-hub.ts";
import { streamAgentEvents } from "../agent-stream.ts";

const POLL_MS = 1_000;

/** A hub double that hands back the subscribed sink. */
function fakeHub(): { hub: AgentStreamHub; sink: () => StreamSink } {
  let sink: StreamSink | undefined;
  const hub = {
    subscribe: (params: { workflowId: string; sink: StreamSink }) => {
      sink = params.sink;
      return () => {};
    },
  } as unknown as AgentStreamHub;
  return { hub, sink: () => sink! };
}

const ev = (type: "turn.start" | "tool.start" | "turn.end", n: number): SessionEvent =>
  ({ type: "llm.call", turn: 0, step: n, durationMs: n, ts: n, note: type }) as SessionEvent;

async function persist(params: {
  storage: InMemoryWorkflowStorage;
  epoch: number;
  seqs: number[];
}): Promise<void> {
  const batch: AgentEventBatch = {
    epoch: params.epoch,
    seqs: params.seqs,
    events: params.seqs.map((s) => ev("tool.start", s)),
  };
  await params.storage.appendStreamChunk({
    workflowId: "wf-1",
    streamId: AGENT_EVENTS_STREAM,
    payload: batch,
    appendedBy: "external",
  });
}

interface Record {
  event: string;
  id?: string;
  data: unknown;
}

/** Reads SSE records as they arrive. */
function reader(res: Response) {
  const body = res.body!.getReader();
  const decoder = new TextDecoder();
  let text = "";
  const records: Record[] = [];
  let done = false;
  const pump = (async () => {
    for (;;) {
      const { value, done: finished } = await body.read();
      if (finished) {
        done = true;
        return;
      }
      text += decoder.decode(value, { stream: true });
      let cut: number;
      while ((cut = text.indexOf("\n\n")) >= 0) {
        const raw = text.slice(0, cut);
        text = text.slice(cut + 2);
        const record: Record = { event: "", data: undefined };
        for (const line of raw.split("\n")) {
          if (line.startsWith("event: ")) record.event = line.slice(7);
          else if (line.startsWith("id: ")) record.id = line.slice(4);
          else if (line.startsWith("data: ")) record.data = JSON.parse(line.slice(6));
        }
        records.push(record);
      }
    }
  })();
  return {
    records,
    done: () => done,
    /** Agent-event ids received so far. */
    ids: () => records.filter((r) => r.event === "agent-event").map((r) => r.id),
    /** Yield until `predicate` holds (bounded by iterations). */
    until: async (predicate: () => boolean) => {
      for (let i = 0; i < 500 && !predicate(); i++) await new Promise((r) => setTimeout(r, 0));
      expect(predicate()).toBe(true);
    },
    cancel: async () => {
      await body.cancel();
      await pump.catch(() => {});
    },
  };
}

function setup(headers: HeadersInit = {}) {
  const clock = FakeWallClock.create(0);
  const storage = new InMemoryWorkflowStorage({ clock });
  const { hub, sink } = fakeHub();
  const handler = streamAgentEvents({ hub, storage, clock, pollMs: POLL_MS });
  const open = async () =>
    reader(
      await handler(new Request("http://x/api/runs/wf-1/agent-stream", { headers }), {
        id: "wf-1",
      }),
    );
  return { clock, storage, sink, open };
}

const live = (params: { epoch: number; seq: number }): { type: string; data: unknown } => {
  const data: SequencedAgentEvent = { ...params, event: ev("tool.start", params.seq) };
  return { type: "agent-event", data };
};

describe("agent-stream — persisted events", () => {
  it("replays persisted events in event order, then live ones, each once and with its id", async () => {
    const { storage, sink, open } = setup();
    // A later drive's chunk landed before an earlier drive's late flush.
    await persist({ storage, epoch: 200, seqs: [0, 1] });
    await persist({ storage, epoch: 100, seqs: [0, 3] });
    const client = await open();
    await client.until(() => client.ids().length === 4);
    expect(client.ids()).toEqual(["100.0", "100.3", "200.0", "200.1"]);
    expect(client.records.at(-1)!.data).toMatchObject({ type: "llm.call", step: 1 });

    sink().push(live({ epoch: 200, seq: 1 })); // already replayed
    sink().push(live({ epoch: 200, seq: 2 }));
    sink().push(live({ epoch: 100, seq: 9 })); // older drive: dropped
    await client.until(() => client.ids().length === 5);
    expect(client.ids().at(-1)).toBe("200.2");
    await client.cancel();
  });

  it("passes on live payloads without an id as they are", async () => {
    const { sink, open } = setup();
    const client = await open();
    sink().push({ type: "agent-event", data: { type: "custom", n: 1 } });
    await client.until(() => client.records.some((r) => r.event === "agent-event"));
    const record = client.records.find((r) => r.event === "agent-event")!;
    expect(record.id).toBeUndefined();
    expect(record.data).toEqual({ type: "custom", n: 1 });
    await client.cancel();
  });

  it("resumes after the client's Last-Event-ID", async () => {
    const { storage, open } = setup({
      "last-event-id": formatAgentEventId({ epoch: 100, seq: 3 }),
    });
    await persist({ storage, epoch: 100, seqs: [0, 3, 4] });
    await persist({ storage, epoch: 200, seqs: [0] });
    const client = await open();
    await client.until(() => client.ids().length === 2);
    expect(client.ids()).toEqual(["100.4", "200.0"]);
    await client.cancel();
  });

  it("picks up events persisted later through the poll, without a live host", async () => {
    const { clock, storage, sink, open } = setup();
    const client = await open();
    sink().push({ type: "no-host", data: { workflowId: "wf-1", reason: "not-hosted" } });
    await client.until(() => clock.pendingCount() > 0);
    // Another worker, attached to another instance, took the run over.
    await persist({ storage, epoch: 300, seqs: [0, 1] });
    clock.advance(POLL_MS);
    await client.until(() => client.ids().length === 2);
    expect(client.ids()).toEqual(["300.0", "300.1"]);
    await client.cancel();
  });

  it("ends the feed once the run has ended and nothing is left to read", async () => {
    const { clock, storage, open } = setup();
    await storage.createWorkflow({ workflowId: "wf-1", workflowName: "agent", input: {} });
    await persist({ storage, epoch: 100, seqs: [0] });
    const client = await open();
    await client.until(() => client.ids().length === 1);

    // Running: the feed stays open.
    for (let i = 0; i < 10; i++) {
      await client.until(() => clock.pendingCount() > 0);
      clock.advance(POLL_MS);
    }
    expect(client.done()).toBe(false);

    await storage.completeWorkflow({ workflowId: "wf-1", result: null });
    for (let i = 0; i < 10 && !client.done(); i++) {
      await client.until(() => clock.pendingCount() > 0 || client.done());
      clock.advance(POLL_MS);
      await new Promise((r) => setTimeout(r, 0));
    }
    await client.until(() => client.done());
    expect(client.records.at(-1)).toMatchObject({
      event: "end",
      data: { workflowId: "wf-1", status: "completed" },
    });
  });
});
