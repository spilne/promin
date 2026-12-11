// ---------------------------------------------------------------------------
// GET /api/runs/:id/agent-stream — a client's unsent bytes are bounded: past
// the bound it gets a final `overflow` event, its stream ends and its sink
// leaves the hub.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { InMemoryWorkflowStorage } from "@promin/workflow";
import type { AgentStreamHub, StreamSink } from "../../services/agent-stream-hub.ts";
import { streamAgentEvents } from "../agent-stream.ts";

/** A hub double that hands back the subscribed sink. */
function fakeHub(): {
  hub: AgentStreamHub;
  sink: () => StreamSink;
  unsubscribed: () => number;
} {
  let sink: StreamSink | undefined;
  let unsubscribed = 0;
  const hub = {
    subscribe: (params: { workflowId: string; sink: StreamSink }) => {
      sink = params.sink;
      return () => {
        unsubscribed++;
      };
    },
  } as unknown as AgentStreamHub;
  return { hub, sink: () => sink!, unsubscribed: () => unsubscribed };
}

async function readAll(res: Response): Promise<Array<{ event: string; data: string }>> {
  const text = await res.text();
  return text
    .split("\n\n")
    .filter((r) => r.length > 0)
    .map((record) => {
      const [eventLine = "", dataLine = ""] = record.split("\n");
      return {
        event: eventLine.slice("event: ".length),
        data: dataLine.slice("data: ".length),
      };
    });
}

function get(): Request {
  return new Request("http://x/api/runs/wf-1/agent-stream");
}

describe("streamAgentEvents — bounded per-client queue", () => {
  it("cuts a client that falls behind with an overflow event", async () => {
    const { hub, sink, unsubscribed } = fakeHub();
    const res = await streamAgentEvents(hub, { maxQueueBytes: 1_024 })(get(), {
      id: "wf-1",
    });

    // Nobody reads the body: events pile up until the bound.
    const delta = "x".repeat(200);
    for (let i = 0; i < 20; i++) {
      sink().push({
        type: "agent-event",
        data: { type: "token.delta", delta },
      });
    }
    expect(unsubscribed()).toBe(1);

    const events = await readAll(res);
    expect(events[0]!.event).toBe("ready");
    expect(events.at(-1)).toEqual({
      event: "overflow",
      data: '{"workflowId":"wf-1"}',
    });
    const delivered = events.filter((e) => e.event === "agent-event").length;
    expect(delivered).toBeGreaterThan(0);
    expect(delivered).toBeLessThan(20);
    // Queued bytes before the cut stayed within the bound.
    const queued = events
      .slice(0, -1)
      .reduce((n, e) => n + `event: ${e.event}\ndata: ${e.data}\n\n`.length, 0);
    expect(queued).toBeLessThanOrEqual(1_024);
  });

  it("delivers everything to a client that keeps up", async () => {
    const { hub, sink, unsubscribed } = fakeHub();
    const res = await streamAgentEvents(hub, { maxQueueBytes: 1_024 })(get(), {
      id: "wf-1",
    });
    const reader = res.body!.getReader();
    const dec = new TextDecoder();
    let text = dec.decode((await reader.read()).value); // ready
    const delta = "x".repeat(200);
    for (let i = 0; i < 20; i++) {
      sink().push({
        type: "agent-event",
        data: { type: "token.delta", delta },
      });
      text += dec.decode((await reader.read()).value);
    }
    sink().close();
    expect((await reader.read()).done).toBe(true);
    expect(unsubscribed()).toBe(0);
    expect(text.split("event: agent-event").length - 1).toBe(20);
    expect(text).not.toContain("overflow");
  });

  it("ignores pushes after the stream ended", async () => {
    const { hub, sink } = fakeHub();
    const res = await streamAgentEvents(hub)(get(), { id: "wf-1" });
    sink().close();
    expect(() => sink().push({ type: "agent-event", data: {} })).not.toThrow();
    const events = await readAll(res);
    expect(events.map((e) => e.event)).toEqual(["ready"]);
  });

  it("cuts a durable replay that outpaces its client", async () => {
    const storage = new InMemoryWorkflowStorage();
    await storage.createWorkflow({
      workflowId: "wf-1",
      workflowName: "agent",
      input: {},
      metadata: { "promin.agentStreamProtocol": 1 },
    });
    await storage.appendStreamChunk({
      workflowId: "wf-1",
      streamId: "worker-agent-events",
      appendedBy: "external",
      payload: {
        protocol: 1,
        events: Array.from({ length: 20 }, () => ({
          type: "token.delta",
          delta: "x".repeat(200),
        })),
        bytes: 4_000,
      },
    });
    await storage.completeWorkflow({ workflowId: "wf-1", result: {} });
    const { hub } = fakeHub();

    const res = await streamAgentEvents({ hub, storage, maxQueueBytes: 1_024 })(get(), {
      id: "wf-1",
    });
    const text = await res.text();

    expect(text).toContain("event: ready");
    expect(text).toContain('event: overflow\ndata: {"workflowId":"wf-1"}');
    expect(text.split("event: agent-event").length - 1).toBeLessThan(20);
  });
});
