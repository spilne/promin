// ---------------------------------------------------------------------------
// ClusterStartWakeups — starts published on a shared wake channel reach the
// other instances (not the sender), packed into bounded messages; malformed
// or key-less messages are ignored.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { InMemoryWakeups } from "@promin/workflow/distributed";
import { ClusterStartWakeups, MAX_MESSAGE_BYTES } from "../cluster-start-wakeups.ts";
import type { RemoteStartGroup } from "../worker-wakeups.ts";

function instances() {
  const channel = new InMemoryWakeups();
  const heard: Record<string, RemoteStartGroup[][]> = { a: [], b: [] };
  const errors: unknown[] = [];
  const make = (instanceId: "a" | "b") => {
    const bus = new ClusterStartWakeups({
      wakeups: channel,
      instanceId,
      onStarts: (groups) => heard[instanceId]!.push([...groups]),
      onError: (e) => errors.push(e),
    });
    bus.start();
    return bus;
  };
  return { channel, heard, errors, a: make("a"), b: make("b") };
}

describe("ClusterStartWakeups", () => {
  it("delivers published starts to the other instances, not the sender", () => {
    const { a, heard } = instances();
    a.publish([
      { workflowName: "x", version: "2", count: 3 },
      { workflowName: "y", count: 1 },
    ]);
    expect(heard.b).toEqual([
      [
        { workflowName: "x", version: "2", count: 3 },
        { workflowName: "y", count: 1 },
      ],
    ]);
    expect(heard.a).toEqual([]);
  });

  it("packs many groups into messages within the size bound", () => {
    const { channel, a, heard } = instances();
    const keys: string[] = [];
    channel.onWake({ topic: "starts", handler: (key) => keys.push(key!) });
    const groups = Array.from({ length: 400 }, (_, i) => ({
      workflowName: `workflow-with-a-longish-name-${i}`,
      count: i + 1,
    }));
    a.publish(groups);
    expect(keys.length).toBeGreaterThan(1);
    for (const key of keys) expect(Buffer.byteLength(key)).toBeLessThanOrEqual(MAX_MESSAGE_BYTES);
    expect(heard.b.flat()).toEqual(groups);
  });

  it("skips a group too large for one message and empty counts", () => {
    const { a, heard } = instances();
    a.publish([
      { workflowName: "n".repeat(MAX_MESSAGE_BYTES), count: 1 },
      { workflowName: "none", count: 0 },
      { workflowName: "ok", count: 1 },
    ]);
    expect(heard.b).toEqual([[{ workflowName: "ok", count: 1 }]]);
  });

  it("ignores key-less wakes, malformed messages and malformed groups", () => {
    const { channel, heard, errors } = instances();
    channel.notify({ topic: "starts" });
    channel.notify({ topic: "starts", key: "{not json" });
    channel.notify({ topic: "starts", key: '"a string"' });
    channel.notify({
      topic: "starts",
      key: JSON.stringify({ i: "z", g: [["x", "", -1], ["y", 2, 1], "junk", ["ok", "", 2]] }),
    });
    expect(heard.a).toEqual([[{ workflowName: "ok", count: 2 }]]);
    expect(heard.b).toEqual([[{ workflowName: "ok", count: 2 }]]);
    expect(errors).toHaveLength(2); // the bad JSON, once per instance
  });

  it("hears nothing before start or after stop", () => {
    const channel = new InMemoryWakeups();
    const heard: RemoteStartGroup[][] = [];
    const bus = new ClusterStartWakeups({
      wakeups: channel,
      instanceId: "b",
      onStarts: (g) => heard.push([...g]),
    });
    const send = () =>
      channel.notify({ topic: "starts", key: JSON.stringify({ i: "a", g: [["x", "", 1]] }) });
    send();
    bus.start();
    bus.start();
    send();
    bus.stop();
    send();
    expect(heard).toHaveLength(1);
  });
});
