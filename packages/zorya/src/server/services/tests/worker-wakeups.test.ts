// ---------------------------------------------------------------------------
// WorkerWakeups — which connected workers are told that work is available,
// how many, and how notices coalesce and follow up. Sockets are an
// in-memory double; the clock is a FakeWallClock.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import {
  InMemoryWorkflowAdvertisementRegistry,
  type AdvertisedWorkflow,
  type WorkflowAdvertisementRegistry,
} from "@promin/workflow/distributed";
import { WorkerWakeups, type RemoteStartGroup, type WakeupSockets } from "../worker-wakeups.ts";
import type { WorkerConnectionEvent, WorkerWsOutbound } from "../worker-ws-server.ts";

class SocketsDouble implements WakeupSockets {
  /** Connected workers that claim starts. */
  readonly connected = new Set<string>();
  /** Connected sockets that never claim (agent, query or control-only). */
  readonly nonClaiming = new Set<string>();
  readonly sent: Array<{ workerId: string; message: WorkerWsOutbound }> = [];
  /** Free slots each worker reported (absent: never reported). */
  readonly slots = new Map<string, number>();
  private readonly handlers = new Set<(e: WorkerConnectionEvent) => void>();
  claimingWorkers(): string[] {
    return [...this.connected];
  }
  freeSlots(workerId: string): number | undefined {
    return this.slots.get(workerId);
  }
  send(params: { workerId: string; message: WorkerWsOutbound }): boolean {
    if (!this.connected.has(params.workerId) && !this.nonClaiming.has(params.workerId)) {
      return false;
    }
    this.sent.push(params);
    return true;
  }
  onConnection(handler: (e: WorkerConnectionEvent) => void): () => void {
    this.handlers.add(handler);
    return () => this.handlers.delete(handler);
  }
  /** Simulate a worker identifying on its socket. */
  identify(workerId: string, params: { claimsStarts?: boolean; freeSlots?: number } = {}): void {
    const claimsStarts = params.claimsStarts ?? true;
    if (params.freeSlots !== undefined) this.slots.set(workerId, params.freeSlots);
    (claimsStarts ? this.connected : this.nonClaiming).add(workerId);
    for (const h of this.handlers) h({ workerId, connected: true, claimsStarts });
  }
  /** Work messages per worker. */
  counts(): Record<string, number> {
    const out: Record<string, number> = {};
    for (const { workerId, message } of this.sent) {
      if (message.kind === "work") out[workerId] = (out[workerId] ?? 0) + 1;
    }
    return out;
  }
  reset(): void {
    this.sent.length = 0;
  }
}

const ad = (name: string, version?: string): AdvertisedWorkflow => ({
  name,
  ...(version !== undefined && { version }),
  steps: [],
});

let seq = 0;
const start = (workflowName: string, version?: string) => ({
  workflowId: `run-${++seq}`,
  workflowName,
  ...(version !== undefined && { version }),
});

function countingRegistry(clock: FakeWallClock) {
  const registry = new InMemoryWorkflowAdvertisementRegistry({ clock });
  const state = { reads: 0, fail: false };
  const counting: WorkflowAdvertisementRegistry = {
    upsert: (p) => registry.upsert(p),
    remove: (id) => registry.remove(id),
    list: async () => {
      state.reads++;
      if (state.fail) throw new Error("db down");
      return registry.list();
    },
    distinct: () => registry.distinct(),
    known: () => registry.known(),
    names: (p) => registry.names(p),
    touch: (id) => registry.touch(id),
    prune: () => registry.prune(),
  };
  return { registry: counting, state };
}

function setup(
  params: {
    coalesceMs?: number;
    followUpMs?: number;
    cacheMs?: number;
    remote?: boolean;
    idlePollMs?: number;
  } = {},
) {
  const clock = FakeWallClock.create("2026-01-01T00:00:00Z");
  const sockets = new SocketsDouble();
  const { registry, state } = countingRegistry(clock);
  const errors: unknown[] = [];
  /** Groups published to other instances, one array per publish. */
  const published: RemoteStartGroup[][] = [];
  const wakeups = new WorkerWakeups({
    sockets,
    advertisements: registry,
    clock,
    coalesceMs: params.coalesceMs ?? 20,
    followUpMs: params.followUpMs ?? 250,
    advertisementCacheMs: params.cacheMs ?? 0,
    onError: (e) => errors.push(e),
    ...(params.remote && { remote: { publish: (groups) => published.push([...groups]) } }),
    ...(params.idlePollMs !== undefined && { idlePollMs: params.idlePollMs }),
  });
  const connect = async (workerId: string, workflows: AdvertisedWorkflow[]) => {
    await registry.upsert({ workerId, workflows });
    sockets.connected.add(workerId);
  };
  /** Send `n` (one per window) so each send goes out at once. */
  const notifyApart = async (n: ReturnType<typeof start>) => {
    clock.advance(1_000);
    wakeups.notify(n);
    await wakeups.idle();
  };
  return {
    clock,
    sockets,
    registry,
    reads: state,
    wakeups,
    errors,
    connect,
    notifyApart,
    published,
  };
}

describe("WorkerWakeups — who is woken", () => {
  it("wakes only connected workers that advertise the workflow", async () => {
    const { sockets, wakeups, connect, registry } = setup();
    await connect("alpha-worker", [ad("alpha")]);
    await connect("beta-worker", [ad("beta")]);
    // Advertises alpha but has no socket on this instance.
    await registry.upsert({ workerId: "elsewhere", workflows: [ad("alpha")] });

    wakeups.notify(start("alpha"));
    await wakeups.idle();

    expect(sockets.counts()).toEqual({ "alpha-worker": 1 });
    expect(sockets.sent[0]!.message).toEqual({ kind: "work" });
    wakeups.stop();
  });

  it("routes by version like the claim filter (an empty version is no version)", async () => {
    const { sockets, connect, notifyApart, wakeups } = setup();
    await connect("v1", [ad("greet", "1")]);
    await connect("v2", [ad("greet", "2")]);
    await connect("any", [ad("greet")]);
    const woken = async (s: ReturnType<typeof start>) => {
      sockets.reset();
      await notifyApart(s);
      wakeups.claimed([s]);
      return Object.keys(sockets.counts()).sort();
    };

    // One start: wakes at most two (1 + margin) of the matching workers.
    expect(await woken(start("greet", "2"))).toEqual(["any", "v2"]);
    expect(await woken(start("greet", "9"))).toEqual(["any"]);
    for (const version of [undefined, ""]) {
      const got = await woken(start("greet", version));
      expect(got).toHaveLength(2);
      for (const id of got) expect(["v1", "v2", "any"]).toContain(id);
    }
    wakeups.stop();
  });

  it("wakes a connected worker it has no advertisement for (its claim filter decides)", async () => {
    const { sockets, connect, wakeups, notifyApart, reads } = setup({ cacheMs: 60_000 });
    await connect("known", [ad("other")]);
    await notifyApart(start("x"));
    expect(sockets.counts()).toEqual({});
    expect(reads.reads).toBe(1);

    // Connects (or the registry forgot it) after the index was read: woken,
    // and the miss re-reads the index.
    sockets.connected.add("new");
    await notifyApart(start("x"));
    expect(sockets.counts()).toEqual({ new: 1 });
    expect(reads.reads).toBe(2);
    wakeups.stop();
  });

  it("never wakes a socket that does not claim starts, nor counts it in the rotation", async () => {
    const { sockets, connect, wakeups, notifyApart } = setup({ cacheMs: 60_000 });
    sockets.identify("agent-only", { claimsStarts: false });
    await connect("w1", [ad("x")]);
    await connect("w2", [ad("x")]);
    for (let i = 0; i < 4; i++) {
      const s = start("x");
      await notifyApart(s);
      wakeups.claimed([s]);
    }
    expect(sockets.counts()["agent-only"]).toBeUndefined();
    // Every send woke two claiming workers (one start plus the margin).
    expect(sockets.counts()).toEqual({ w1: 4, w2: 4 });
    wakeups.stop();
  });

  it("a claiming worker still unknown after a re-read costs no further reads", async () => {
    const { sockets, connect, wakeups, notifyApart, reads } = setup({ cacheMs: 60_000 });
    await connect("known", [ad("x")]);
    await notifyApart(start("x"));
    expect(reads.reads).toBe(1);

    sockets.connected.add("never-advertises");
    for (let i = 0; i < 5; i++) await notifyApart(start("x"));
    // One re-read for the new miss, then the window holds.
    expect(reads.reads).toBe(2);

    sockets.connected.add("another");
    await notifyApart(start("x"));
    expect(reads.reads).toBe(3);
    wakeups.stop();
  });

  it("wakes a worker as soon as it identifies", async () => {
    const { sockets, wakeups } = setup();
    sockets.identify("w1");
    expect(sockets.counts()).toEqual({ w1: 1 });
    sockets.identify("agent-only", { claimsStarts: false });
    expect(sockets.counts()).toEqual({ w1: 1 });
    wakeups.stop();
    sockets.identify("w2");
    expect(sockets.counts()).toEqual({ w1: 1 });
  });

  it("tells a claiming worker the idle poll cadence when it identifies, before its wake-up", () => {
    const { sockets, wakeups } = setup({ idlePollMs: 30_000 });
    sockets.identify("w1");
    sockets.identify("full", { freeSlots: 0 });
    sockets.identify("agent-only", { claimsStarts: false });
    expect(sockets.sent).toEqual([
      { workerId: "w1", message: { kind: "poll", intervalMs: 30_000 } },
      { workerId: "w1", message: { kind: "work" } },
      { workerId: "full", message: { kind: "poll", intervalMs: 30_000 } },
    ]);
    wakeups.stop();
  });

  it("names no cadence without idlePollMs", () => {
    const { sockets, wakeups } = setup();
    sockets.identify("w1");
    expect(sockets.sent.map((s) => s.message.kind)).toEqual(["work"]);
    wakeups.stop();
  });

  it("does nothing while no worker is connected", async () => {
    const { sockets, wakeups, reads, clock } = setup();
    for (let i = 0; i < 10; i++) wakeups.notify(start("x"));
    await wakeups.idle();
    expect(reads.reads).toBe(0);
    expect(clock.pendingCount()).toBe(0);
    expect(sockets.sent).toEqual([]);
  });
});

describe("WorkerWakeups — how many", () => {
  it("wakes about as many workers as there are starts, round-robin across sends", async () => {
    const { sockets, connect, notifyApart, wakeups } = setup();
    const fleet = Array.from({ length: 10 }, (_, i) => `w${i}`);
    for (const id of fleet) await connect(id, [ad("x")]);

    const rounds: string[][] = [];
    for (let i = 0; i < 5; i++) {
      sockets.reset();
      const s = start("x");
      await notifyApart(s);
      wakeups.claimed([s]);
      rounds.push(Object.keys(sockets.counts()));
    }
    // Two per start (1 + margin), a different pair each time, covering the fleet.
    for (const r of rounds) expect(r).toHaveLength(2);
    expect(new Set(rounds.flat()).size).toBe(10);
    wakeups.stop();
  });

  it("skips workers that reported no free slots", async () => {
    const { sockets, connect, notifyApart, wakeups } = setup();
    for (const id of ["full-1", "full-2", "room"]) await connect(id, [ad("x")]);
    sockets.slots.set("full-1", 0);
    sockets.slots.set("full-2", 0);
    for (let i = 0; i < 4; i++) {
      const s = start("x");
      await notifyApart(s);
      wakeups.claimed([s]);
    }
    expect(sockets.counts()).toEqual({ room: 4 });
    wakeups.stop();
  });

  it("wakes none while every matching worker is full, and follows up once one has room", async () => {
    const { sockets, connect, wakeups, clock } = setup({ followUpMs: 250 });
    for (const id of ["a", "b"]) await connect(id, [ad("x")]);
    sockets.slots.set("a", 0);
    sockets.slots.set("b", 0);
    wakeups.notify(start("x"));
    await wakeups.idle();
    expect(sockets.sent).toEqual([]);

    sockets.slots.set("b", 2);
    clock.advance(250);
    await wakeups.idle();
    await new Promise((r) => setImmediate(r));
    expect(sockets.counts()).toEqual({ b: 1 });
    wakeups.stop();
  });

  it("sizes a send by free slots: a worker with room for all its starts is enough", async () => {
    const { sockets, connect, wakeups } = setup();
    const fleet = Array.from({ length: 10 }, (_, i) => `w${i}`);
    for (const id of fleet) await connect(id, [ad("x")]);
    for (const id of fleet) sockets.slots.set(id, 8);
    // Five starts in one send: one worker's eight slots cover them, plus the margin.
    for (let i = 0; i < 5; i++) wakeups.notify(start("x"));
    await wakeups.idle();
    expect(Object.keys(sockets.counts())).toHaveLength(2);
    wakeups.stop();
  });

  it("does not wake a worker that identifies with no free slots", async () => {
    const { sockets, wakeups } = setup();
    sockets.identify("busy", { freeSlots: 0 });
    sockets.identify("idle", { freeSlots: 4 });
    expect(sockets.counts()).toEqual({ idle: 1 });
    wakeups.stop();
  });

  it("an unclaimed start wakes a few more matching workers after followUpMs, once", async () => {
    const { sockets, connect, wakeups, clock } = setup({ followUpMs: 250 });
    const fleet = ["a", "b", "c", "d", "e", "f", "g", "h"];
    for (const id of fleet) await connect(id, [ad("x")]);
    await connect("other", [ad("y")]);

    wakeups.notify(start("x"));
    await wakeups.idle();
    const first = Object.keys(sockets.counts());
    expect(first).toHaveLength(2);
    sockets.reset();

    clock.advance(249);
    await wakeups.idle();
    expect(sockets.sent).toEqual([]);
    clock.advance(1);
    for (let i = 0; i < 10; i++) await Promise.resolve();
    await wakeups.idle();
    // One per start plus the follow-up margin (3), the rotation continued:
    // not the first two again, never the worker of another workflow, and
    // not the whole fleet.
    const followed = Object.keys(sockets.counts());
    expect(followed).toHaveLength(4);
    expect(followed.some((id) => first.includes(id))).toBe(false);
    expect(followed).not.toContain("other");

    // Followed up once: nothing more, no timer left.
    sockets.reset();
    clock.advance(10_000);
    expect(sockets.sent).toEqual([]);
    expect(clock.pendingCount()).toBe(0);
    wakeups.stop();
  });

  it("a claimed start needs no follow-up", async () => {
    const { sockets, connect, wakeups, clock } = setup({ followUpMs: 250 });
    for (const id of ["a", "b", "c", "d"]) await connect(id, [ad("x")]);
    const s = start("x");
    wakeups.notify(s);
    await wakeups.idle();
    wakeups.claimed([s]);
    sockets.reset();
    clock.advance(1_000);
    for (let i = 0; i < 10; i++) await Promise.resolve();
    expect(sockets.sent).toEqual([]);
    wakeups.stop();
  });
});

describe("WorkerWakeups — coalescing and bounds", () => {
  it("coalesces a burst: one send at once, then one trailing send per window", async () => {
    const { sockets, wakeups, connect, clock } = setup({ coalesceMs: 20 });
    await connect("w1", [ad("burst")]);
    await connect("w2", [ad("burst"), ad("other")]);

    const burst = Array.from({ length: 1_000 }, () => start("burst"));
    for (const s of burst) wakeups.notify(s);
    await wakeups.idle();
    // The first notice went out at once (one start: both workers, with the margin).
    expect(sockets.counts()).toEqual({ w1: 1, w2: 1 });

    clock.advance(19);
    expect(sockets.counts()).toEqual({ w1: 1, w2: 1 });
    clock.advance(1);
    await wakeups.idle();
    expect(sockets.counts()).toEqual({ w1: 2, w2: 2 });
    wakeups.claimed(burst);

    // Quiet since: the next notice goes out at once again.
    clock.advance(100);
    wakeups.notify(start("other"));
    await wakeups.idle();
    expect(sockets.counts()).toEqual({ w1: 2, w2: 3 });
    wakeups.stop();
  });

  it("past the pending cap, the next send wakes every connected worker", async () => {
    const { sockets, wakeups, connect, clock } = setup({ coalesceMs: 20 });
    for (const id of ["a", "b", "c", "d", "e"]) await connect(id, [ad(id)]);
    wakeups.notify(start("a"));
    await wakeups.idle();
    sockets.reset();
    for (let i = 0; i < 1_100; i++) wakeups.notify(start("a"));
    clock.advance(20);
    await wakeups.idle();
    expect(sockets.counts()).toEqual({ a: 1, b: 1, c: 1, d: 1, e: 1 });
    wakeups.stop();
  });

  it("reads the advertisements at most once per cache window", async () => {
    const { connect, wakeups, reads, notifyApart } = setup({ cacheMs: 5_000 });
    await connect("w", [ad("x")]);
    for (let i = 0; i < 4; i++) {
      const s = start("x");
      await notifyApart(s); // 1 s apart
      wakeups.claimed([s]);
    }
    expect(reads.reads).toBe(1);
    await notifyApart(start("x"));
    await notifyApart(start("x"));
    expect(reads.reads).toBe(2);
    wakeups.stop();
  });

  it("reports a failed advertisement read and keeps working", async () => {
    const { sockets, connect, wakeups, reads, errors, notifyApart } = setup();
    await connect("w", [ad("x")]);
    reads.fail = true;
    await notifyApart(start("x"));
    expect(errors).toHaveLength(1);
    expect(sockets.sent).toEqual([]);

    reads.fail = false;
    await notifyApart(start("x"));
    expect(sockets.counts()).toEqual({ w: 1 });
    wakeups.stop();
  });

  it("stop drops pending notices and leaves no timer", async () => {
    const { wakeups, connect, clock, sockets } = setup();
    await connect("w", [ad("x")]);
    wakeups.notify(start("x"));
    await wakeups.idle();
    wakeups.notify(start("x"));
    expect(clock.pendingCount()).toBeGreaterThan(0);
    wakeups.stop();
    expect(clock.pendingCount()).toBe(0);
    clock.advance(1_000);
    wakeups.notify(start("x"));
    await wakeups.idle();
    expect(sockets.counts()).toEqual({ w: 1 });
  });
});

describe("WorkerWakeups — other instances", () => {
  /** Let the follow-up timer's async work finish. */
  const drain = async (wakeups: WorkerWakeups) => {
    await wakeups.idle();
    for (let i = 0; i < 5; i++) await new Promise((r) => setImmediate(r));
  };

  it("publishes starts when no worker is connected here", async () => {
    const { wakeups, published, clock } = setup({ remote: true });
    wakeups.notify(start("x", "2"));
    wakeups.notify(start("x", "2"));
    await drain(wakeups);
    // The first goes out at once, the second in the trailing coalesced send.
    clock.advance(20);
    await drain(wakeups);
    expect(published.flat()).toEqual([
      { workflowName: "x", version: "2", count: 1 },
      { workflowName: "x", version: "2", count: 1 },
    ]);
    wakeups.stop();
  });

  it("publishes at once when every worker here is full or does not host the workflow", async () => {
    const { sockets, connect, wakeups, published, clock } = setup({ remote: true });
    await connect("full", [ad("x")]);
    await connect("other", [ad("y")]);
    sockets.slots.set("full", 0);
    wakeups.notify(start("x"));
    await drain(wakeups);
    expect(published).toEqual([[{ workflowName: "x", count: 1 }]]);
    expect(sockets.sent).toEqual([]);
    // Already published: the follow-up does not publish it again.
    clock.advance(250);
    await drain(wakeups);
    expect(published).toHaveLength(1);
    wakeups.stop();
  });

  it("wakes a worker here with room, and publishes only what is still unclaimed at the follow-up", async () => {
    const { connect, wakeups, published, clock, sockets } = setup({ remote: true });
    await connect("w", [ad("x")]);
    const claimedOne = start("x");
    wakeups.notify(claimedOne);
    wakeups.notify(start("x"));
    await drain(wakeups);
    clock.advance(20); // the trailing coalesced send
    await drain(wakeups);
    expect(sockets.counts()).toEqual({ w: 2 });
    expect(published).toEqual([]);

    wakeups.claimed([claimedOne]);
    clock.advance(250);
    await drain(wakeups);
    expect(published).toEqual([[{ workflowName: "x", count: 1 }]]);
    wakeups.stop();
  });

  it("starts another instance published wake workers here with room, with no follow-up or re-publish", async () => {
    const { sockets, connect, wakeups, published, clock } = setup({ remote: true });
    for (const id of ["full", "a", "b", "c"]) await connect(id, [ad("x")]);
    await connect("other", [ad("y")]);
    sockets.slots.set("full", 0);
    wakeups.notifyRemote([{ workflowName: "x", count: 1 }]);
    await drain(wakeups);
    const woken = Object.keys(sockets.counts());
    // One start, plus the margin, among those with room that host it.
    expect(woken).toHaveLength(2);
    for (const id of woken) expect(["a", "b", "c"]).toContain(id);
    expect(clock.pendingCount()).toBe(0);
    clock.advance(1_000);
    await drain(wakeups);
    expect(sockets.sent).toHaveLength(2);
    expect(published).toEqual([]);
    wakeups.stop();
  });

  it("without a remote channel, nothing is published and an empty instance does no work", async () => {
    const { wakeups, reads, clock } = setup();
    wakeups.notify(start("x"));
    await drain(wakeups);
    expect(reads.reads).toBe(0);
    expect(clock.pendingCount()).toBe(0);
    wakeups.stop();
  });
});
