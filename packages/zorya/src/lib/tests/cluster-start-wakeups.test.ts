// ---------------------------------------------------------------------------
// Wake-ups across instances, in process: two ZoryaServers share one SQLite
// stack and a cluster wake channel. A start triggered on instance A, whose
// own workers cannot take it, wakes the worker connected to instance B,
// which claims it at once instead of at its poll. Without the channel the
// worker waits for its poll. One FakeWallClock drives everything.
// ---------------------------------------------------------------------------

import { afterEach, describe, expect, it } from "bun:test";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { succeed } from "@spilne/perfect-core";
import { FakeWallClock, workflow } from "@promin/workflow";
import { InMemoryWakeups, type Wakeups } from "@promin/workflow/distributed";
import { SqliteLeaderLeaseStore } from "@promin/sqlite";
import { ZoryaClient, ZoryaWorker } from "@promin/zorya-client";
import { ZoryaServer } from "../../server/server.ts";
import type { Logger } from "../../server/server-config.ts";
import { QueuedWorkflows } from "../../server/services/workflows/index.ts";
import { createSqliteZoryaStack } from "../../sqlite.ts";
import { bridgedWebSocket, driveUntil, settle } from "./support/worker-bridge.ts";

const quietLogger: Logger = { log() {}, warn() {}, error() {} };
const cleanups: Array<() => Promise<void>> = [];
afterEach(async () => {
  for (const c of cleanups.splice(0).reverse()) await c();
});

const POLL_MS = 10_000;

/** Let `ms` of clock time pass in 1 s steps, settling between them. */
async function idleFor(params: { clock: FakeWallClock; ms: number }): Promise<void> {
  for (let t = 0; t < params.ms; t += 1_000) {
    await settle(params.clock);
    params.clock.advance(1_000);
  }
  await settle(params.clock);
}

const quick = workflow<number>({ name: "quick" })
  .step("only", ({ input }) => succeed(input * 2))
  .build();

/** `pollIntervalMs: "server"` leaves the worker's idle cadence to the server. */
async function cluster(params: { channel?: Wakeups; pollIntervalMs?: number | "server" }) {
  const clock = FakeWallClock.create("2026-01-01T00:00:00Z");
  const dir = await mkdtemp(join(tmpdir(), "zorya-cluster-wake-"));
  cleanups.push(() => rm(dir, { recursive: true, force: true }));
  const stack = createSqliteZoryaStack({ path: join(dir, "zorya.db"), clock });
  cleanups.push(async () => stack.db.close());
  const leases = SqliteLeaderLeaseStore.make({ db: stack.db, clock });

  const instance = (instanceId: string) => {
    const queued = new QueuedWorkflows({
      storage: stack.storage,
      workflowStarts: stack.workflowStarts,
      advertisements: stack.advertisements,
      workerRegistry: stack.workerRegistry,
      clock,
      wakeups: { sleepScanIntervalMs: 0, signalScanIntervalMs: 0 },
      maintenance: false,
      cluster: { instanceId, leases, ...(params.channel && { wakeups: params.channel }) },
    });
    const server = new ZoryaServer({
      insecure: true,
      workflows: queued,
      remoteWorkers: { wakeups: { coalesceMs: 20 } },
      clock,
      logger: quietLogger,
    });
    server.start();
    cleanups.push(() => server.stop());
    return { queued, server };
  };
  const a = instance("A");
  const b = instance("B");

  // The only worker, attached to B.
  const worker = new ZoryaWorker({
    client: new ZoryaClient({
      url: "http://zorya.test",
      clock,
      fetch: (req) => b.server.handle(req),
    }),
    workflows: [quick],
    workerId: "on-b",
    clock,
    heartbeatIntervalMs: 60_000,
    pollWorkflowStarts: {
      ...(params.pollIntervalMs !== "server" && { intervalMs: params.pollIntervalMs ?? POLL_MS }),
      jitter: 0,
    },
    controlSocket: {
      WebSocketImpl: bridgedWebSocket({ server: b.server }),
      reconnectDelayMs: 1_000,
    },
  });
  worker.start();
  cleanups.push(async () => {
    let stopped = false;
    const stopping = worker.stop({ timeoutMs: 0 }).then(() => (stopped = true));
    await driveUntil({ clock, done: () => stopped, stepMs: 50 });
    await stopping;
  });
  await worker.ready();
  await driveUntil({
    clock,
    done: () => b.server.workerWs.connectedCount() === 1 && worker.stats.claimCalls > 0,
  });

  const completed = async (workflowId: string) =>
    (await stack.storage.loadWorkflowStatus(workflowId))?.status === "completed";
  return { clock, a, b, worker, completed };
}

describe("worker wake-ups across instances", () => {
  it("a start queued on an instance without workers wakes a worker attached to another", async () => {
    const { clock, a, worker, completed } = await cluster({ channel: new InMemoryWakeups() });
    const before = worker.stats.wakeups;
    await a.queued.trigger("quick", 21, { workflowId: "via-a" });
    const spent = await driveUntil({ clock, done: () => completed("via-a") });
    expect(spent).toBeLessThan(1_000);
    expect(worker.stats.wakeups).toBeGreaterThan(before);
  });

  it("without a shared channel the worker finds it at its poll", async () => {
    const { clock, a, completed } = await cluster({});
    await a.queued.trigger("quick", 21, { workflowId: "polled" });
    const spent = await driveUntil({ clock, done: () => completed("polled"), stepMs: 50 });
    expect(spent).toBeGreaterThanOrEqual(1_000);
    expect(spent).toBeLessThanOrEqual(POLL_MS + 1_000);
  });

  it("a start queued on the worker's own instance is not published to the others", async () => {
    const channel = new InMemoryWakeups();
    const published: Array<string | undefined> = [];
    channel.onWake({ topic: "starts", handler: (key) => published.push(key) });
    const { clock, b, completed } = await cluster({ channel });
    await b.queued.trigger("quick", 1, { workflowId: "local" });
    await driveUntil({ clock, done: () => completed("local") });
    expect(published).toEqual([]);
  });

  it("with a shared channel the server tells workers to poll every 30 s while connected", async () => {
    const { clock, worker } = await cluster({
      channel: new InMemoryWakeups(),
      pollIntervalMs: "server",
    });
    const before = worker.stats.claimCalls;
    await idleFor({ clock, ms: 120_000 });
    // Two minutes idle: about four polls, not the 5 s default's 24.
    const polls = worker.stats.claimCalls - before;
    expect(polls).toBeGreaterThanOrEqual(3);
    expect(polls).toBeLessThanOrEqual(5);
  });

  it("without a shared channel workers keep their 5 s default", async () => {
    const { clock, worker } = await cluster({ pollIntervalMs: "server" });
    const before = worker.stats.claimCalls;
    await idleFor({ clock, ms: 120_000 });
    const polls = worker.stats.claimCalls - before;
    expect(polls).toBeGreaterThanOrEqual(20);
    expect(polls).toBeLessThanOrEqual(25);
  });
});
