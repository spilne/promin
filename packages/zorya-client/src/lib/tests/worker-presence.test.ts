// ---------------------------------------------------------------------------
// ZoryaWorker presence: it registers and advertises in full once, then
// touches both in place each tick; a server that lost it (declared it dead,
// expired its advertisement, restarted) gets the full register + advertise
// again.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { AGENT_STREAM_PROTOCOL_CAPABILITY } from "@promin/agent";
import { FakeWallClock, InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import { InMemoryWorkerRegistry } from "@promin/workflow/distributed";
import { ZoryaWorker } from "../worker.ts";
import type { ZoryaClient } from "../zorya-client.ts";

const job = workflow<null>({ name: "job" })
  .step("run", () => null)
  .build();

async function flush(): Promise<void> {
  for (let i = 0; i < 20; i++) await Promise.resolve();
}

function setup() {
  const clock = FakeWallClock.create(0);
  const storage = new InMemoryWorkflowStorage({ clock });
  const registry = new InMemoryWorkerRegistry({ clock });
  const sent: string[] = [];
  const incarnations: Array<string | undefined> = [];
  let answer = { registered: true, advertised: true };
  const recording = Object.create(registry) as InMemoryWorkerRegistry;
  recording.register = async (params) => {
    sent.push("register");
    incarnations.push(params.incarnation);
    return registry.register(params);
  };
  const client = {
    url: "http://zorya.test",
    storage,
    workerRegistry: recording,
    advertise: async () => {
      sent.push("advertise");
    },
    touchPresence: async () => {
      sent.push("touch");
      return answer;
    },
    unadvertise: async () => {},
    claimWorkflowStarts: async () => [],
  } as unknown as ZoryaClient;
  const worker = new ZoryaWorker({
    client,
    workflows: [job],
    workerId: "w-presence",
    clock,
    controlSocket: false,
    heartbeatIntervalMs: 10_000,
    pollWorkflowStarts: { intervalMs: 60_000, jitter: 0 },
  });
  /** Let presence ticks run until `count` more calls were sent (bounded). */
  const tick = async (count: number) => {
    const target = sent.length + count;
    for (let i = 0; i < 200 && sent.length < target; i++) {
      clock.advance(1_000);
      await flush();
    }
  };
  return {
    worker,
    sent,
    tick,
    registry,
    incarnations,
    answer: (next: { registered: boolean; advertised: boolean }) => {
      answer = next;
    },
  };
}

describe("ZoryaWorker presence", () => {
  it("registers and advertises once, then only touches", async () => {
    const { worker, registry, sent, tick } = setup();
    worker.start();
    await worker.ready();
    expect(sent).toEqual(["register", "advertise"]);
    expect((await registry.list({ status: "active" }))[0]?.capabilities).toContain(
      AGENT_STREAM_PROTOCOL_CAPABILITY,
    );
    await tick(3);
    expect(sent).toEqual(["register", "advertise", "touch", "touch", "touch"]);
    await worker.stop({ timeoutMs: 0 });
  });

  it("registers and advertises in full again when the server lost the worker", async () => {
    const { worker, sent, tick, answer } = setup();
    worker.start();
    await worker.ready();
    await tick(1);
    answer({ registered: false, advertised: true });
    await tick(3);
    expect(sent).toEqual(["register", "advertise", "touch", "touch", "register", "advertise"]);
    answer({ registered: true, advertised: false });
    await tick(3);
    expect(sent.slice(6)).toEqual(["touch", "register", "advertise"]);
    answer({ registered: true, advertised: true });
    await tick(1);
    expect(sent.slice(9)).toEqual(["touch"]);
    await worker.stop({ timeoutMs: 0 });
  });

  it("registers under a fresh incarnation per start; a stale one cannot revive it after stop", async () => {
    const { worker, registry, incarnations } = setup();
    worker.start();
    await worker.ready();
    await worker.stop();
    const [first] = incarnations;
    expect((await registry.list())[0]?.status).toBe("retired");
    expect(first).toEqual(expect.any(String));
    // A register of the stopped incarnation, retried late: still retired.
    await registry.register({
      workerId: "w-presence",
      capabilities: [],
      concurrency: 1,
      incarnation: first!,
    });
    expect((await registry.list())[0]?.status).toBe("retired");

    worker.start();
    await worker.ready();
    expect(incarnations).toHaveLength(2);
    expect(incarnations[1]).not.toBe(first);
    expect((await registry.list())[0]?.status).toBe("active");
    await worker.stop({ timeoutMs: 0 });
  });
});
