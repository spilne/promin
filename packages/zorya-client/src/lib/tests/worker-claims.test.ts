// ---------------------------------------------------------------------------
// ZoryaWorker claim calls: an unanswered claim's id is reused, so the server
// hands back the starts it claimed instead of stranding them; and the claim
// heartbeat is held under the reclaim window the server reports.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { FakeWallClock, InMemoryWorkflowStorage, workflow } from "@promin/workflow";
import { InMemoryWorkerRegistry } from "@promin/workflow/distributed";
import { ZoryaWorker, type ZoryaWorkerErrorEvent } from "../worker.ts";
import type { WorkflowStartClaimBatch, ZoryaClient } from "../zorya-client.ts";

const job = workflow<null>({ name: "job" })
  .step("run", () => null)
  .build();

async function flush(): Promise<void> {
  for (let i = 0; i < 20; i++) await Promise.resolve();
}

function setup(params: {
  claim: (claimId: string | undefined) => Promise<WorkflowStartClaimBatch>;
  claimHeartbeatMs?: number;
}) {
  const clock = FakeWallClock.create(0);
  const storage = new InMemoryWorkflowStorage({ clock });
  const registry = new InMemoryWorkerRegistry({ clock });
  const client = {
    url: "http://zorya.test",
    storage,
    workerRegistry: registry,
    advertise: async () => {},
    touchPresence: async () => ({ registered: true, advertised: true }),
    unadvertise: async () => {},
    claimWorkflowStarts: async (p: { claimId?: string }) => params.claim(p.claimId),
  } as unknown as ZoryaClient;
  const errors: ZoryaWorkerErrorEvent[] = [];
  const worker = new ZoryaWorker({
    client,
    workflows: [job],
    workerId: "w-claims",
    clock,
    controlSocket: false,
    pollWorkflowStarts: {
      intervalMs: 1_000,
      jitter: 0,
      ...(params.claimHeartbeatMs !== undefined && { claimHeartbeatMs: params.claimHeartbeatMs }),
    },
    onError: (e) => errors.push(e),
  });
  return { clock, worker, errors };
}

describe("ZoryaWorker claim calls", () => {
  it("reuses an unanswered claim's id, and claims afresh once answered", async () => {
    const ids: Array<string | undefined> = [];
    let calls = 0;
    const { clock, worker } = setup({
      claim: async (claimId) => {
        ids.push(claimId);
        calls++;
        if (calls === 1) throw new Error("answer lost");
        return [];
      },
    });
    worker.start();
    await worker.ready();
    for (let i = 0; i < 50 && ids.length < 3; i++) {
      clock.advance(1_000);
      await flush();
    }
    expect(ids.length).toBeGreaterThanOrEqual(3);
    expect(ids[0]).toBeDefined();
    expect(ids[1]).toBe(ids[0]);
    expect(ids[2]).not.toBe(ids[0]);
    await worker.stop({ timeoutMs: 0 });
  });

  it("holds the claim heartbeat under the server's reclaim window, reporting an unsafe setting", async () => {
    const { clock, worker, errors } = setup({
      claimHeartbeatMs: 30_000,
      claim: async () => Object.assign([], { reclaimAfterMs: 6_000 }),
    });
    worker.start();
    await worker.ready();
    clock.advance(1_000);
    await flush();
    expect((worker as unknown as { claimHeartbeatMs: number }).claimHeartbeatMs).toBe(2_000);
    const reported = errors.filter((e) => String(e.error).includes("reclaim window"));
    expect(reported).toHaveLength(1);
    // A second answer with the same window reports nothing more.
    clock.advance(1_000);
    await flush();
    expect(errors.filter((e) => String(e.error).includes("reclaim window"))).toHaveLength(1);
    await worker.stop({ timeoutMs: 0 });
  });

  it("lowers the default heartbeat quietly", async () => {
    const { clock, worker, errors } = setup({
      claim: async () => Object.assign([], { reclaimAfterMs: 30_000 }),
    });
    worker.start();
    await worker.ready();
    clock.advance(1_000);
    await flush();
    expect((worker as unknown as { claimHeartbeatMs: number }).claimHeartbeatMs).toBe(10_000);
    expect(errors).toEqual([]);
    await worker.stop({ timeoutMs: 0 });
  });
});
