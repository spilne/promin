// ---------------------------------------------------------------------------
// RegistryBackedWorkersProvider — maps WorkerRegistry rows to WorkerDto.
// Pins the retired-worker mapping: a gracefully-stopped worker surfaces as
// its own `retired` status, distinct from a crashed worker's `offline`.
// ---------------------------------------------------------------------------

import { describe, it, expect } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import { InMemoryWorkerRegistry } from "@promin/workflow/distributed";
import { RegistryBackedWorkersProvider, listWorkers } from "../../server/routes/workers.ts";
import type { WorkersResponse } from "../../server/api-types.ts";

describe("RegistryBackedWorkersProvider", () => {
  it("maps a fresh active worker to status=online", async () => {
    const reg = new InMemoryWorkerRegistry();
    await reg.register({ workerId: "w-1", capabilities: [], concurrency: 1 });

    const [dto] = await new RegistryBackedWorkersProvider(reg).listWorkers();
    expect(dto?.status).toBe("online");
    expect(dto?.retiredAt).toBeUndefined();
  });

  it("maps a retired worker to status=retired with a retiredAt timestamp", async () => {
    const reg = new InMemoryWorkerRegistry();
    await reg.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
    await reg.deregister("w-1"); // graceful stop → retired

    const [dto] = await new RegistryBackedWorkersProvider(reg).listWorkers();
    expect(dto?.status).toBe("retired");
    expect(typeof dto?.retiredAt).toBe("string");
  });

  it("a stale-heartbeat active worker is offline, not retired", async () => {
    const reg = new InMemoryWorkerRegistry();
    await reg.register({ workerId: "w-1", capabilities: [], concurrency: 1 });

    // offlineAfterMs=0 → any heartbeat age reads as stale.
    const [dto] = await new RegistryBackedWorkersProvider(reg, { offlineAfterMs: 0 }).listWorkers();
    expect(dto?.status).toBe("offline");
    expect(dto?.retiredAt).toBeUndefined();
  });

  it("measures heartbeat age against the injected clock", async () => {
    const clock = FakeWallClock.create("2026-01-01T00:00:00Z");
    const reg = new InMemoryWorkerRegistry({ clock });
    await reg.register({ workerId: "w-1", capabilities: [], concurrency: 1 });
    const provider = new RegistryBackedWorkersProvider(reg, { offlineAfterMs: 30_000, clock });

    clock.advance(29_999);
    expect((await provider.listWorkers())[0]?.status).toBe("online");

    clock.advance(1);
    expect((await provider.listWorkers())[0]?.status).toBe("offline");

    // A heartbeat on the same clock brings it back.
    await reg.heartbeat("w-1");
    expect((await provider.listWorkers())[0]?.status).toBe("online");
  });
});

describe("GET /api/workers paging", () => {
  it("pages workers in id order, with nextCursor until the last page", async () => {
    const reg = new InMemoryWorkerRegistry();
    for (const id of ["w-3", "w-1", "w-2"]) {
      await reg.register({ workerId: id, capabilities: [], concurrency: 1 });
    }
    const route = listWorkers(new RegistryBackedWorkersProvider(reg));
    const page = async (query: string) =>
      (await (
        await route(new Request(`http://zorya.test/api/workers${query}`))
      ).json()) as WorkersResponse;

    const first = await page("?limit=2");
    expect(first.workers.map((w) => w.workerId)).toEqual(["w-1", "w-2"]);
    expect(first.nextCursor).toBe("w-2");
    const last = await page(`?limit=2&cursor=${first.nextCursor}`);
    expect(last.workers.map((w) => w.workerId)).toEqual(["w-3"]);
    expect(last.nextCursor).toBeUndefined();
    // Default page: every worker, no cursor.
    expect((await page("")).workers).toHaveLength(3);
  });
});
