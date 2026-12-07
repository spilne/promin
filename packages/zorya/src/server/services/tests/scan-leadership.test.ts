// ---------------------------------------------------------------------------
// Scan leadership: instances sharing a lease store take turns reconciling a
// scanned folder; one that stops hands over at once.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { InMemoryLeaderLeases } from "@promin/workflow/scheduler";
import { scanLeadershipFor } from "../scan-leadership.ts";

describe("scanLeadershipFor", () => {
  it("lets a process without a cluster always scan", async () => {
    const alone = scanLeadershipFor({ cluster: undefined, key: "agent-scan", intervalMs: 1_000 });
    expect(alone.shouldScan).toBeUndefined();
    await alone.release();
  });

  it("gives one of two instances the scan, and the other once the first releases", async () => {
    const leases = new InMemoryLeaderLeases();
    const a = scanLeadershipFor({
      cluster: { instanceId: "a", leases },
      key: "agent-scan",
      intervalMs: 1_000,
    });
    const b = scanLeadershipFor({
      cluster: { instanceId: "b", leases },
      key: "agent-scan",
      intervalMs: 1_000,
    });
    expect(await a.shouldScan!()).toBe(true);
    expect(await b.shouldScan!()).toBe(false);
    // The holder keeps it tick after tick.
    expect(await a.shouldScan!()).toBe(true);
    expect(await b.shouldScan!()).toBe(false);

    await a.release();
    expect(await b.shouldScan!()).toBe(true);
    expect(await a.shouldScan!()).toBe(false);
    await b.release();
  });

  it("keeps the folders apart: each key has its own leader", async () => {
    const leases = new InMemoryLeaderLeases();
    const agents = scanLeadershipFor({
      cluster: { instanceId: "a", leases },
      key: "agent-scan",
      intervalMs: 1_000,
    });
    const skills = scanLeadershipFor({
      cluster: { instanceId: "b", leases },
      key: "skill-scan",
      intervalMs: 1_000,
    });
    expect(await agents.shouldScan!()).toBe(true);
    expect(await skills.shouldScan!()).toBe(true);
  });
});
