// ---------------------------------------------------------------------------
// `applyDiscovered` with several scanners (replicas) and an operator writing
// to one registry:
//   - a promote is a compare-and-set against the active version the pass read
//   - a scanner with an older view of the folder cannot leave its version
//     active for good
//   - an operator's active version, a gated draft and a disabled entry stay
//     as they are, and a waiting draft costs no write per pass
//   - sync removes an id only after it was missing from several complete
//     scans in a row (when the caller keeps miss counts)
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import type { RegisterAgentInput, RegisteredAgent } from "../../registry/types.ts";
import { InMemoryAgentRegistry } from "../../versioned-registry/in-memory-registries.ts";
import { applyDiscoveredAgents } from "../agent-scanner.ts";
import { applyDiscovered, type SyncMissTracking } from "../apply-discovered.ts";

const backend = (model: string) => ({
  type: "local" as const,
  model: { provider: "mock", id: model },
  role: { inline: { systemPrompt: null, tools: [] } },
});

const file = (model: string): RegisterAgentInput[] => [{ id: "bot", backend: backend(model) }];

/** Counts every write a pass makes. */
class CountingAgentRegistry extends InMemoryAgentRegistry {
  writes = 0;
  override async register(input: RegisterAgentInput): Promise<RegisteredAgent> {
    this.writes += 1;
    return super.register(input);
  }
  override async promote(params: {
    id: string;
    version: string;
    expectedActive?: string | null;
  }): Promise<RegisteredAgent> {
    this.writes += 1;
    return super.promote(params);
  }
}

async function state(registry: InMemoryAgentRegistry): Promise<{
  active: string | undefined;
  versions: string[];
}> {
  return {
    active: (await registry.get({ id: "bot" }))?.version,
    versions: (await registry.versions({ id: "bot" })).map((v) => v.version),
  };
}

describe("applyDiscovered — compare-and-set", () => {
  /** An operator promotes `version` right after the pass has read the versions. */
  class RacingAgentRegistry extends InMemoryAgentRegistry {
    promoteAfterRead: string | null = null;
    override async versions(params: { id: string }): Promise<RegisteredAgent[]> {
      const read = await super.versions(params);
      if (this.promoteAfterRead !== null) {
        const version = this.promoteAfterRead;
        this.promoteAfterRead = null;
        await super.promote({ id: params.id, version });
      }
      return read;
    }
  }

  it("a changed file does not override a version promoted during the pass", async () => {
    const registry = new RacingAgentRegistry();
    await applyDiscoveredAgents({ registry, agents: file("a") }); // v1, file
    await registry.register({ id: "bot", backend: backend("b"), source: "file", promote: true }); // v2
    // The pass reads "v2 is active"; an operator rolls back to v1 before it writes.
    registry.promoteAfterRead = "v1";
    const result = await applyDiscoveredAgents({ registry, agents: file("c") });
    expect(await state(registry)).toEqual({ active: "v1", versions: ["v1", "v2"] });
    expect(result.changed).toEqual([]);
    expect(result.upserted).toEqual(["bot"]);
    expect(result.warnings).toHaveLength(1);
    expect(result.warnings[0]).toContain("next scan");
    // The next pass decides again, on what is active now.
    const next = await applyDiscoveredAgents({ registry, agents: file("c") });
    expect(next.warnings).toEqual([]);
    expect(await state(registry)).toEqual({ active: "v3", versions: ["v1", "v2", "v3"] });
  });

  it("a first registration loses to a version created during the pass", async () => {
    const registry = new (class extends InMemoryAgentRegistry {
      raced = false;
      override async versions(params: { id: string }): Promise<RegisteredAgent[]> {
        const read = await super.versions(params);
        if (!this.raced) {
          this.raced = true;
          await super.register({ id: params.id, backend: backend("operator") });
        }
        return read;
      }
    })();
    const result = await applyDiscoveredAgents({ registry, agents: file("a") });
    expect(result.warnings).toHaveLength(1);
    expect(result.added).toEqual([]);
    expect(await state(registry)).toEqual({ active: "v1", versions: ["v1"] });
    expect((await registry.get({ id: "bot" }))?.source).toBeUndefined();
  });
});

describe("applyDiscovered — which version is active", () => {
  it("a scanner with an older view of the folder cannot leave its version active", async () => {
    const registry = new InMemoryAgentRegistry();
    const older = file("x"); // what a replica with a stale directory view reads
    const newer = file("y"); // what the folder holds now
    await applyDiscoveredAgents({ registry, agents: older });
    expect(await state(registry)).toEqual({ active: "v1", versions: ["v1"] });
    await applyDiscoveredAgents({ registry, agents: newer });
    expect(await state(registry)).toEqual({ active: "v2", versions: ["v1", "v2"] });
    // The stale replica scans: it puts the old text back (v1 is reused).
    await applyDiscoveredAgents({ registry, agents: older });
    expect(await state(registry)).toEqual({ active: "v1", versions: ["v1", "v2"] });
    // The current replica scans again: its text is stored, but not active.
    const repaired = await applyDiscoveredAgents({ registry, agents: newer });
    expect(await state(registry)).toEqual({ active: "v2", versions: ["v1", "v2"] });
    expect(repaired.changed).toEqual(["bot"]);
    expect(repaired.warnings).toEqual([]);
    // Once every replica reads the same text, passes write nothing.
    const settled = await applyDiscoveredAgents({ registry, agents: newer });
    expect(settled.changed).toEqual([]);
    expect(await state(registry)).toEqual({ active: "v2", versions: ["v1", "v2"] });
  });

  interface Case {
    readonly name: string;
    /** Registry state before the scan, built on a file-written v1 with body "a". */
    readonly arrange: (registry: CountingAgentRegistry) => Promise<void>;
    /** Body of the scanned file. */
    readonly scanned: string;
    readonly canAutoPromote?: boolean;
    readonly expected: {
      readonly active: string;
      readonly versions: string[];
      /** Registry writes of the first pass. */
      readonly writes: number;
      /** Warnings of the first pass. */
      readonly warnings: number;
      readonly changed: boolean;
    };
  }

  const cases: Case[] = [
    {
      name: "unchanged file, its own version active: nothing to do",
      arrange: async () => {},
      scanned: "a",
      expected: { active: "v1", versions: ["v1"], writes: 0, warnings: 0, changed: false },
    },
    {
      name: "changed file, file-owned active: the new version becomes active",
      arrange: async () => {},
      scanned: "b",
      expected: { active: "v2", versions: ["v1", "v2"], writes: 1, warnings: 0, changed: true },
    },
    {
      name: "changed file, operator-authored active: the text waits as a draft",
      arrange: async (registry) => {
        await registry.register({ id: "bot", backend: backend("operator"), promote: true }); // v2
      },
      scanned: "b",
      expected: {
        active: "v2",
        versions: ["v1", "v2", "v3"],
        writes: 1,
        warnings: 1,
        changed: true,
      },
    },
    {
      name: "the file's text is the last file version, operator-authored active: left waiting",
      arrange: async (registry) => {
        await registry.register({ id: "bot", backend: backend("b"), source: "file" }); // v2 draft
        await registry.register({ id: "bot", backend: backend("operator"), promote: true }); // v3
      },
      scanned: "b",
      expected: {
        active: "v3",
        versions: ["v1", "v2", "v3"],
        writes: 0,
        warnings: 0,
        changed: false,
      },
    },
    {
      name: "the file's text is the last file version, another file version active: made active",
      arrange: async (registry) => {
        await registry.register({ id: "bot", backend: backend("b"), source: "file" }); // v2 draft
      },
      scanned: "b",
      expected: { active: "v2", versions: ["v1", "v2"], writes: 1, warnings: 0, changed: true },
    },
    {
      name: "the same, behind a promotion gate: left waiting without a write or a warning",
      arrange: async (registry) => {
        await registry.register({ id: "bot", backend: backend("b"), source: "file" }); // v2 draft
      },
      scanned: "b",
      canAutoPromote: false,
      expected: { active: "v1", versions: ["v1", "v2"], writes: 0, warnings: 0, changed: false },
    },
    {
      name: "changed file behind a promotion gate: stored once as a draft, with a warning",
      arrange: async () => {},
      scanned: "b",
      canAutoPromote: false,
      expected: { active: "v1", versions: ["v1", "v2"], writes: 1, warnings: 1, changed: true },
    },
    {
      name: "the file went back to an earlier version's text behind a gate: left waiting",
      arrange: async (registry) => {
        await registry.register({
          id: "bot",
          backend: backend("b"),
          source: "file",
          promote: true,
        }); // v2 active
      },
      scanned: "a",
      canAutoPromote: false,
      expected: { active: "v2", versions: ["v1", "v2"], writes: 0, warnings: 0, changed: false },
    },
    {
      name: "the file went back to an earlier version's text: that version is active again",
      arrange: async (registry) => {
        await registry.register({
          id: "bot",
          backend: backend("b"),
          source: "file",
          promote: true,
        }); // v2 active
      },
      scanned: "a",
      expected: { active: "v1", versions: ["v1", "v2"], writes: 1, warnings: 0, changed: true },
    },
    {
      name: "an operator published the file's text themselves: nothing to do",
      arrange: async (registry) => {
        await registry.register({ id: "bot", backend: backend("b"), promote: true }); // v2, operator
      },
      scanned: "b",
      expected: { active: "v2", versions: ["v1", "v2"], writes: 0, warnings: 0, changed: false },
    },
  ];

  for (const c of cases) {
    it(c.name, async () => {
      const registry = new CountingAgentRegistry();
      await registry.register({ id: "bot", backend: backend("a"), source: "file" }); // v1
      await c.arrange(registry);
      const gate =
        c.canAutoPromote === undefined ? {} : { canAutoPromote: () => c.canAutoPromote === true };
      registry.writes = 0;
      const first = await applyDiscoveredAgents({ registry, agents: file(c.scanned), ...gate });
      expect({
        ...(await state(registry)),
        writes: registry.writes,
        warnings: first.warnings.length,
        changed: first.changed.length > 0,
      }).toEqual(c.expected);
      expect(first.upserted).toEqual(["bot"]);

      // Every further pass over the same file is a no-op: no write, no warning.
      registry.writes = 0;
      for (let pass = 0; pass < 3; pass++) {
        const again = await applyDiscoveredAgents({ registry, agents: file(c.scanned), ...gate });
        expect(again.warnings).toEqual([]);
        expect(again.changed).toEqual([]);
      }
      expect(registry.writes).toBe(0);
      expect(await state(registry)).toEqual({
        active: c.expected.active,
        versions: c.expected.versions,
      });
    });
  }

  it("a waiting draft becomes active once its promotion gate is lifted", async () => {
    const registry = new InMemoryAgentRegistry();
    await applyDiscoveredAgents({ registry, agents: file("a") });
    let gated = true;
    const canAutoPromote = () => !gated;
    await applyDiscoveredAgents({ registry, agents: file("b"), canAutoPromote });
    expect((await state(registry)).active).toBe("v1");
    gated = false;
    await applyDiscoveredAgents({ registry, agents: file("b"), canAutoPromote });
    expect(await state(registry)).toEqual({ active: "v2", versions: ["v1", "v2"] });
  });
});

describe("applyDiscovered — a disabled entry", () => {
  it("stays disabled when its file changes or its version is made active again", async () => {
    const registry = new InMemoryAgentRegistry();
    await applyDiscoveredAgents({ registry, agents: file("a") });
    await registry.setEnabled({ id: "bot", enabled: false });
    await applyDiscoveredAgents({ registry, agents: file("b") });
    expect(await registry.get({ id: "bot" })).toMatchObject({ version: "v2", enabled: false });
    await registry.promote({ id: "bot", version: "v1" });
    await applyDiscoveredAgents({ registry, agents: file("b") });
    expect(await registry.get({ id: "bot" })).toMatchObject({ version: "v2", enabled: false });
  });

  it("is removed by sync and stays disabled when its file comes back", async () => {
    const registry = new InMemoryAgentRegistry();
    await applyDiscoveredAgents({ registry, agents: file("a"), sync: true });
    await registry.setEnabled({ id: "bot", enabled: false });
    // The file is gone from a complete scan, then back.
    const gone = await applyDiscoveredAgents({ registry, agents: [], sync: true });
    expect(gone.deleted).toEqual(["bot"]);
    expect(await registry.get({ id: "bot" })).toBeNull();
    await applyDiscoveredAgents({ registry, agents: file("a"), sync: true });
    expect(await registry.get({ id: "bot" })).toMatchObject({ version: "v1", enabled: false });
  });

  it("stays disabled when an operator removes every version before the next scan", async () => {
    const registry = new InMemoryAgentRegistry();
    await applyDiscoveredAgents({ registry, agents: file("a") });
    await registry.setEnabled({ id: "bot", enabled: false });
    await registry.unregister({ id: "bot" });

    await applyDiscoveredAgents({ registry, agents: file("a") });

    expect(await registry.get({ id: "bot" })).toMatchObject({ version: "v1", enabled: false });
  });

  it("loses its file versions to sync when an operator version stays to carry the switch", async () => {
    const registry = new InMemoryAgentRegistry();
    await applyDiscoveredAgents({ registry, agents: file("a"), sync: true });
    await registry.register({ id: "bot", backend: backend("operator"), promote: true });
    await registry.setEnabled({ id: "bot", enabled: false });
    const gone = await applyDiscoveredAgents({ registry, agents: [], sync: true });
    expect(gone.deleted).toEqual(["bot"]);
    expect(await registry.get({ id: "bot" })).toMatchObject({ version: "v2", enabled: false });
  });
});

describe("applyDiscovered — sync with miss counts", () => {
  const tracking = (threshold: number): SyncMissTracking => ({ counts: new Map(), threshold });

  async function seeded(): Promise<InMemoryAgentRegistry> {
    const registry = new InMemoryAgentRegistry();
    await registry.register({ id: "bot", backend: backend("a"), source: "file" });
    await registry.register({ id: "other", backend: backend("a"), source: "file" });
    return registry;
  }
  const other: RegisterAgentInput[] = [{ id: "other", backend: backend("a") }];

  it("removes an id only after it was missing from `threshold` complete scans in a row", async () => {
    const registry = await seeded();
    const syncMisses = tracking(3);
    const pass = () => applyDiscoveredAgents({ registry, agents: other, sync: true, syncMisses });
    expect((await pass()).deleted).toEqual([]);
    expect((await pass()).deleted).toEqual([]);
    expect(await registry.get({ id: "bot" })).not.toBeNull();
    expect((await pass()).deleted).toEqual(["bot"]);
    expect(await registry.get({ id: "bot" })).toBeNull();
    expect(await registry.get({ id: "other" })).not.toBeNull();
    expect(syncMisses.counts.size).toBe(0);
  });

  it("starts counting again when the id shows up in between", async () => {
    const registry = await seeded();
    const syncMisses = tracking(3);
    const missing = () =>
      applyDiscoveredAgents({ registry, agents: other, sync: true, syncMisses });
    await missing();
    await missing();
    // A scan that could not read every file still proves the ids it did find.
    await applyDiscoveredAgents({
      registry,
      agents: [...other, { id: "bot", backend: backend("a") }],
      sync: true,
      complete: false,
      syncMisses,
    });
    expect((await missing()).deleted).toEqual([]);
    expect((await missing()).deleted).toEqual([]);
    expect((await missing()).deleted).toEqual(["bot"]);
  });

  it("does not count a scan that could not read every file", async () => {
    const registry = await seeded();
    const syncMisses = tracking(2);
    await applyDiscoveredAgents({ registry, agents: other, sync: true, syncMisses });
    for (let i = 0; i < 5; i++) {
      const partial = await applyDiscoveredAgents({
        registry,
        agents: other,
        sync: true,
        complete: false,
        syncMisses,
      });
      expect(partial.deleted).toEqual([]);
    }
    expect(await registry.get({ id: "bot" })).not.toBeNull();
    const second = await applyDiscoveredAgents({ registry, agents: other, sync: true, syncMisses });
    expect(second.deleted).toEqual(["bot"]);
  });

  it("without miss counts a one-shot sync removes at once", async () => {
    const registry = await seeded();
    const result = await applyDiscovered({ registry, discovered: other, sync: true });
    expect(result.deleted).toEqual(["bot"]);
  });
});
