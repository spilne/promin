// ---------------------------------------------------------------------------
// Scanners over a folder other processes write to:
//   - dot files and writer leftovers (`.x.md`, `*.tmp`, `x.md~`) are skipped
//   - a module is imported per content hash: same bytes once, new bytes
//     always, whatever the mtime says
//   - a scan loop applies new content only after it read the same bytes on
//     two ticks in a row — except on its first tick (boot)
//   - sync removes an id only after several complete scans without it
// ---------------------------------------------------------------------------

import { afterEach, describe, expect, it } from "bun:test";
import { mkdir, mkdtemp, rm, utimes, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FakeWallClock } from "@promin/workflow";
import type { RegisterAgentInput, RegisteredAgent } from "../../registry/types.ts";
import type { RegisterFragmentInput, RegisteredFragment } from "../../fragments/types.ts";
import {
  InMemoryAgentRegistry,
  InMemoryFragmentRegistry,
  InMemorySkillRegistry,
} from "../../versioned-registry/in-memory-registries.ts";
import { AgentScanner, startAgentScanLoop } from "../agent-scanner.ts";
import { FragmentScanner, startFragmentScanLoop } from "../fragment-scanner.ts";
import { SkillScanner, startSkillScanLoop } from "../skill-scanner.ts";

const roots: string[] = [];
async function tempRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "scan-settle-"));
  roots.push(root);
  return root;
}
afterEach(async () => {
  for (const root of roots.splice(0)) await rm(root, { recursive: true, force: true });
});

const agentSrc = (id: string, model = "x"): string =>
  `export const a = { id: ${JSON.stringify(id)}, backend: { type: "local", model: { provider: "anthropic", id: ${JSON.stringify(model)} }, role: { inline: { systemPrompt: null, tools: [] } } } };\n`;

const skillMd = (params: { name: string; body: string; version?: string }): string =>
  `---\nname: ${params.name}\ndescription: A skill.\n${
    params.version !== undefined ? `version: ${params.version}\n` : ""
  }---\n\n${params.body}\n`;

describe("scanners skip dot files and writer leftovers", () => {
  const LEFTOVERS = (ext: string): string[] => [
    `.hidden${ext}`,
    `.real${ext}.48213.tmp`,
    `real${ext}.tmp`,
    `real${ext}~`,
  ];

  it("FragmentScanner", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "real.md"), "Be polite.");
    // Empty, as an exclusive-create temp file is before its first write.
    for (const name of LEFTOVERS(".md")) await writeFile(join(root, name), "");
    await writeFile(join(root, ".draft.md"), "Half a thought");
    // The whole name set is considered even when the caller widens extensions.
    const scan = await FragmentScanner.scanFolder(root, { extensions: [".md", ".tmp", "~"] });
    expect(scan.fragments).toEqual([{ id: "real", content: "Be polite." }]);
    expect(scan.errors).toEqual([]);
  });

  it("SkillScanner", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "real.md"), skillMd({ name: "real", body: "# Steps" }));
    for (const name of LEFTOVERS(".md")) await writeFile(join(root, name), "");
    await writeFile(join(root, ".draft.md"), skillMd({ name: "draft", body: "# Draft" }));
    await writeFile(
      join(root, ".mod.ts"),
      `export const s = { id: "dot-module", description: "x", body: "x" };`,
    );
    const scan = await SkillScanner.scanFolder(root);
    expect(scan.skills.map((s) => s.id)).toEqual(["real"]);
    expect(scan.errors).toEqual([]);
  });

  it("AgentScanner", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "real.ts"), agentSrc("real"));
    await writeFile(join(root, ".real.ts"), agentSrc("dot-file"));
    await writeFile(join(root, ".real.ts.48213.tmp"), agentSrc("temp-file"));
    await writeFile(join(root, "real.ts~"), agentSrc("backup"));
    const scan = await AgentScanner.scanFolder(root, { extensions: [".ts", ".tmp", "~"] });
    expect(scan.agents.map((a) => a.id)).toEqual(["real"]);
    expect(scan.errors).toEqual([]);
  });
});

describe("module import is keyed on content, not mtime", () => {
  const FIXED = new Date("2024-01-01T00:00:00Z");

  it("AgentScanner re-imports new bytes written under the same mtime", async () => {
    const root = await tempRoot();
    const file = join(root, "bot.ts");
    const scanner = new AgentScanner({ cacheBust: true });
    await writeFile(file, agentSrc("bot", "first"));
    await utimes(file, FIXED, FIXED);
    expect((await scanner.scan(root)).agents[0]?.backend).toMatchObject({
      model: { id: "first" },
    });
    await writeFile(file, agentSrc("bot", "second"));
    await utimes(file, FIXED, FIXED);
    expect((await scanner.scan(root)).agents[0]?.backend).toMatchObject({
      model: { id: "second" },
    });
  });

  it("SkillScanner re-imports new bytes written under the same mtime", async () => {
    const root = await tempRoot();
    const file = join(root, "s.ts");
    const scanner = new SkillScanner({ cacheBust: true });
    const src = (body: string) =>
      `export const s = { id: "s", description: "x", body: ${JSON.stringify(body)} };\n`;
    await writeFile(file, src("first"));
    await utimes(file, FIXED, FIXED);
    expect((await scanner.scan(root)).skills[0]?.body).toBe("first");
    await writeFile(file, src("second"));
    await utimes(file, FIXED, FIXED);
    expect((await scanner.scan(root)).skills[0]?.body).toBe("second");
  });

  it("the same bytes are imported once, however often the mtime moves", async () => {
    const root = await tempRoot();
    const file = join(root, "bot.ts");
    const counter = `__scanSettleEvals_${process.pid}_${Math.random().toString(36).slice(2)}`;
    const evaluations = (): unknown => Reflect.get(globalThis, counter);
    await writeFile(
      file,
      `globalThis[${JSON.stringify(counter)}] = (globalThis[${JSON.stringify(counter)}] ?? 0) + 1;\n` +
        agentSrc("bot"),
    );
    const scanner = new AgentScanner({ cacheBust: true });
    try {
      await scanner.scan(root);
      expect(evaluations()).toBe(1);
      await utimes(file, FIXED, FIXED);
      expect((await scanner.scan(root)).agents.map((a) => a.id)).toEqual(["bot"]);
      await utimes(file, new Date("2025-06-01T00:00:00Z"), new Date("2025-06-01T00:00:00Z"));
      await scanner.scan(root);
      expect(evaluations()).toBe(1);
    } finally {
      Reflect.deleteProperty(globalThis, counter);
    }
  });
});

describe("scan loops settle new content before applying it", () => {
  /** Counts registry writes. */
  class CountingFragmentRegistry extends InMemoryFragmentRegistry {
    writes = 0;
    override async register(input: RegisterFragmentInput): Promise<RegisteredFragment> {
      this.writes += 1;
      return super.register(input);
    }
  }

  it("applies everything on the first tick, so an awaited boot scan registers at once", async () => {
    const root = await tempRoot();
    await writeFile(join(root, "tone.md"), "Be polite.");
    const registry = new InMemoryFragmentRegistry();
    const loop = startFragmentScanLoop({ registry, root, clock: FakeWallClock.create(0) });
    try {
      const boot = await loop.tick();
      expect(boot.added).toEqual(["tone"]);
      expect(boot.pending).toEqual([]);
      expect((await registry.get({ id: "tone" }))?.content).toBe("Be polite.");
    } finally {
      loop.stop();
    }
  });

  it("holds a file caught mid-write until the same bytes are read twice in a row", async () => {
    const root = await tempRoot();
    const file = join(root, "tone.md");
    await writeFile(file, "Be polite.");
    const registry = new CountingFragmentRegistry();
    const loop = startFragmentScanLoop({ registry, root, clock: FakeWallClock.create(0) });
    try {
      await loop.tick();
      const writesAtBoot = registry.writes;

      await writeFile(file, "Be polite, and al"); // a prefix of what is being written
      const partial = await loop.tick();
      expect(partial.pending).toEqual([file]);
      expect(partial.changed).toEqual([]);

      await writeFile(file, "Be polite, and always cite sources.");
      const complete = await loop.tick();
      expect(complete.pending).toEqual([file]); // new bytes again: seen once
      expect(registry.writes).toBe(writesAtBoot);
      expect((await registry.get({ id: "tone" }))?.content).toBe("Be polite.");

      const settled = await loop.tick();
      expect(settled.pending).toEqual([]);
      expect(settled.changed).toEqual(["tone"]);
      expect(await registry.get({ id: "tone" })).toMatchObject({
        version: "v2",
        content: "Be polite, and always cite sources.",
      });
      // The truncated text was never stored.
      expect((await registry.versions({ id: "tone" })).map((v) => v.version)).toEqual(["v1", "v2"]);

      // Unchanged from here on: ticks cost no registry write.
      const writesWhenSettled = registry.writes;
      for (let i = 0; i < 3; i++) expect((await loop.tick()).pending).toEqual([]);
      expect(registry.writes).toBe(writesWhenSettled);
    } finally {
      loop.stop();
    }
  });

  it("a file added after boot is applied on the second tick that reads it", async () => {
    const root = await tempRoot();
    const registry = new InMemoryAgentRegistry();
    const loop = startAgentScanLoop({ registry, root, clock: FakeWallClock.create(0) });
    try {
      await loop.tick();
      const file = join(root, "support.ts");
      await writeFile(file, agentSrc("support"));
      const first = await loop.tick();
      expect(first.pending).toEqual([file]);
      expect(first.added).toEqual([]);
      expect(await registry.get({ id: "support" })).toBeNull();
      const second = await loop.tick();
      expect(second.pending).toEqual([]);
      expect(second.added).toEqual(["support"]);
    } finally {
      loop.stop();
    }
  });

  it("a truncated skill is never registered under its pinned version", async () => {
    const root = await tempRoot();
    const file = join(root, "debug.md");
    const full = skillMd({
      name: "debug",
      version: "1.0",
      body: "# Steps\n\n1. Reproduce.\n2. Bisect.",
    });
    const registry = new InMemorySkillRegistry();
    const loop = startSkillScanLoop({ registry, root, clock: FakeWallClock.create(0) });
    try {
      await loop.tick();
      await writeFile(file, full.slice(0, full.indexOf("1. Reproduce") + 5)); // readable, but cut short
      const partial = await loop.tick();
      expect(partial.pending).toEqual([file]);
      expect(await registry.get({ id: "debug" })).toBeNull();

      await writeFile(file, full);
      await loop.tick();
      const settled = await loop.tick();
      expect(settled.warnings).toEqual([]);
      expect(settled.added).toEqual(["debug"]);
      expect(await registry.get({ id: "debug" })).toMatchObject({
        version: "1.0",
        body: "# Steps\n\n1. Reproduce.\n2. Bisect.",
      });
    } finally {
      loop.stop();
    }
  });

  it("sync does not count a file that is still settling as missing", async () => {
    const root = await tempRoot();
    const file = join(root, "tone.md");
    await writeFile(file, "Be polite.");
    const registry = new InMemoryFragmentRegistry();
    const loop = startFragmentScanLoop({
      registry,
      root,
      sync: true,
      syncAfterMisses: 1,
      clock: FakeWallClock.create(0),
    });
    try {
      await loop.tick();
      // The file is replaced by a differently named one that keeps changing.
      await rm(file);
      for (let i = 0; i < 4; i++) {
        await writeFile(join(root, "tone-2.md"), `draft ${i}`);
        const tick = await loop.tick();
        expect(tick.pending).toEqual([join(root, "tone-2.md")]);
        expect(tick.deleted).toEqual([]);
      }
      expect(await registry.get({ id: "tone" })).not.toBeNull();
    } finally {
      loop.stop();
    }
  });
});

describe("scan loops remove with sync only after several misses", () => {
  /** Counts register calls. */
  class CountingAgentRegistry extends InMemoryAgentRegistry {
    registers = 0;
    override async register(input: RegisterAgentInput): Promise<RegisteredAgent> {
      this.registers += 1;
      return super.register(input);
    }
  }

  it("an agent is removed on the third complete scan in a row without its file (default)", async () => {
    const root = await tempRoot();
    const file = join(root, "live.ts");
    await writeFile(file, agentSrc("live"));
    const registry = new CountingAgentRegistry();
    const loop = startAgentScanLoop({ registry, root, sync: true, clock: FakeWallClock.create(0) });
    try {
      expect((await loop.tick()).added).toEqual(["live"]);
      await rm(file);
      expect((await loop.tick()).deleted).toEqual([]);
      expect((await loop.tick()).deleted).toEqual([]);
      expect(await registry.get({ id: "live" })).not.toBeNull();
      expect((await loop.tick()).deleted).toEqual(["live"]);
      expect(await registry.get({ id: "live" })).toBeNull();
    } finally {
      loop.stop();
    }
  });

  it("a listing that misses a file once or twice removes nothing and writes nothing", async () => {
    const root = await tempRoot();
    const file = join(root, "live.ts");
    const src = agentSrc("live");
    await writeFile(file, src);
    const registry = new CountingAgentRegistry();
    const loop = startAgentScanLoop({ registry, root, sync: true, clock: FakeWallClock.create(0) });
    try {
      await loop.tick();
      const registers = registry.registers;
      for (let round = 0; round < 3; round++) {
        await rm(file); // missing from two scans …
        expect((await loop.tick()).deleted).toEqual([]);
        expect((await loop.tick()).deleted).toEqual([]);
        await writeFile(file, src); // … then listed again with the same bytes
        await loop.tick();
        await loop.tick();
      }
      expect(await registry.get({ id: "live" })).toMatchObject({ version: "v1" });
      expect(registry.registers).toBe(registers);
    } finally {
      loop.stop();
    }
  });

  it("syncAfterMisses sets how many scans a skill and a fragment must be missing from", async () => {
    const root = await tempRoot();
    await mkdir(join(root, "skills"));
    await mkdir(join(root, "fragments"));
    const skillFile = join(root, "skills", "debug.md");
    const fragmentFile = join(root, "fragments", "tone.md");
    await writeFile(skillFile, skillMd({ name: "debug", body: "# Steps" }));
    await writeFile(fragmentFile, "Be polite.");
    const skills = new InMemorySkillRegistry();
    const fragments = new InMemoryFragmentRegistry();
    const clock = FakeWallClock.create(0);
    const skillLoop = startSkillScanLoop({
      registry: skills,
      root: join(root, "skills"),
      sync: true,
      syncAfterMisses: 2,
      clock,
    });
    const fragmentLoop = startFragmentScanLoop({
      registry: fragments,
      root: join(root, "fragments"),
      sync: true,
      syncAfterMisses: 1,
      clock,
    });
    try {
      await skillLoop.tick();
      await fragmentLoop.tick();
      await rm(skillFile);
      await rm(fragmentFile);
      expect((await fragmentLoop.tick()).deleted).toEqual(["tone"]);
      expect((await skillLoop.tick()).deleted).toEqual([]);
      expect((await skillLoop.tick()).deleted).toEqual(["debug"]);
    } finally {
      skillLoop.stop();
      fragmentLoop.stop();
    }
  });
});
