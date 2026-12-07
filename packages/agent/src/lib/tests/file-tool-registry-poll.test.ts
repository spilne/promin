// ---------------------------------------------------------------------------
// `createFileToolRegistry` over a directory other hosts write to: a poll
// loads new tool files, reloads changed ones and unloads removed ones —
// each only after two polls in a row read the same thing — and never imports
// dot files or writer leftovers.
// ---------------------------------------------------------------------------

import { afterEach, describe, expect, it } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FakeWallClock } from "@promin/workflow";
import {
  createFileToolRegistry,
  type FileToolRegistryConfig,
  type ToolRegistry,
} from "../tool-registry.ts";

function toolFile(name: string, result: string = name): string {
  return [
    `export default {`,
    `  name: "${name}",`,
    `  description: "test tool ${name}",`,
    `  parameters: { parse: (x) => x },`,
    `  execute: async () => "${result}",`,
    `};`,
    ``,
  ].join("\n");
}

const dirs: string[] = [];
const registries: ToolRegistry[] = [];
afterEach(async () => {
  for (const registry of registries.splice(0)) registry.close();
  for (const dir of dirs.splice(0)) await rm(dir, { recursive: true, force: true });
});

interface Harness {
  readonly dir: string;
  readonly clock: FakeWallClock;
  readonly registry: ToolRegistry;
  readonly loaded: string[];
  readonly unloaded: string[];
  readonly errors: string[];
  /** Fire the next poll and wait for its pass; returns the files it left pending. */
  poll(): Promise<string[]>;
  names(): string[];
}

async function boot(
  files: Record<string, string> = {},
  extra: Partial<FileToolRegistryConfig> = {},
): Promise<Harness> {
  const dir = await mkdtemp(join(tmpdir(), "promin-tool-poll-"));
  dirs.push(dir);
  for (const [name, content] of Object.entries(files)) await writeFile(join(dir, name), content);
  const clock = FakeWallClock.create(0);
  const loaded: string[] = [];
  const unloaded: string[] = [];
  const errors: string[] = [];
  const passes: string[][] = [];
  const registry = await createFileToolRegistry({
    dir,
    watch: false,
    pollIntervalMs: 1_000,
    clock,
    onLoad: (name) => loaded.push(name),
    onUnload: (name) => unloaded.push(name),
    onError: (file) => errors.push(file),
    onReconcile: (result) => passes.push(result.pending),
    ...extra,
  });
  registries.push(registry);
  return {
    dir,
    clock,
    registry,
    loaded,
    unloaded,
    errors,
    names: () => Object.keys(registry.getTools()).sort(),
    async poll() {
      const before = passes.length;
      clock.advance(1_000);
      for (let i = 0; i < 1_000 && passes.length === before; i++) {
        await new Promise((r) => setTimeout(r, 0));
      }
      expect(passes.length).toBe(before + 1);
      return passes[passes.length - 1]!;
    },
  };
}

describe("createFileToolRegistry — polling", () => {
  it("loads a tool file another host wrote, once two polls read the same bytes", async () => {
    const h = await boot({ "alpha.ts": toolFile("alpha") });
    expect(h.names()).toEqual(["alpha"]);
    await writeFile(join(h.dir, "beta.ts"), toolFile("beta"));
    expect(await h.poll()).toEqual([join(h.dir, "beta.ts")]);
    expect(h.names()).toEqual(["alpha"]);
    expect(await h.poll()).toEqual([]);
    expect(h.names()).toEqual(["alpha", "beta"]);
    expect(h.loaded).toEqual(["alpha", "beta"]);
  });

  it("reloads a changed tool file and runs its new code", async () => {
    const h = await boot({ "alpha.ts": toolFile("alpha", "v1") });
    const run = async (): Promise<unknown> => h.registry.getTools()["alpha"]!.execute({});
    expect(await run()).toBe("v1");
    await writeFile(join(h.dir, "alpha.ts"), toolFile("alpha", "v2"));
    await h.poll();
    expect(await run()).toBe("v1");
    await h.poll();
    expect(await run()).toBe("v2");
  });

  it("does not import a file that is still being written", async () => {
    const h = await boot();
    const full = toolFile("slow");
    const file = join(h.dir, "slow.ts");
    // Each poll reads a longer prefix: never the same bytes twice.
    for (const end of [20, 60, 90]) {
      await writeFile(file, full.slice(0, end));
      expect(await h.poll()).toEqual([file]);
    }
    await writeFile(file, full);
    expect(await h.poll()).toEqual([file]);
    expect(h.names()).toEqual([]);
    expect(h.errors).toEqual([]); // no partial module was ever imported
    await h.poll();
    expect(h.names()).toEqual(["slow"]);
  });

  it("unloads a removed tool once two polls in a row found its file gone", async () => {
    const h = await boot({ "alpha.ts": toolFile("alpha"), "beta.ts": toolFile("beta") });
    await rm(join(h.dir, "beta.ts"));
    expect(await h.poll()).toEqual([join(h.dir, "beta.ts")]);
    expect(h.names()).toEqual(["alpha", "beta"]);
    await h.poll();
    expect(h.names()).toEqual(["alpha"]);
    expect(h.unloaded).toEqual(["beta"]);
  });

  it("keeps a tool whose file one listing missed", async () => {
    const h = await boot({ "alpha.ts": toolFile("alpha") });
    await rm(join(h.dir, "alpha.ts"));
    await h.poll();
    await writeFile(join(h.dir, "alpha.ts"), toolFile("alpha"));
    await h.poll();
    await h.poll();
    expect(h.names()).toEqual(["alpha"]);
    expect(h.unloaded).toEqual([]);
    expect(h.loaded).toEqual(["alpha"]); // same bytes: not imported again
  });

  it("never loads dot files or writer leftovers, at boot or on a poll", async () => {
    const h = await boot({
      "alpha.ts": toolFile("alpha"),
      ".hidden.ts": toolFile("hidden"),
      ".alpha.ts.1f2e.tmp": toolFile("temp"),
    });
    expect(h.names()).toEqual(["alpha"]);
    await writeFile(join(h.dir, ".late.ts"), toolFile("late"));
    await writeFile(join(h.dir, ".beta.ts.9a8b.tmp"), toolFile("temp2"));
    await writeFile(join(h.dir, "beta.ts~"), toolFile("backup"));
    expect(await h.poll()).toEqual([]);
    expect(await h.poll()).toEqual([]);
    expect(h.names()).toEqual(["alpha"]);
    expect(h.errors).toEqual([]);
  });

  it("imports unchanged bytes once, however many polls pass", async () => {
    const counter = `__toolPollEvals_${process.pid}_${Math.random().toString(36).slice(2)}`;
    const count = (): unknown => Reflect.get(globalThis, counter);
    const h = await boot({
      "alpha.ts":
        `globalThis[${JSON.stringify(counter)}] = (globalThis[${JSON.stringify(counter)}] ?? 0) + 1;\n` +
        toolFile("alpha"),
    });
    try {
      for (let i = 0; i < 4; i++) await h.poll();
      expect(count()).toBe(1);
      expect(h.loaded).toEqual(["alpha"]);
    } finally {
      Reflect.deleteProperty(globalThis, counter);
    }
  });

  it("reports a file that does not import once, and loads it when it is fixed", async () => {
    const h = await boot({ "broken.ts": `export default {` });
    expect(h.errors).toEqual([join(h.dir, "broken.ts")]);
    await h.poll();
    await h.poll();
    expect(h.errors).toHaveLength(1);
    await writeFile(join(h.dir, "broken.ts"), toolFile("fixed"));
    await h.poll();
    await h.poll();
    expect(h.names()).toEqual(["fixed"]);
  });
});

describe("createFileToolRegistry — poll timer", () => {
  it("close() clears the poll timer", async () => {
    const h = await boot({ "alpha.ts": toolFile("alpha") });
    expect(h.clock.pendingCount()).toBe(1);
    h.registry.close();
    expect(h.clock.pendingCount()).toBe(0);
    h.clock.advance(10_000);
    expect(h.registry.getTools()).toEqual({});
  });

  it("pollIntervalMs 0 or false starts no timer; watch: false alone loads once", async () => {
    for (const extra of [
      { pollIntervalMs: 0 },
      { pollIntervalMs: false as const },
      { pollIntervalMs: undefined },
    ]) {
      const h = await boot({ "alpha.ts": toolFile("alpha") }, extra);
      expect(h.clock.pendingCount()).toBe(0);
      expect(h.names()).toEqual(["alpha"]);
    }
  });

  it("polls every 5 s by default while watching", async () => {
    const dir = await mkdtemp(join(tmpdir(), "promin-tool-poll-"));
    dirs.push(dir);
    const clock = FakeWallClock.create(0);
    let passes = 0;
    const registry = await createFileToolRegistry({ dir, clock, onReconcile: () => passes++ });
    registries.push(registry);
    expect(clock.pendingCount()).toBe(1);
    const afterBoot = passes;
    clock.advance(4_999);
    clock.advance(1);
    for (let i = 0; i < 1_000 && passes === afterBoot; i++) {
      await new Promise((r) => setTimeout(r, 0));
    }
    expect(passes).toBe(afterBoot + 1);
  });
});
