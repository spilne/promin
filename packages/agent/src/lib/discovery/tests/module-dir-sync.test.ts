// ---------------------------------------------------------------------------
// `startModuleDirSync` — the watcher path: an event reconciles the file it
// names and reads it once more shortly after, so a local write is loaded
// quickly but still only after two identical reads.
// ---------------------------------------------------------------------------

import { afterEach, describe, expect, it } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FakeWallClock } from "@promin/workflow";
import {
  resolvePollIntervalMs,
  startModuleDirSync,
  type FileReconcileResult,
  type ModuleDirSync,
} from "../module-dir-sync.ts";

const dirs: string[] = [];
const syncs: ModuleDirSync[] = [];
afterEach(async () => {
  for (const sync of syncs.splice(0)) sync.close();
  for (const dir of dirs.splice(0)) await rm(dir, { recursive: true, force: true });
});

async function boot(params: { pollIntervalMs: number }) {
  const dir = await mkdtemp(join(tmpdir(), "promin-module-sync-"));
  dirs.push(dir);
  const clock = FakeWallClock.create(0);
  const modules = new Map<string, unknown>();
  const passes: FileReconcileResult[] = [];
  const errors: string[] = [];
  let emit: (relativePath: string | null) => void = () => {};
  let watcherClosed = false;
  const sync = await startModuleDirSync({
    dir,
    recursive: true,
    extensions: new Set([".ts"]),
    watch: true,
    pollIntervalMs: params.pollIntervalMs,
    clock,
    onModule: ({ filePath, module }) => modules.set(filePath, module["value"]),
    onRemoved: ({ filePath }) => modules.delete(filePath),
    onError: (file) => errors.push(file),
    onReconcile: (result) => passes.push(result),
    watcher: ({ onEvent }) => {
      emit = onEvent;
      return {
        close: () => {
          watcherClosed = true;
        },
      };
    },
  });
  syncs.push(sync);
  /** Wait for `count` more passes (bounded by iterations, not time). */
  const passesAfter = async (before: number, count = 1): Promise<void> => {
    for (let i = 0; i < 1_000 && passes.length < before + count; i++) {
      await new Promise((r) => setTimeout(r, 0));
    }
    expect(passes.length).toBe(before + count);
  };
  return {
    dir,
    clock,
    sync,
    modules,
    passes,
    errors,
    emit: (relativePath: string | null) => emit(relativePath),
    passesAfter,
    watcherClosed: () => watcherClosed,
  };
}

describe("startModuleDirSync — watcher events", () => {
  it("loads a written file after the event's pass and one settle re-read", async () => {
    const h = await boot({ pollIntervalMs: 0 });
    const file = join(h.dir, "a.ts");
    await writeFile(file, `export const value = 1;\n`);
    let before = h.passes.length;
    h.emit("a.ts");
    await h.passesAfter(before);
    expect(h.passes.at(-1)?.pending).toEqual([file]);
    expect(h.modules.size).toBe(0);
    // The re-read is a clock timer; nothing happens until it fires.
    expect(h.clock.pendingCount()).toBe(1);
    before = h.passes.length;
    h.clock.advance(200);
    await h.passesAfter(before);
    expect(h.passes.at(-1)).toEqual({ loaded: [file], unloaded: [], pending: [] });
    expect(h.modules.get(file)).toBe(1);
    expect(h.clock.pendingCount()).toBe(0);
  });

  it("keeps re-reading while the file keeps changing", async () => {
    const h = await boot({ pollIntervalMs: 0 });
    const file = join(h.dir, "a.ts");
    await writeFile(file, `export const value = 1;\n`);
    let before = h.passes.length;
    h.emit("a.ts");
    await h.passesAfter(before);
    await writeFile(file, `export const value = 2;\n`);
    before = h.passes.length;
    h.clock.advance(200);
    await h.passesAfter(before);
    expect(h.passes.at(-1)?.pending).toEqual([file]);
    expect(h.modules.size).toBe(0);
    before = h.passes.length;
    h.clock.advance(200);
    await h.passesAfter(before);
    expect(h.modules.get(file)).toBe(2);
  });

  it("an event only reads the file it names", async () => {
    const h = await boot({ pollIntervalMs: 1_000 });
    await writeFile(join(h.dir, "remote.ts"), `export const value = "half`); // another host, mid-write
    await writeFile(join(h.dir, "local.ts"), `export const value = "local";\n`);
    let before = h.passes.length;
    h.emit("local.ts");
    await h.passesAfter(before);
    before = h.passes.length;
    h.clock.advance(200);
    await h.passesAfter(before);
    expect([...h.modules.keys()]).toEqual([join(h.dir, "local.ts")]);
    // The other file was not read at all: it settles on polls only.
    expect(h.errors).toEqual([]);
    before = h.passes.length;
    h.clock.advance(800);
    await h.passesAfter(before);
    expect(h.passes.at(-1)?.pending).toEqual([join(h.dir, "remote.ts")]);
  });

  it("ignores events for dot files, writer leftovers and other extensions", async () => {
    const h = await boot({ pollIntervalMs: 0 });
    await writeFile(join(h.dir, ".a.ts.77.tmp"), `export const value = 1;\n`);
    await writeFile(join(h.dir, ".a.ts"), `export const value = 1;\n`);
    const before = h.passes.length;
    for (const name of [".a.ts.77.tmp", ".a.ts", "a.ts~", "notes.md", join(".git", "x.ts")]) {
      h.emit(name);
    }
    for (let i = 0; i < 20; i++) await new Promise((r) => setTimeout(r, 0));
    expect(h.passes.length).toBe(before);
    expect(h.clock.pendingCount()).toBe(0);
  });

  it("unloads a removed file after the event's pass and one settle re-read", async () => {
    const h = await boot({ pollIntervalMs: 0 });
    const file = join(h.dir, "a.ts");
    await writeFile(file, `export const value = 1;\n`);
    let before = h.passes.length;
    h.emit("a.ts");
    await h.passesAfter(before);
    before = h.passes.length;
    h.clock.advance(200);
    await h.passesAfter(before);
    expect(h.modules.size).toBe(1);

    await rm(file);
    before = h.passes.length;
    h.emit("a.ts");
    await h.passesAfter(before);
    expect(h.modules.size).toBe(1);
    before = h.passes.length;
    h.clock.advance(200);
    await h.passesAfter(before);
    expect(h.passes.at(-1)).toEqual({ loaded: [], unloaded: [file], pending: [] });
    expect(h.modules.size).toBe(0);
  });

  it("close() stops the watcher and clears the poll and settle timers", async () => {
    const h = await boot({ pollIntervalMs: 1_000 });
    await writeFile(join(h.dir, "a.ts"), `export const value = 1;\n`);
    const before = h.passes.length;
    h.emit("a.ts");
    await h.passesAfter(before);
    expect(h.clock.pendingCount()).toBe(2); // poll interval + settle re-read
    h.sync.close();
    expect(h.clock.pendingCount()).toBe(0);
    expect(h.watcherClosed()).toBe(true);
    h.emit("a.ts");
    h.clock.advance(5_000);
    for (let i = 0; i < 20; i++) await new Promise((r) => setTimeout(r, 0));
    expect(h.passes.length).toBe(before + 1);
    expect(h.modules.size).toBe(0);
  });
});

describe("resolvePollIntervalMs", () => {
  it("polls every 5 s unless turned off or the registry is loaded once", () => {
    expect(resolvePollIntervalMs({})).toBe(5_000);
    expect(resolvePollIntervalMs({ watch: true })).toBe(5_000);
    expect(resolvePollIntervalMs({ watch: false })).toBe(0);
    expect(resolvePollIntervalMs({ watch: false, pollIntervalMs: 250 })).toBe(250);
    expect(resolvePollIntervalMs({ pollIntervalMs: 0 })).toBe(0);
    expect(resolvePollIntervalMs({ pollIntervalMs: false })).toBe(0);
  });
});
