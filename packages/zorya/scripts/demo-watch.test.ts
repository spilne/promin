import { afterEach, expect, test } from "bun:test";
import { mkdtemp, mkdir, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { watchDemoSources } from "./demo-watch.ts";

const tempRoots: string[] = [];
afterEach(async () => {
  await Promise.all(tempRoots.splice(0).map((root) => rm(root, { recursive: true, force: true })));
});

test("watchDemoSources reports source edits and debounces bursts", async () => {
  const workspaceRoot = await mkdtemp(path.join(os.tmpdir(), "zorya-demo-watch-"));
  tempRoots.push(workspaceRoot);
  const root = path.join(workspaceRoot, "src");
  await mkdir(root, { recursive: true });
  const changes: string[] = [];
  const stop = watchDemoSources((filename) => changes.push(filename), {
    workspaceRoot,
    roots: ["src"],
    debounceMs: 150,
  });

  try {
    await Bun.sleep(100);
    await writeFile(path.join(root, "second.ts"), "one");
    await new Promise((resolve) => setTimeout(resolve, 15));
    await writeFile(path.join(root, "second.ts"), "two");
    for (let i = 0; i < 40 && !changes.length; i++) await Bun.sleep(50);

    expect(changes).toHaveLength(1);
    expect(changes[0]).toMatch(/^src[\\/]second\.ts$/);
  } finally {
    stop();
  }
});

test("watchDemoSources ignores generated output paths and stops cleanly", async () => {
  const workspaceRoot = await mkdtemp(path.join(os.tmpdir(), "zorya-demo-watch-"));
  tempRoots.push(workspaceRoot);
  const root = path.join(workspaceRoot, "src");
  await mkdir(path.join(root, "dist"), { recursive: true });
  const changes: string[] = [];
  const stop = watchDemoSources((filename) => changes.push(filename), {
    workspaceRoot,
    roots: ["src"],
    debounceMs: 10,
  });
  await writeFile(path.join(root, "dist", "generated.ts"), "generated");
  await new Promise((resolve) => setTimeout(resolve, 50));
  stop();

  expect(changes).toEqual([]);
});
