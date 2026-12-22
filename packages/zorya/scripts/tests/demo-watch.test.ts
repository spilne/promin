import { expect, test } from "bun:test";
import { mkdtemp, mkdir, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { watchDemoSources } from "../demo-watch.ts";

test("watchDemoSources coalesces edits, ignores generated files and stops cleanly", async () => {
  const workspaceRoot = await mkdtemp(path.join(await realpath(os.tmpdir()), "zorya-demo-watch-"));
  const root = path.join(workspaceRoot, "src");
  await mkdir(path.join(root, "dist"), { recursive: true });
  const source = path.join(root, "example.ts");
  const changes: string[] = [];
  const stop = watchDemoSources({
    onChange: (filename) => changes.push(filename),
    workspaceRoot,
    roots: ["src"],
    debounceMs: 100,
  });

  try {
    // Native watchers can start asynchronously. Require an actual event before
    // testing a single burst, without assuming a particular startup latency.
    for (let i = 0; i < 60 && changes.length === 0; i++) {
      await writeFile(source, String(i));
      await Bun.sleep(250);
    }
    expect(changes).toContain(path.join("src", "example.ts"));
    await Bun.sleep(200);
    changes.length = 0;
    await writeFile(source, "one");
    await writeFile(source, "two");
    // Delivery can lag by seconds when every package's tests run at once.
    for (let i = 0; i < 160 && !changes.length; i++) await Bun.sleep(50);
    await writeFile(path.join(root, "dist", "generated.ts"), "generated");
    await Bun.sleep(250);
    expect(changes).toEqual([path.join("src", "example.ts")]);
    stop();
    await writeFile(source, "after stop");
    await Bun.sleep(150);
    expect(changes).toHaveLength(1);
  } finally {
    stop();
    await rm(workspaceRoot, { recursive: true, force: true });
  }
}, 30000);
