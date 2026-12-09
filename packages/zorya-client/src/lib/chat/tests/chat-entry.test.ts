// ---------------------------------------------------------------------------
// The `./chat` entry is bundled into browser apps: everything it loads at
// runtime is its own code (packages it names are type-only imports, erased
// on build), and it bundles for the browser.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { dirname, relative, resolve } from "node:path";

const SRC = resolve(import.meta.dir, "../../..");
const ENTRY = resolve(SRC, "chat.ts");

/** Every module the entry loads at runtime that is not a file of this package, as `file -> module`. */
async function externalRuntimeImports(entry: string): Promise<string[]> {
  const transpiler = new Bun.Transpiler({ loader: "ts" });
  const out: string[] = [];
  const seen = new Set<string>();
  const queue = [entry];
  while (queue.length > 0) {
    const file = queue.pop()!;
    if (seen.has(file)) continue;
    seen.add(file);
    for (const { path } of transpiler.scanImports(await Bun.file(file).text())) {
      if (path.startsWith(".")) queue.push(resolve(dirname(file), path));
      else out.push(`${relative(SRC, file)} -> ${path}`);
    }
  }
  return out;
}

describe("./chat entry", () => {
  it("loads nothing at runtime beyond its own files", async () => {
    expect(await externalRuntimeImports(ENTRY)).toEqual([]);
  });

  it("bundles for the browser", async () => {
    const result = await Bun.build({
      entrypoints: [ENTRY],
      target: "browser",
      conditions: ["@promin/source"],
    });
    expect(result.logs.map(String)).toEqual([]);
    expect(result.success).toBe(true);
  });
});
