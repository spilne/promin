import { afterEach, describe, expect, it } from "bun:test";
import { mkdtemp, open, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createWriteToolTool } from "../write-tool.ts";

const dirs: string[] = [];
async function tempDir(): Promise<string> {
  const dir = await mkdtemp(join(tmpdir(), "promin-write-tool-"));
  dirs.push(dir);
  return dir;
}
afterEach(async () => {
  for (const dir of dirs.splice(0)) await rm(dir, { recursive: true, force: true });
});

const CODE = `export default { name: "fetch-url", description: "d", parameters: { parse: (x) => x }, execute: async () => "ok" };\n`;

describe("createWriteToolTool", () => {
  it("writes the tool file, in its category folder when one is given", async () => {
    const dir = await tempDir();
    const t = createWriteToolTool({ dir });
    const flat = await t.execute({ name: "fetch-url", description: "d", code: CODE });
    expect(flat).toContain("tools/fetch-url.ts");
    expect(await readFile(join(dir, "fetch-url.ts"), "utf8")).toBe(CODE);
    const nested = await t.execute({
      name: "google",
      description: "d",
      code: CODE,
      category: "search",
    });
    expect(nested).toContain("tools/search/google.ts");
    expect(await readFile(join(dir, "search", "google.ts"), "utf8")).toBe(CODE);
  });

  it("rewrites a relative helper import for a category folder", async () => {
    const dir = await tempDir();
    const t = createWriteToolTool({ dir, toolImportPath: "../lib/index.ts" });
    await t.execute({
      name: "google",
      description: "d",
      code: `import { tool } from "../lib/index.ts";\n`,
      category: "search",
    });
    expect(await readFile(join(dir, "search", "google.ts"), "utf8")).toBe(
      `import { tool } from "../../lib/index.ts";\n`,
    );
  });

  it("replaces an existing tool file in one step and leaves no temp file", async () => {
    const dir = await tempDir();
    const before = `// ${"old ".repeat(2_000)}\n`;
    await writeFile(join(dir, "fetch-url.ts"), before);
    // What a registry on another replica holds while it imports the file.
    const reader = await open(join(dir, "fetch-url.ts"), "r");
    try {
      await createWriteToolTool({ dir }).execute({
        name: "fetch-url",
        description: "d",
        code: CODE,
      });
      // The old file was never truncated: the open one still holds every byte.
      expect(await reader.readFile("utf8")).toBe(before);
      expect(await readFile(join(dir, "fetch-url.ts"), "utf8")).toBe(CODE);
      expect(await readdir(dir)).toEqual(["fetch-url.ts"]);
    } finally {
      await reader.close();
    }
  });

  it("requires approval unless the host turns it off", () => {
    expect(createWriteToolTool({ dir: "/tmp" }).requireApproval).toBe(true);
    expect(createWriteToolTool({ dir: "/tmp", requireApproval: false }).requireApproval).toBe(
      false,
    );
  });
});
