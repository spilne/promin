// ---------------------------------------------------------------------------
// `createFileModelCatalog` over a directory other hosts write to: polls load
// new model files, reload changed ones and unload removed ones, each after
// two polls in a row read the same thing.
// ---------------------------------------------------------------------------

import { afterEach, describe, expect, it } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FakeWallClock } from "@promin/workflow";
import { createFileModelCatalog } from "../file-model-catalog.ts";

function modelFile(provider: string, id: string, displayName: string = id): string {
  return `export default {
  provider: ${JSON.stringify(provider)},
  id: ${JSON.stringify(id)},
  displayName: ${JSON.stringify(displayName)},
  llm: { chat: async () => ({ content: "ok", finishReason: "stop" }) },
};
`;
}

const dirs: string[] = [];
const closers: Array<() => void> = [];
afterEach(async () => {
  for (const close of closers.splice(0)) close();
  for (const dir of dirs.splice(0)) await rm(dir, { recursive: true, force: true });
});

async function boot(files: Record<string, string>) {
  const dir = await mkdtemp(join(tmpdir(), "promin-model-poll-"));
  dirs.push(dir);
  for (const [name, content] of Object.entries(files)) await writeFile(join(dir, name), content);
  const clock = FakeWallClock.create(0);
  const unloaded: string[] = [];
  const errors: string[] = [];
  let passes = 0;
  const catalog = await createFileModelCatalog({
    dir,
    watch: false,
    pollIntervalMs: 1_000,
    clock,
    onUnload: (provider, id) => unloaded.push(`${provider}:${id}`),
    onError: (file) => errors.push(file),
    onReconcile: () => passes++,
  });
  closers.push(() => catalog.close());
  return {
    dir,
    clock,
    catalog,
    unloaded,
    errors,
    ids: () =>
      catalog
        .list()
        .map((i) => `${i.provider}:${i.id}`)
        .sort(),
    async poll(): Promise<void> {
      const before = passes;
      clock.advance(1_000);
      for (let i = 0; i < 1_000 && passes === before; i++) {
        await new Promise((r) => setTimeout(r, 0));
      }
      expect(passes).toBe(before + 1);
    },
  };
}

describe("createFileModelCatalog — polling", () => {
  it("loads a model file another host wrote, once two polls read the same bytes", async () => {
    const h = await boot({ "sonnet.ts": modelFile("anthropic", "sonnet") });
    await writeFile(join(h.dir, "haiku.ts"), modelFile("anthropic", "haiku"));
    await writeFile(join(h.dir, ".haiku.ts.12ab.tmp"), modelFile("anthropic", "temp"));
    await h.poll();
    expect(h.ids()).toEqual(["anthropic:sonnet"]);
    await h.poll();
    expect(h.ids()).toEqual(["anthropic:haiku", "anthropic:sonnet"]);
    expect(h.errors).toEqual([]);
  });

  it("reloads a changed model file, replacing the entry it exported before", async () => {
    const h = await boot({ "m.ts": modelFile("anthropic", "sonnet", "Old name") });
    await writeFile(join(h.dir, "m.ts"), modelFile("anthropic", "sonnet", "New name"));
    await h.poll();
    expect(h.catalog.get("anthropic", "sonnet")?.displayName).toBe("Old name");
    await h.poll();
    expect(h.catalog.get("anthropic", "sonnet")?.displayName).toBe("New name");
    // The file now exports another model: the old key goes.
    await writeFile(join(h.dir, "m.ts"), modelFile("anthropic", "opus"));
    await h.poll();
    await h.poll();
    expect(h.ids()).toEqual(["anthropic:opus"]);
    expect(h.unloaded).toEqual(["anthropic:sonnet"]);
  });

  it("unloads a removed model once two polls in a row found its file gone", async () => {
    const h = await boot({
      "sonnet.ts": modelFile("anthropic", "sonnet"),
      "haiku.ts": modelFile("anthropic", "haiku"),
    });
    await rm(join(h.dir, "haiku.ts"));
    await h.poll();
    expect(h.ids()).toEqual(["anthropic:haiku", "anthropic:sonnet"]);
    await h.poll();
    expect(h.ids()).toEqual(["anthropic:sonnet"]);
    expect(h.unloaded).toEqual(["anthropic:haiku"]);
  });

  it("close() clears the poll timer; watch: false alone starts none", async () => {
    const h = await boot({ "sonnet.ts": modelFile("anthropic", "sonnet") });
    expect(h.clock.pendingCount()).toBe(1);
    h.catalog.close();
    expect(h.clock.pendingCount()).toBe(0);

    const clock = FakeWallClock.create(0);
    const once = await createFileModelCatalog({ dir: h.dir, watch: false, clock });
    closers.push(() => once.close());
    expect(clock.pendingCount()).toBe(0);
    expect(once.list()).toHaveLength(1);
  });
});
