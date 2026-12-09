import { afterAll, describe, expect, it } from "bun:test";
import { mkdtemp, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { FakeWallClock } from "../../shared/wall-clock.ts";
import { blobStoreTestSuite } from "../blob-store-test-suite.ts";
import { FileSystemBlobStore } from "../file-system-blob-store.ts";

const roots: string[] = [];
async function freshRoot(): Promise<string> {
  const root = await mkdtemp(join(tmpdir(), "promin-blobs-"));
  roots.push(root);
  return root;
}
afterAll(async () => {
  for (const root of roots) await rm(root, { recursive: true, force: true });
});

blobStoreTestSuite({
  name: "FileSystemBlobStore",
  factory: async () => new FileSystemBlobStore({ root: await freshRoot() }),
});

describe("FileSystemBlobStore", () => {
  it("survives a new instance over the same directory", async () => {
    const root = await freshRoot();
    const clock = FakeWallClock.create(7_000);
    const info = await new FileSystemBlobStore({ root, clock }).put({
      data: new TextEncoder().encode("persisted"),
      mediaType: "text/plain",
    });
    const got = await new FileSystemBlobStore({ root }).get({ ref: info.ref });
    expect(got?.info).toEqual({ ...info, createdAt: 7_000 });
    expect(new TextDecoder().decode(got!.data)).toBe("persisted");
  });

  it("keeps hostile scopes inside its root", async () => {
    const root = await freshRoot();
    const store = new FileSystemBlobStore({ root: join(root, "store") });
    await store.put({ scope: "../../escape", data: new Uint8Array([1]), mediaType: "image/png" });
    expect(await readdir(root)).toEqual(["store"]);
  });

  it("leaves no temporary files behind", async () => {
    const root = await freshRoot();
    const store = new FileSystemBlobStore({ root });
    const info = await store.put({ data: new Uint8Array([5, 6]), mediaType: "image/png" });
    const shard = join(root, "s-", info.ref.slice(7, 9));
    expect((await readdir(shard)).sort()).toEqual([info.ref, `${info.ref}.json`]);
  });
});
