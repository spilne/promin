import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "../../shared/wall-clock.ts";
import { blobStoreTestSuite } from "../blob-store-test-suite.ts";
import { InMemoryBlobStore } from "../in-memory-blob-store.ts";

blobStoreTestSuite({ name: "InMemoryBlobStore", factory: () => new InMemoryBlobStore() });

describe("InMemoryBlobStore", () => {
  it("stamps createdAt from its clock", async () => {
    const clock = FakeWallClock.create(42_000);
    const store = new InMemoryBlobStore({ clock });
    const info = await store.put({ data: new Uint8Array([1]), mediaType: "image/png" });
    expect(info.createdAt).toBe(42_000);
  });

  it("copies bytes in and out", async () => {
    const store = new InMemoryBlobStore();
    const data = new Uint8Array([1, 2, 3]);
    const info = await store.put({ data, mediaType: "application/octet-stream" });
    data[0] = 9;
    const got = await store.get({ ref: info.ref });
    got!.data[1] = 9;
    expect([...(await store.get({ ref: info.ref }))!.data]).toEqual([1, 2, 3]);
  });
});
