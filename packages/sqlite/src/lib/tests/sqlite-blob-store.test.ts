// `SqliteBlobStore` — the BlobStore conformance suite, plus persistence
// across instances sharing one database and table-name validation.

import { describe, expect, it } from "bun:test";
import { Database } from "bun:sqlite";
import { FakeWallClock } from "@promin/workflow";
import { blobStoreTestSuite } from "@promin/workflow/testing";
import { SqliteBlobStore } from "../sqlite-blob-store.ts";

blobStoreTestSuite({
  name: "SqliteBlobStore",
  factory: () => SqliteBlobStore.make({ db: new Database(":memory:") }),
});

describe("SqliteBlobStore", () => {
  it("keeps blobs across instances sharing one database", async () => {
    const db = new Database(":memory:");
    const clock = FakeWallClock.create(5_000);
    const info = await SqliteBlobStore.make({ db, clock }).put({
      scope: "acme",
      data: new Uint8Array([1, 2, 3]),
      mediaType: "image/png",
    });
    expect(info.createdAt).toBe(5_000);
    const got = await SqliteBlobStore.make({ db }).get({ scope: "acme", ref: info.ref });
    expect([...got!.data]).toEqual([1, 2, 3]);
  });

  it("rejects an unsafe table name", () => {
    expect(() =>
      SqliteBlobStore.make({ db: new Database(":memory:"), tableName: "x; DROP TABLE y" }),
    ).toThrow(/invalid tableName/);
  });
});
