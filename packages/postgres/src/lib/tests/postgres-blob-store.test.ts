// PostgresBlobStore — the BlobStore conformance suite against a real
// Postgres container, plus concurrent puts of the same bytes.

import { afterEach, beforeAll, describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import { blobStoreTestSuite } from "@promin/workflow/testing";
import { migrate } from "../migrate.ts";
import { PostgresBlobStore } from "../postgres-blob-store.ts";
import { PostgresTestContainer } from "../test-utils.ts";

const pg = new PostgresTestContainer();

beforeAll(async () => {
  await pg.start();
  await migrate(pg.db);
}, 60_000);

afterEach(async () => {
  await pg.sql`TRUNCATE wf_blob`;
});

blobStoreTestSuite({
  name: "PostgresBlobStore",
  factory: () => new PostgresBlobStore({ db: pg.db }),
});

describe("PostgresBlobStore — Postgres-specific", () => {
  it("stores one row when replicas put the same bytes at once", async () => {
    const data = new TextEncoder().encode("shared attachment");
    const stores = Array.from({ length: 8 }, (_, i) => {
      const clock = FakeWallClock.create(1_000 + i);
      return new PostgresBlobStore({ db: pg.db, clock });
    });
    const infos = await Promise.all(
      stores.map((store) => store.put({ scope: "acme", data, mediaType: "text/plain" })),
    );
    expect(new Set(infos.map((i) => JSON.stringify(i))).size).toBe(1);
    const [{ count }] = await pg.sql<{ count: string }[]>`SELECT count(*) FROM wf_blob`;
    expect(Number(count)).toBe(1);
  });
});
