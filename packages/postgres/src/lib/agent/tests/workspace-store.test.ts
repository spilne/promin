import { beforeAll, expect, it } from "bun:test";
import { workspaceStoreTestSuite } from "@promin/agent/testing";
import { migrate } from "../../migrate.ts";
import { PostgresTestContainer } from "../../test-utils.ts";
import { PostgresWorkspaceStore } from "../workspace-store.ts";

const pg = new PostgresTestContainer();

beforeAll(async () => {
  await pg.start();
  await migrate(pg.db);
}, 60_000);

async function make(): Promise<PostgresWorkspaceStore> {
  await pg.sql`TRUNCATE agent_workspace CASCADE`;
  return new PostgresWorkspaceStore({ db: pg.db });
}

workspaceStoreTestSuite(make);

it("stores output that contains NUL bytes", async () => {
  const store = await make();
  await store.create({ id: "w", image: "i", baseCommit: "c" });
  await store.claim({ id: "w", epoch: 1 });
  await store.finish({
    id: "w",
    epoch: 1,
    callId: "a",
    output: "x\0y",
    checkpoint: null,
    files: [],
  });
  expect(await store.getOutput({ id: "w", callId: "a" })).toBe("x\uFFFDy");
});
