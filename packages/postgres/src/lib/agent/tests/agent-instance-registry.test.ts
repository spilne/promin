// ---------------------------------------------------------------------------
// PostgresAgentInstanceRegistry — runs the @promin/agent
// agentInstanceRegistryTestSuite against a real PG container.
// ---------------------------------------------------------------------------

import { afterEach, beforeAll, describe, expect, it } from "bun:test";
import { agentInstanceRegistryTestSuite } from "@promin/agent/testing";
import { migrate } from "../../migrate.ts";
import { PostgresAgentInstanceRegistry } from "../agent-instance-registry.ts";
import { PostgresTestContainer } from "../../test-utils.ts";

const pg = new PostgresTestContainer();

beforeAll(async () => {
  await pg.start();
  await migrate(pg.db);
}, 60_000);

afterEach(async () => {
  await pg.sql`TRUNCATE agent_instance`;
});

agentInstanceRegistryTestSuite(() => new PostgresAgentInstanceRegistry({ db: pg.db }));

describe("PostgresAgentInstanceRegistry: two replicas", () => {
  const ROUNDS = 40;
  const input = { registeredAgentId: "writer", namespaceId: "acme", ownerId: "alice" };

  it("updates of different fields at the same moment both land, every round", async () => {
    const a = new PostgresAgentInstanceRegistry({ db: pg.db });
    const b = new PostgresAgentInstanceRegistry({ db: pg.db });
    const { id } = await a.resolveOrCreate({ ...input, displayName: "name 0" });
    const lost: number[] = [];
    for (let round = 1; round <= ROUNDS; round++) {
      await Promise.all([
        a.update(id, { displayName: `name ${round}` }),
        b.update(id, { metadata: { round } }),
      ]);
      const row = await a.get(id);
      if (row?.displayName !== `name ${round}` || row.metadata["round"] !== round) lost.push(round);
    }
    expect(lost).toEqual([]);
  });

  it("an update racing a delete either lands before it or reports the instance missing, and never revives it", async () => {
    const a = new PostgresAgentInstanceRegistry({ db: pg.db });
    const b = new PostgresAgentInstanceRegistry({ db: pg.db });
    for (let round = 0; round < ROUNDS; round++) {
      const { id } = await a.resolveOrCreate({ ...input, ownerId: `owner-${round}` });
      const [updated] = await Promise.allSettled([
        a.update(id, { displayName: "renamed", metadata: { round } }),
        b.delete(id),
      ]);
      if (updated.status === "fulfilled") {
        expect(updated.value).toMatchObject({ id, displayName: "renamed", metadata: { round } });
      } else {
        expect(String(updated.reason)).toContain("AgentInstance not found");
      }
      expect(await a.get(id)).toBeNull();
    }
  });
});
