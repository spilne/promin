import { beforeAll, expect, it } from "bun:test";
import {
  agentFileStoreTestSuite,
  agentInboxTestSuite,
  agentJobStoreTestSuite,
  lessonStoreTestSuite,
} from "@promin/agent/testing";
import { migrate } from "../../migrate.ts";
import { PostgresTestContainer } from "../../test-utils.ts";
import { PostgresAgentFileStore } from "../file-store.ts";
import { PostgresAgentInbox } from "../inbox.ts";
import { PostgresAgentJobStore } from "../job-store.ts";
import { PostgresLessonStore } from "../lesson-store.ts";

const pg = new PostgresTestContainer();

beforeAll(async () => {
  await pg.start();
  await migrate(pg.db);
}, 60_000);

agentFileStoreTestSuite(async () => {
  await pg.sql`TRUNCATE agent_file`;
  return new PostgresAgentFileStore({ db: pg.db });
});

agentInboxTestSuite(async () => {
  await pg.sql`TRUNCATE agent_inbox`;
  return {
    inbox: new PostgresAgentInbox({ db: pg.db, namespaceId: "n" }),
    advance: async (ms) => {
      await pg.sql`UPDATE agent_inbox SET available_at = available_at - ${ms} * interval '1 millisecond'`;
    },
  };
});

lessonStoreTestSuite(async () => {
  await pg.sql`TRUNCATE agent_lesson`;
  return new PostgresLessonStore({ db: pg.db });
});

async function makeJobStore() {
  await pg.sql`TRUNCATE agent_job`;
  return new PostgresAgentJobStore({ db: pg.db });
}

agentJobStoreTestSuite(async () => ({
  store: await makeJobStore(),
  advance: async (ms) => {
    await pg.sql`UPDATE agent_job SET claimable_at = claimable_at - ${ms} * interval '1 millisecond',
      finished_at = finished_at - ${ms} * interval '1 millisecond'`;
  },
}));

it("gives each job to one of many workers", async () => {
  const store = await makeJobStore();
  const thread = { namespaceId: "n", threadId: "t" };
  const ids = Array.from({ length: 20 }, (_, i) => `j${i}`);
  await Promise.all(
    ids.map((id) => store.create({ job: { id, thread, kind: "k", title: id, input: null } })),
  );
  const claims = await Promise.all(
    Array.from({ length: 40 }, () =>
      store.claim({ namespaceId: "n", kinds: ["k"], leaseMs: 60_000 }),
    ),
  );
  const taken = claims.flatMap((job) => (job ? [job.id] : []));
  expect(taken.toSorted()).toEqual(ids.toSorted());
});
