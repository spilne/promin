// ---------------------------------------------------------------------------
// PostgresMemoryStore under two replicas. Each "replica" is a store on its
// own connection pool against one database, and every test fires the racing
// writes together, many times over fresh keys, then checks what the database
// holds. No test orders the writes: whichever interleaving Postgres picks
// must leave the same invariants.
// ---------------------------------------------------------------------------

import { afterAll, beforeAll, expect, it } from "bun:test";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import type { Message } from "@promin/agent";
import { ThreadExistsError } from "@promin/agent";
import { migrate } from "../../migrate.ts";
import { postgresDescribe } from "../../test-utils.ts";
import { PostgresMemoryStore } from "../memory-store.ts";

/** Rounds per race. Each round uses fresh keys, so rounds do not interact. */
const ROUNDS = 40;

const userMsg = (content: string): Message => ({ role: "user", content });

postgresDescribe("PostgresMemoryStore: two replicas, one database", { migrate }, (pg) => {
  let pools: Array<ReturnType<typeof postgres>> = [];
  let a: PostgresMemoryStore;
  let b: PostgresMemoryStore;
  let run = "";

  beforeAll(() => {
    pools = [postgres(pg.url), postgres(pg.url)];
    [a, b] = pools.map((pool) => new PostgresMemoryStore({ db: drizzle(pool) })) as [
      PostgresMemoryStore,
      PostgresMemoryStore,
    ];
    run = `run-${Date.now()}`;
  });

  afterAll(async () => {
    await Promise.all(pools.map((pool) => pool.end()));
  });

  /** Fresh `count` ids for one test. */
  const ids = (params: { test: string; count?: number }) =>
    Array.from({ length: params.count ?? ROUNDS }, (_, i) => `${run}-${params.test}-${i}`);

  it("a working-memory patch never undoes a rule approved at the same moment", async () => {
    const lost: string[] = [];
    for (const resourceId of ids({ test: "patch-approve" })) {
      const key = { namespaceId: "acme", resourceId };
      await a.upsertResource(key, { staticRules: "- base rule", metadata: { tier: "pro" } });
      const proposal = await a.recordResourceRuleProposal(key, {
        text: "approved rule",
        threadId: "t1",
      });

      const [, approved] = await Promise.all([
        a.upsertResource(key, { workingMemory: "notes" }),
        b.approveResourceRuleProposal(key, { id: proposal.id, maxChars: 10_000 }),
        a.appendResourceStaticRule(key, { text: "appended rule", maxChars: 10_000 }),
        b.upsertResource(key, { inheritFromParent: false }),
      ]);

      expect(approved?.status).toBe("approved");
      const row = (await b.getResource(key))!;
      expect(row).toMatchObject({
        workingMemory: "notes",
        inheritFromParent: false,
        metadata: { tier: "pro" },
      });
      const rules = (row.staticRules ?? "").split("\n").sort();
      if (rules.join("|") !== "- appended rule|- approved rule|- base rule") lost.push(resourceId);
    }
    expect(lost).toEqual([]);
  });

  it("a write that creates a missing row never wipes the row another replica wrote", async () => {
    const data = {
      staticRules: "- keep",
      workingMemory: "notes",
      metadata: { tier: "pro" },
      inheritFromParent: false,
    };
    const wiped: string[] = [];
    for (const id of ids({ test: "ensure" })) {
      const key = { namespaceId: `ns-${id}`, resourceId: id };
      await Promise.all([
        a.appendResourceFact(key, { text: "a fact", source: "user" }),
        b.upsertResource(key, data),
        a.appendResourceEpisode(key, { summary: "an episode" }),
        a.appendResourceStaticRule(key, { text: "keep", maxChars: 10_000 }),
        a.appendNamespaceFact(key.namespaceId, { text: "a fact", source: "operator" }),
        b.upsertNamespace(key.namespaceId, data),
        a.appendNamespaceEpisode(key.namespaceId, { summary: "an episode" }),
      ]);
      const rows = [await a.getResource(key), await a.getNamespace(key.namespaceId)];
      for (const row of rows) {
        const kept =
          row?.staticRules === data.staticRules &&
          row.workingMemory === data.workingMemory &&
          row.inheritFromParent === false &&
          row.metadata["tier"] === "pro";
        if (!kept) wiped.push(id);
      }
    }
    expect(wiped).toEqual([]);
  });

  it("first writes to a new thread from both replicas all succeed against one row", async () => {
    for (const threadId of ids({ test: "first-write" })) {
      const key = { namespaceId: "acme", resourceId: "alice", threadId };
      const results = await Promise.allSettled([
        a.appendMessages(key, [userMsg("a1")]),
        b.appendMessages(key, [userMsg("b1")]),
        a.appendThreadFact(key, { text: "a thread fact", source: "model" }),
        b.appendThreadEpisode(key, { summary: "an episode" }),
        a.appendMessages(key, [userMsg("a2")]),
        b.appendMessages(key, [userMsg("b2")]),
      ]);
      expect(results.filter((r) => r.status === "rejected")).toEqual([]);
      expect((await a.getMessages(key)).map((m) => m.seq)).toEqual([1, 2, 3, 4]);
      const [counts] = await pg.sql<Array<{ rows: number; messages: number }>>`
        SELECT count(*)::int AS rows, max(message_count)::int AS messages FROM agent_thread
        WHERE namespace_id = ${key.namespaceId} AND thread_id = ${threadId}`;
      expect(counts).toEqual({ rows: 1, messages: 4 });
      // The thread exists now: an explicit create still says so.
      await expect(b.createThread(key)).rejects.toBeInstanceOf(ThreadExistsError);
    }
  });

  it("a delete racing appends never leaves messages, facts or episodes without a thread row", async () => {
    const orphaned: string[] = [];
    for (const threadId of ids({ test: "delete" })) {
      const key = { namespaceId: "acme", threadId };
      await a.appendMessages(key, [userMsg("early 1"), userMsg("early 2")]);
      await a.appendThreadFact(key, { text: "early fact", source: "model" });
      await a.appendThreadEpisode(key, { summary: "early episode" });

      await Promise.all([
        a.appendMessages(key, [userMsg("late")]),
        b.deleteThread(key),
        a.appendThreadFact(key, { text: "late fact", source: "model" }),
        a.appendThreadEpisode(key, { summary: "late episode" }),
      ]);

      const [left] = await pg.sql<
        Array<{
          threads: number;
          counted: number | null;
          messages: number;
          early: number;
          facts: number;
          episodes: number;
        }>
      >`
        SELECT
          (SELECT count(*)::int FROM agent_thread
            WHERE namespace_id = 'acme' AND thread_id = ${threadId}) AS threads,
          (SELECT message_count FROM agent_thread
            WHERE namespace_id = 'acme' AND thread_id = ${threadId}) AS counted,
          (SELECT count(*)::int FROM agent_message
            WHERE namespace_id = 'acme' AND thread_id = ${threadId}) AS messages,
          (SELECT count(*)::int FROM agent_message
            WHERE namespace_id = 'acme' AND thread_id = ${threadId}
              AND payload ->> 'content' LIKE 'early%') AS early,
          (SELECT count(*)::int FROM agent_fact
            WHERE scope = 'thread' AND namespace_id = 'acme' AND thread_id = ${threadId}) AS facts,
          (SELECT count(*)::int FROM agent_episode
            WHERE scope = 'thread' AND namespace_id = 'acme' AND thread_id = ${threadId}) AS episodes`;
      const row = left!;
      const consistent =
        row.threads === 0
          ? row.messages + row.facts + row.episodes === 0
          : // Writes after the delete began a new thread: nothing earlier survives.
            row.early === 0 &&
            row.counted === row.messages &&
            row.messages <= 1 &&
            row.facts <= 1 &&
            row.episodes <= 1;
      if (!consistent) orphaned.push(`${threadId}: ${JSON.stringify(row)}`);
    }
    expect(orphaned).toEqual([]);
  });

  it("the same fact appended by both replicas is one row, in every scope", async () => {
    const texts = ["User's name is Anton", "user's name is anton.", "USER'S NAME IS ANTON!"];
    for (const id of ids({ test: "fact" })) {
      const namespaceId = `ns-${id}`;
      const resource = { namespaceId, resourceId: id };
      const thread = { namespaceId, threadId: id };
      const appends = [a, b, a, b, a, b].flatMap((store, i) => {
        const input = { text: texts[i % texts.length]!, source: "model" as const };
        return [
          store.appendNamespaceFact(namespaceId, input),
          store.appendResourceFact(resource, input),
          store.appendThreadFact(thread, input),
        ];
      });
      const stored = await Promise.all(appends);
      const rows = await pg.sql<Array<{ scope: string; n: number }>>`
        SELECT scope, count(*)::int AS n FROM agent_fact
        WHERE namespace_id = ${namespaceId} GROUP BY scope ORDER BY scope`;
      expect([...rows]).toEqual([
        { scope: "namespace", n: 1 },
        { scope: "resource", n: 1 },
        { scope: "thread", n: 1 },
      ]);
      // Every writer got the one stored fact of its scope back.
      expect(new Set(stored.map((f) => f.id)).size).toBe(3);
    }
  });

  it("both replicas replacing one fact with the same text leave one current fact", async () => {
    for (const resourceId of ids({ test: "supersede" })) {
      const key = { namespaceId: "acme", resourceId };
      const old = await a.appendResourceFact(key, { text: "lives in Berlin", source: "model" });
      const [byA, byB] = await Promise.all([
        a.appendResourceFact(key, { text: "lives in Lisbon", source: "model", supersedes: old.id }),
        b.appendResourceFact(key, {
          text: "Lives in Lisbon.",
          source: "model",
          supersedes: old.id,
        }),
      ]);
      expect(byA.id).toBe(byB.id);
      expect((await a.listResourceFacts(key)).map((f) => f.id)).toEqual([byA.id]);
      const history = await a.listResourceFacts(key, { includeRetired: true });
      expect(history.map((f) => [f.id, f.supersededBy])).toEqual([
        [byA.id, null],
        [old.id, byA.id],
      ]);
    }
  });
});
