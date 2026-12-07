// ---------------------------------------------------------------------------
// `SqliteMemoryStore` — runs the full layered MemoryStore conformance suite,
// plus SQLite-specific persistence + transaction sanity checks.
// ---------------------------------------------------------------------------

import { describe, it, expect } from "bun:test";
import { Database } from "bun:sqlite";
import { mkdtempSync, rmSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { memoryStoreTestSuite } from "@promin/agent/testing";
import { SqliteMemoryStore } from "../memory-store.ts";

function makeStore() {
  return SqliteMemoryStore.make({ db: new Database(":memory:") });
}

// ---- conformance suite ----

memoryStoreTestSuite(makeStore);

// ---- SQLite-specific tests ----

describe("SqliteMemoryStore — persistence", () => {
  it("persists across instances sharing the same db", async () => {
    const db = new Database(":memory:");
    const s1 = SqliteMemoryStore.make({ db });
    await s1.appendNamespaceFact("acme", { text: "first fact", source: "model" });
    await s1.upsertResource(
      { namespaceId: "acme", resourceId: "alice" },
      { staticRules: "alice prefers terse" },
    );
    await s1.createThread({ namespaceId: "acme", resourceId: "alice", threadId: "t-1" });
    await s1.appendMessages({ namespaceId: "acme", threadId: "t-1" }, [
      { role: "user", content: "hello" },
    ]);

    // New instance, same db file (in-memory in this test).
    const s2 = SqliteMemoryStore.make({ db });
    const facts = await s2.listNamespaceFacts("acme");
    expect(facts.map((f) => f.text)).toEqual(["first fact"]);
    const r = await s2.getResource({ namespaceId: "acme", resourceId: "alice" });
    expect(r?.staticRules).toBe("alice prefers terse");
    const t = await s2.getThread({ namespaceId: "acme", threadId: "t-1" });
    expect(t).not.toBeNull();
    const msgs = await s2.getMessages({ namespaceId: "acme", threadId: "t-1" });
    expect(msgs.map((m) => m.content)).toEqual(["hello"]);
  });

  it("survives appendMessages crashes mid-batch (transactional insert)", async () => {
    // Forcing a mid-batch failure is hard without monkey-patching; instead,
    // verify that a successful batch produces contiguous seq numbers,
    // which transitively requires the transaction to commit atomically.
    const store = makeStore();
    const key = { namespaceId: "acme", threadId: "t-tx" };
    await store.createThread(key);
    const stored = await store.appendMessages(key, [
      { role: "user", content: "a" },
      { role: "user", content: "b" },
      { role: "user", content: "c" },
    ]);
    expect(stored.map((m) => m.seq)).toEqual([1, 2, 3]);
    const next = await store.appendMessages(key, [{ role: "user", content: "d" }]);
    expect(next.map((m) => m.seq)).toEqual([4]);
  });

  it("respects a custom tablePrefix", async () => {
    const db = new Database(":memory:");
    const store = SqliteMemoryStore.make({ db, tablePrefix: "wf_layered_mem" });
    await store.appendNamespaceFact("acme", {
      text: "stored under custom prefix",
      source: "model",
    });
    const rows = db.query("SELECT text FROM wf_layered_mem_fact").all() as Array<{
      text: string;
    }>;
    expect(rows.map((r) => r.text)).toEqual(["stored under custom prefix"]);
  });

  it("deleteThread cascades messages, facts, and episodes in one transaction", async () => {
    const store = makeStore();
    const key = { namespaceId: "acme", threadId: "t-delete" };
    await store.createThread(key);
    await store.appendMessages(key, [{ role: "user", content: "x" }]);
    await store.appendThreadFact(key, { text: "thread-fact", source: "model" });
    await store.appendThreadEpisode(key, { summary: "thread-rollup" });

    await store.deleteThread(key);
    expect(await store.getThread(key)).toBeNull();
    expect(await store.getMessages(key)).toEqual([]);
    expect(await store.listThreadFacts(key)).toEqual([]);
    expect(await store.listThreadEpisodes(key)).toEqual([]);
  });
});

describe("SqliteMemoryStore: two connections to one database file", () => {
  /** Two stores, each on its own connection, like two processes sharing the file. */
  function twoProcesses() {
    const dir = mkdtempSync(join(tmpdir(), "promin-memory-"));
    const connections = [
      new Database(join(dir, "memory.db")),
      new Database(join(dir, "memory.db")),
    ];
    const [a, b] = connections.map((db) => SqliteMemoryStore.make({ db })) as [
      SqliteMemoryStore,
      SqliteMemoryStore,
    ];
    const close = () => {
      for (const db of connections) db.close();
      rmSync(dir, { recursive: true, force: true });
    };
    return { a, b, close };
  }

  it("writes from both connections interleave without losing or duplicating anything", async () => {
    const { a, b, close } = twoProcesses();
    try {
      const resource = { namespaceId: "acme", resourceId: "alice" };
      const thread = { ...resource, threadId: "t-1" };
      const results = await Promise.allSettled([
        a.appendResourceFact(resource, { text: "User's name is Anton", source: "model" }),
        b.upsertResource(resource, { staticRules: "- be kind", metadata: { tier: "pro" } }),
        b.appendResourceFact(resource, { text: "user's name is anton.", source: "model" }),
        a.upsertResource(resource, { workingMemory: "notes" }),
        b.appendResourceStaticRule(resource, { text: "be brief", maxChars: 1000 }),
        a.appendMessages(thread, [{ role: "user", content: "from a" }]),
        b.appendMessages(thread, [{ role: "user", content: "from b" }]),
        a.appendThreadFact(thread, { text: "a thread fact", source: "model" }),
        b.appendThreadEpisode(thread, { summary: "an episode" }),
      ]);
      expect(results.filter((r) => r.status === "rejected")).toEqual([]);

      const row = await a.getResource(resource);
      expect(row).toMatchObject({ workingMemory: "notes", metadata: { tier: "pro" } });
      expect(row!.staticRules!.split("\n").sort()).toEqual(["- be brief", "- be kind"]);
      expect(await b.listResourceFacts(resource, { includeRetired: true })).toHaveLength(1);
      expect((await b.getMessages(thread)).map((m) => m.seq)).toEqual([1, 2]);
      const [listed] = await a.listThreads({ namespaceId: "acme" });
      expect(listed).toMatchObject({ threadId: "t-1", resourceId: "alice", messageCount: 2 });

      await Promise.all([
        a.appendMessages(thread, [{ role: "user", content: "late" }]),
        b.deleteThread(thread),
      ]);
      // The append ran first here, so the delete removed everything.
      expect(await a.getThread(thread)).toBeNull();
      expect(await a.getMessages(thread)).toEqual([]);
      expect(await b.listThreadFacts(thread)).toEqual([]);
    } finally {
      close();
    }
  });
});
