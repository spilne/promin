import { describe, expect, it } from "bun:test";
import type { AgentFile, AgentFileStore } from "./types.ts";

/** What every `AgentFileStore` must do. `factory` returns an empty store. */
export function agentFileStoreTestSuite(factory: () => AgentFileStore | Promise<AgentFileStore>) {
  const thread = { namespaceId: "n", threadId: "t" };
  const file = (name: string, size = 1): AgentFile => ({
    name,
    mediaType: "text/plain",
    size,
    chunks: [`sha256-${name}`, "sha256-b"],
  });

  describe("AgentFileStore conformance", () => {
    it("keeps files by name and replaces one with the same name", async () => {
      const store = await factory();
      await store.put({ thread, file: file("b.txt") });
      await store.put({ thread, file: file("a.txt") });
      await store.put({ thread, file: file("b.txt", 6_000_000_000) });
      expect(await store.list({ thread })).toEqual([file("a.txt"), file("b.txt", 6_000_000_000)]);
      expect(await store.get({ thread, name: "a.txt" })).toEqual(file("a.txt"));
      expect(await store.get({ thread, name: "c.txt" })).toBeNull();
    });

    it("shows a thread only its own files", async () => {
      const store = await factory();
      await store.put({ thread, file: file("a.txt") });
      for (const other of [
        { namespaceId: "n", threadId: "t2" },
        { namespaceId: "n2", threadId: "t" },
      ]) {
        expect(await store.get({ thread: other, name: "a.txt" })).toBeNull();
        expect(await store.list({ thread: other })).toEqual([]);
        await store.deleteThread({ thread: other });
      }
      expect(await store.list({ thread })).toHaveLength(1);
      await store.deleteThread({ thread });
      expect(await store.list({ thread })).toEqual([]);
    });
  });
}
