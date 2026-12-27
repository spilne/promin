import { describe, expect, it } from "bun:test";
import type { LessonStore } from "./lessons.ts";

/** What every `LessonStore` must do. `factory` returns an empty store. */
export function lessonStoreTestSuite(factory: () => LessonStore | Promise<LessonStore>) {
  const lesson = (id: string, text: string) => ({ id, text, threadId: "t" });

  describe("LessonStore conformance", () => {
    it("finds lessons by any word, the best match first", async () => {
      const store = await factory();
      const add = (id: string, text: string) =>
        store.add({ namespaceId: "n", lesson: lesson(id, text) });
      await add("a", "Deploy on Friday only with a rollback plan.");
      await add("b", "Billing exports run at midnight.");
      await add("c", "Deploy billing from its own branch.");
      const ids = async (query: string, limit?: number) =>
        (await store.search({ namespaceId: "n", query, ...(limit && { limit }) })).map((l) => l.id);
      expect((await ids("deploy billing"))[0]).toBe("c");
      expect((await ids("deploy billing")).toSorted()).toEqual(["a", "b", "c"]);
      expect(await ids("deploy billing", 1)).toEqual(["c"]);
      expect(await ids("kubernetes")).toEqual([]);
      expect(await ids("'); -- & | !")).toEqual([]);
    });

    it("adds once, keeps namespaces apart and deletes", async () => {
      const store = await factory();
      await store.add({ namespaceId: "n", lesson: lesson("a", "first text") });
      await store.add({ namespaceId: "n", lesson: lesson("a", "second text") });
      await store.add({ namespaceId: "m", lesson: lesson("a", "other text") });
      const search = (namespaceId: string) => store.search({ namespaceId, query: "text" });
      expect(await search("n")).toEqual([lesson("a", "first text")]);
      await store.delete({ namespaceId: "n", id: "a" });
      expect(await search("n")).toEqual([]);
      expect(await search("m")).toHaveLength(1);
    });
  });
}
