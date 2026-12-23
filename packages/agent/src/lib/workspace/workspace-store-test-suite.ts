import { describe, expect, it } from "bun:test";
import type { WorkspaceStore } from "./types.ts";

/** What every `WorkspaceStore` must do. `factory` returns an empty store. */
export function workspaceStoreTestSuite(factory: () => WorkspaceStore | Promise<WorkspaceStore>) {
  const id = "task-1";
  async function make(): Promise<WorkspaceStore> {
    const store = await factory();
    await store.create({ id, image: "repo:1", baseCommit: "abc" });
    return store;
  }

  describe("WorkspaceStore conformance", () => {
    it("creates once and keeps the first image and commit", async () => {
      const store = await make();
      await store.create({ id, image: "repo:2", baseCommit: "def" });
      expect(await store.get({ id })).toEqual({
        id,
        image: "repo:1",
        baseCommit: "abc",
        epoch: 0,
        checkpoint: null,
        inflight: null,
      });
      expect(await store.get({ id: "other" })).toBeNull();
      expect(await store.claim({ id: "other", epoch: 1 })).toBeNull();
    });

    it("saves the output and the checkpoint together", async () => {
      const store = await make();
      await store.claim({ id, epoch: 5 });
      expect(await store.begin({ id, epoch: 5, callId: "a" })).toBe(true);
      expect((await store.get({ id }))?.inflight).toBe("a");
      expect(await store.getOutput({ id, callId: "a" })).toBeNull();
      const done = { id, epoch: 5, callId: "a", output: "", checkpoint: "sha" };
      expect(await store.finish(done)).toBe(true);
      expect(await store.get({ id })).toMatchObject({ checkpoint: "sha", inflight: null });
      expect(await store.getOutput({ id, callId: "a" })).toBe("");
    });

    it("refuses every write of an owner that was replaced", async () => {
      const store = await make();
      await store.claim({ id, epoch: 5 });
      expect(await store.claim({ id, epoch: 5 })).toMatchObject({ epoch: 5 });
      expect(await store.claim({ id, epoch: 6 })).toMatchObject({ epoch: 6 });
      expect(await store.claim({ id, epoch: 5 })).toBeNull();
      expect(await store.begin({ id, epoch: 5, callId: "a" })).toBe(false);
      const late = { id, epoch: 5, callId: "a", output: "late", checkpoint: "bad" };
      expect(await store.finish(late)).toBe(false);
      expect(await store.getOutput({ id, callId: "a" })).toBeNull();
      expect(await store.get({ id })).toMatchObject({ checkpoint: null, inflight: null });
    });

    it("deletes a workspace with its outputs", async () => {
      const store = await make();
      await store.claim({ id, epoch: 1 });
      await store.finish({ id, epoch: 1, callId: "a", output: "x", checkpoint: null });
      await store.delete({ id });
      expect(await store.get({ id })).toBeNull();
      await store.create({ id, image: "repo:1", baseCommit: "abc" });
      expect(await store.getOutput({ id, callId: "a" })).toBeNull();
    });
  });
}
