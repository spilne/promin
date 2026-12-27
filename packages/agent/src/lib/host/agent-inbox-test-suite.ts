import { describe, expect, it } from "bun:test";
import type { AgentInbox } from "./types.ts";

export interface AgentInboxHarness {
  readonly inbox: AgentInbox;
  /** Let this much time pass on the inbox's clock. */
  readonly advance: (ms: number) => Promise<void>;
}

/** What every `AgentInbox` must do. `create` returns an empty one. */
export function agentInboxTestSuite(create: () => AgentInboxHarness | Promise<AgentInboxHarness>) {
  const factory = async () => (await create()).inbox;
  const event = (id: string, threadId = "t") => ({ id, threadId, payload: { text: id } });

  describe("AgentInbox conformance", () => {
    it("gives the items of a thread in order, until they are done", async () => {
      const inbox = await factory();
      expect(await inbox.add(event("b"))).toBe(true);
      expect(await inbox.add({ ...event("a"), kind: "notice" })).toBe(true);
      expect(await inbox.add({ ...event("b"), payload: "again" })).toBe(false);
      await inbox.add(event("c", "t2"));
      expect(await inbox.waitingThreads({ limit: 10 })).toEqual(["t", "t2"]);
      expect(await inbox.waitingThreads({ limit: 1 })).toEqual(["t"]);
      const first = {
        ...event("b"),
        kind: "event" as const,
        attempts: 1,
        state: null,
        outcome: null,
      };
      expect(await inbox.next({ threadId: "t" })).toEqual(first);
      await inbox.saveState({ id: "b", state: { message: "1.2" } });
      const again = { ...first, attempts: 2, state: { message: "1.2" } };
      expect(await inbox.next({ threadId: "t" })).toEqual(again);
      await inbox.done({ id: "b" });
      expect(await inbox.next({ threadId: "t" })).toMatchObject({ id: "a", kind: "notice" });
      await inbox.done({ id: "a" });
      expect(await inbox.next({ threadId: "t" })).toBeNull();
      expect(await inbox.waitingThreads({ limit: 10 })).toEqual(["t2"]);
      expect(await inbox.add(event("b"))).toBe(false);
    });

    it("remembers which events were handled", async () => {
      const inbox = await factory();
      for (const id of ["a", "b", "c", "d"]) await inbox.add(event(id));
      await inbox.add({ ...event("n"), kind: "notice" });
      for (const id of ["a", "b", "n", "c"]) await inbox.done({ id });
      const ids = async (limit: number) =>
        (await inbox.handled({ threadId: "t", limit })).map((item) => item.id);
      expect(await ids(10)).toEqual(["c", "b", "a"]);
      expect(await ids(1)).toEqual(["c"]);
    });

    it("stops only what came before", async () => {
      const inbox = await factory();
      await inbox.add(event("a"));
      await inbox.add(event("other", "t2"));
      expect(await inbox.stopRequested({ id: "a" })).toBe(false);
      await inbox.requestStop({ id: "s", threadId: "t" });
      await inbox.requestStop({ id: "s", threadId: "t" });
      await inbox.add(event("b"));
      expect(await inbox.stopRequested({ id: "a" })).toBe(true);
      expect(await inbox.stopRequested({ id: "b" })).toBe(false);
      expect(await inbox.stopRequested({ id: "other" })).toBe(false);
      // A stop is no work of its own.
      await inbox.done({ id: "a" });
      expect((await inbox.next({ threadId: "t" }))?.id).toBe("b");
    });

    it("keeps the outcome of a turn with its item", async () => {
      const inbox = await factory();
      await inbox.add(event("a"));
      const outcome = { type: "answered", text: "Hi", finishReason: "stop" } as const;
      await inbox.saveOutcome({ id: "a", outcome });
      expect((await inbox.next({ threadId: "t" }))?.outcome).toEqual(outcome);
      await inbox.done({ id: "a" });
      expect((await inbox.handled({ threadId: "t", limit: 1 }))[0]?.outcome).toEqual(outcome);
    });

    it("waits before it gives an item again, and gives nothing after it meanwhile", async () => {
      const { inbox, advance } = await create();
      await inbox.add(event("a"));
      await inbox.add(event("b"));
      await inbox.add(event("c", "t2"));
      await inbox.next({ threadId: "t" });
      await inbox.retry({ id: "a", delayMs: 60_000 });
      expect(await inbox.next({ threadId: "t" })).toBeNull();
      expect(await inbox.waitingThreads({ limit: 10 })).toEqual(["t2"]);
      await advance(61_000);
      expect(await inbox.waitingThreads({ limit: 10 })).toEqual(["t", "t2"]);
      expect(await inbox.next({ threadId: "t" })).toMatchObject({ id: "a", attempts: 2 });
      await inbox.retry({ id: "a", delayMs: 0, uncounted: true });
      expect(await inbox.next({ threadId: "t" })).toMatchObject({ id: "a", attempts: 2 });
    });

    it("lists the threads after the first ones", async () => {
      const inbox = await factory();
      for (const id of ["a", "b", "c"]) await inbox.add(event(id, id));
      expect(await inbox.waitingThreads({ limit: 2, offset: 1 })).toEqual(["b", "c"]);
      expect(await inbox.waitingThreads({ limit: 2, offset: 3 })).toEqual([]);
    });

    it("sets items aside until they are released", async () => {
      const inbox = await factory();
      await inbox.add(event("a"));
      await inbox.add(event("b"));
      await inbox.hold({ id: "a" });
      expect((await inbox.next({ threadId: "t" }))?.id).toBe("b");
      await inbox.done({ id: "b" });
      expect(await inbox.waitingThreads({ limit: 10 })).toEqual([]);
      await inbox.releaseHeld({ threadId: "t2" });
      expect(await inbox.next({ threadId: "t" })).toBeNull();
      await inbox.releaseHeld({ threadId: "t" });
      const released = await inbox.next({ threadId: "t" });
      expect(released?.id).toBe("a");
      await inbox.hold({ id: "a" });
      await inbox.releaseHeld({ threadId: "t" });
      // To be set aside is no attempt.
      expect((await inbox.next({ threadId: "t" }))?.attempts).toBe(released!.attempts);
    });
  });
}
