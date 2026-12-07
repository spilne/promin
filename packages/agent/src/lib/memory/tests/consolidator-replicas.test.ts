// ---------------------------------------------------------------------------
// Two consolidators (two server replicas) distilling threads of one resource
// at the same moment. Each lists the resource's facts before the other has
// appended, so neither sees the other's fact: the store's append keeps the
// fact single.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { DefaultConsolidator } from "../consolidator.ts";
import { InMemoryMemoryStore } from "../in-memory-memory-store.ts";
import type { LLMProvider, LLMResponse } from "../../llm-provider.ts";

const RESOURCE = { namespaceId: "acme", resourceId: "alice" };
const THREADS = ["t1", "t2"].map((threadId) => ({ ...RESOURCE, threadId }));

/** Answers every distill call with `facts` and every reconcile call with `reconcile`. */
function scriptedLLM(params: { facts: string[]; reconcile: string }): LLMProvider {
  const reply = (content: string): LLMResponse => ({ content, finishReason: "stop" });
  return {
    chat: async ({ messages }) => {
      const system = typeof messages[0]!.content === "string" ? messages[0]!.content : "";
      if (system.includes("keep a user's saved facts consistent")) return reply(params.reconcile);
      return reply(
        JSON.stringify({ summary: "moved", outcome: null, salience: 0.8, facts: params.facts }),
      );
    },
  };
}

/** One store with a two-message thread per replica, and one consolidator per replica. */
async function replicas(params: { facts: string[][]; reconcile: string }) {
  const store = new InMemoryMemoryStore();
  for (const thread of THREADS) {
    await store.appendMessages(thread, [
      { role: "user", content: "I moved to Lisbon" },
      { role: "assistant", content: "Congrats." },
    ]);
  }
  const consolidators = params.facts.map(
    (facts) =>
      new DefaultConsolidator({
        store,
        llm: scriptedLLM({ facts, reconcile: params.reconcile }),
        minDistillMessages: 1,
      }),
  );
  return { store, consolidators };
}

describe("distillThread on two replicas at once", () => {
  it("stores a fact both replicas distilled once", async () => {
    const { store, consolidators } = await replicas({
      facts: [
        ["User's name is Anton", "has a dog"],
        ["user's name is anton.", "Has a dog!", "likes tea"],
      ],
      reconcile: "{}",
    });

    await Promise.all(consolidators.map((c, i) => c.distillThread(THREADS[i]!)));

    const facts = await store.listResourceFacts(RESOURCE, { includeRetired: true });
    expect(facts.map((f) => f.text.toLowerCase().replace(/[.!]$/, "")).sort()).toEqual([
      "has a dog",
      "likes tea",
      "user's name is anton",
    ]);
  });

  it("leaves one current fact when both replicas replace the same old fact", async () => {
    const { store, consolidators } = await replicas({
      facts: [["lives in Lisbon"], ["Lives in Lisbon."]],
      // The only candidate (1) is the Berlin fact; each replica retires it for its new fact 1.
      reconcile: JSON.stringify({ replaces: [{ new: 1, old: 1 }] }),
    });
    const berlin = await store.appendResourceFact(RESOURCE, {
      text: "lives in Berlin",
      source: "model",
    });

    await Promise.all(consolidators.map((c, i) => c.distillThread(THREADS[i]!)));

    const current = await store.listResourceFacts(RESOURCE);
    expect(current).toHaveLength(1);
    expect(current[0]!.text.toLowerCase()).toStartWith("lives in lisbon");
    const history = await store.listResourceFacts(RESOURCE, { includeRetired: true });
    expect(history).toHaveLength(2);
    expect(history.find((f) => f.id === berlin.id)!.supersededBy).toBe(current[0]!.id);
  });
});
