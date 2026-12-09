// ---------------------------------------------------------------------------
// LocalAgent turns whose task carries image / file parts:
//   - the model receives the parts; the thread stores them and later turns
//     replay them from history
//   - the parts ride in the turn's durable input, so a retried turn (same
//     key) matches them regardless of key order, and other parts conflict
//   - a framed (scheduled) task keeps its parts behind a header text part
//   - a fork copies them
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { InMemoryWorkflowStorage, createWorkflowRunner } from "@promin/workflow";
import { TurnKeyConflictError } from "../errors.ts";
import { LocalAgent, threadTurnWorkflowId } from "../local-agent.ts";
import { InMemoryMemoryStore } from "../../memory/in-memory-memory-store.ts";
import type { ThreadKey } from "../../memory/types.ts";
import type { ContentPart } from "../../content-part.ts";
import { filePart, imagePart, textPart } from "../../content-text.ts";
import { scriptedLLM } from "../../tests/engine-harness.ts";

const KEY: ThreadKey = { namespaceId: "acme", resourceId: "alice", threadId: "t-1" };
const PNG = "iVBORw0KGgo=";

const TASK: ContentPart[] = [
  textPart("What is on this receipt?"),
  imagePart({ data: PNG, mediaType: "image/png", alt: "receipt" }),
  filePart({ url: "https://example.com/terms.pdf", mediaType: "application/pdf" }),
];

function makeAgent(llm: ReturnType<typeof scriptedLLM>) {
  const storage = new InMemoryWorkflowStorage();
  const memory = new InMemoryMemoryStore();
  const agent = new LocalAgent({
    namespaceId: "acme",
    resourceId: "alice",
    runner: createWorkflowRunner({ storage }),
    memory,
    agent: { name: "vision", llm, llmRetry: false },
  });
  return { agent, memory, storage };
}

const reply = (content: string) => ({ content, finishReason: "stop" as const });

describe("LocalAgent — multimodal tasks", () => {
  it("sends the parts to the model, stores them, and replays them on later turns", async () => {
    const llm = scriptedLLM([reply("42 EUR"), reply("You asked about a receipt.")]);
    const { agent, memory } = makeAgent(llm);
    const thread = await agent.thread("t-1");

    expect(await (await thread.send({ task: TASK })).text).toBe("42 EUR");
    expect(llm.calls[0]!.messages.at(-1)).toEqual({ role: "user", content: TASK });

    const stored = await memory.getMessages(KEY);
    expect(stored.map((m) => [m.role, m.content])).toEqual([
      ["user", TASK],
      ["assistant", "42 EUR"],
    ]);

    await thread.send({ task: "What did I ask?" });
    const second = llm.calls[1]!.messages;
    expect(second.find((m) => m.role === "user" && Array.isArray(m.content))?.content).toEqual(
      TASK,
    );
    expect((await thread.messages()).map((m) => m.content)[0]).toEqual(TASK);
  });

  it("keeps the parts in the turn's durable input and matches a retry by content", async () => {
    const llm = scriptedLLM([reply("42 EUR")]);
    const { agent, storage } = makeAgent(llm);
    const thread = await agent.thread("t-1");
    await thread.send({ task: TASK }, { turnKey: "req-1" });

    const turnId = threadTurnWorkflowId({ namespaceId: "acme", threadId: "t-1", turnKey: "req-1" });
    expect((await storage.loadWorkflow(turnId))?.input).toMatchObject({ task: TASK });

    // Same parts, keys in another order (as a client re-serializing them
    // might send): the same turn, answered from the first run.
    const reordered: ContentPart[] = [
      { text: "What is on this receipt?", type: "text" },
      {
        alt: "receipt",
        source: { data: PNG, mediaType: "image/png", type: "base64" },
        type: "image",
      },
      {
        source: { mediaType: "application/pdf", url: "https://example.com/terms.pdf", type: "url" },
        type: "file",
      },
    ];
    const retry = await thread.send({ task: reordered }, { turnKey: "req-1" });
    expect(await retry.text).toBe("42 EUR");
    expect(llm.calls).toHaveLength(1);

    await expect(
      thread.send(
        { task: [textPart("What is on this receipt?"), imagePart({ url: "https://e.com/x.png" })] },
        { turnKey: "req-1" },
      ),
    ).rejects.toBeInstanceOf(TurnKeyConflictError);
  });

  it("puts a non-user source's header in front of the parts", async () => {
    const llm = scriptedLLM([reply("done")]);
    const { agent } = makeAgent(llm);
    const firedAt = new Date("2026-01-01T00:00:00.000Z");
    await agent.invoke({ task: TASK, source: { kind: "scheduled", firedAt } });
    expect(llm.calls[0]!.messages.at(-1)).toEqual({
      role: "user",
      content: [textPart(`[Scheduled trigger at ${firedAt.toISOString()}]`), ...TASK],
    });
  });

  it("a forked thread keeps the parts", async () => {
    const llm = scriptedLLM([reply("42 EUR")]);
    const { agent, memory } = makeAgent(llm);
    const thread = await agent.thread("t-1");
    await thread.send({ task: TASK });

    await agent.forkThread!("t-1", "t-2");
    const child = await memory.getMessages({ ...KEY, threadId: "t-2" });
    expect(child.map((m) => m.content)).toEqual([TASK, "42 EUR"]);
  });
});
