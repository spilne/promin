// ---------------------------------------------------------------------------
// LocalAgent with a blob store: inline media in a task is put in the store
// under the turn's namespace before the turn starts, so the thread's
// message row and the turn's durable input hold a blob ref; the model still
// receives the bytes inline, on this turn and on later turns that replay
// the message from history.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { InMemoryBlobStore, InMemoryWorkflowStorage, createWorkflowRunner } from "@promin/workflow";
import { LocalAgent, threadTurnWorkflowId } from "../local-agent.ts";
import { InMemoryMemoryStore } from "../../memory/in-memory-memory-store.ts";
import type { ThreadKey } from "../../memory/types.ts";
import type { ContentPart, ImagePart } from "../../content-part.ts";
import { imagePart, textPart } from "../../content-text.ts";
import { scriptedLLM } from "../../tests/engine-harness.ts";

const KEY: ThreadKey = { namespaceId: "acme", resourceId: "alice", threadId: "t-1" };
const IMAGE = new Uint8Array(20_000).map((_, i) => i % 251);
const IMAGE_B64 = Buffer.from(IMAGE).toString("base64");
const ICON_B64 = Buffer.from(new Uint8Array(100).fill(7)).toString("base64");

const TASK: ContentPart[] = [
  textPart("What is on this receipt?"),
  imagePart({ data: IMAGE_B64, mediaType: "image/png", alt: "receipt" }),
  imagePart({ data: ICON_B64, mediaType: "image/png", alt: "icon" }),
];

const reply = (content: string) => ({ content, finishReason: "stop" as const });

function makeAgent(llm: ReturnType<typeof scriptedLLM>) {
  const storage = new InMemoryWorkflowStorage();
  const memory = new InMemoryMemoryStore();
  const blobs = new InMemoryBlobStore();
  const agent = new LocalAgent({
    namespaceId: "acme",
    resourceId: "alice",
    runner: createWorkflowRunner({ storage }),
    memory,
    blobs,
    agent: { name: "vision", llm, llmRetry: false },
  });
  return { agent, memory, storage, blobs };
}

function imageOf(content: unknown, index: number): ImagePart {
  return (content as ContentPart[])[index] as ImagePart;
}

describe("LocalAgent — blob store", () => {
  it("stores large inline media as a blob ref and sends the model the bytes", async () => {
    const llm = scriptedLLM([reply("42 EUR"), reply("A receipt.")]);
    const { agent, memory, storage, blobs } = makeAgent(llm);
    const thread = await agent.thread("t-1");
    await thread.send({ task: TASK }, { turnKey: "req-1" });

    const [stored] = await memory.getMessages(KEY);
    const source = imageOf(stored!.content, 1).source;
    expect(source).toMatchObject({ type: "blob", mediaType: "image/png", size: IMAGE.length });
    if (source.type !== "blob") throw new Error("expected a blob source");
    // Below the threshold: stays inline.
    expect(imageOf(stored!.content, 2).source.type).toBe("base64");
    expect(imageOf(stored!.content, 1).alt).toBe("receipt");

    const blob = await blobs.get({ scope: "acme", ref: source.ref });
    expect(Buffer.from(blob!.data).equals(Buffer.from(IMAGE))).toBe(true);

    const turnId = threadTurnWorkflowId({ namespaceId: "acme", threadId: "t-1", turnKey: "req-1" });
    const input = (await storage.loadWorkflow(turnId))?.input as { task: unknown };
    expect(imageOf(input.task, 1).source).toEqual(source);
    expect(JSON.stringify(input)).not.toContain(IMAGE_B64);

    // The model sees the original bytes, now and when history replays them.
    expect(llm.calls[0]!.messages.at(-1)).toEqual({ role: "user", content: TASK });
    await thread.send({ task: "What did I ask?" });
    const replayed = llm.calls[1]!.messages.find(
      (m) => m.role === "user" && Array.isArray(m.content),
    );
    expect(replayed?.content).toEqual(TASK);
  });

  it("matches a retried turn that resends the same inline bytes", async () => {
    const llm = scriptedLLM([reply("42 EUR")]);
    const { agent } = makeAgent(llm);
    const thread = await agent.thread("t-1");
    await thread.send({ task: TASK }, { turnKey: "req-1" });
    const retry = await thread.send({ task: TASK }, { turnKey: "req-1" });
    expect(await retry.text).toBe("42 EUR");
    expect(llm.calls).toHaveLength(1);
  });

  it("puts one-shot media in the namespace's scope", async () => {
    const llm = scriptedLLM([reply("ok")]);
    const { agent, blobs } = makeAgent(llm);
    await agent.withScope({ namespaceId: "globex" }).invoke({ task: TASK });
    expect((await blobs.list({ scope: "globex" })).blobs).toHaveLength(1);
    expect((await blobs.list({ scope: "acme" })).blobs).toHaveLength(0);
    expect(llm.calls[0]!.messages.at(-1)).toEqual({ role: "user", content: TASK });
  });

  it("tells the model when a stored blob is gone", async () => {
    const llm = scriptedLLM([reply("42 EUR"), reply("It is gone.")]);
    const { agent, memory, blobs } = makeAgent(llm);
    const thread = await agent.thread("t-1");
    await thread.send({ task: TASK });
    const [stored] = await memory.getMessages(KEY);
    const source = imageOf(stored!.content, 1).source;
    if (source.type !== "blob") throw new Error("expected a blob source");
    await blobs.delete({ scope: "acme", ref: source.ref });

    // A fresh agent over the same stores, so no cached bytes.
    const fresh = new LocalAgent({
      namespaceId: "acme",
      resourceId: "alice",
      runner: createWorkflowRunner({ storage: new InMemoryWorkflowStorage() }),
      memory,
      blobs: new InMemoryBlobStore(),
      agent: { name: "vision", llm, llmRetry: false },
    });
    await (await fresh.thread("t-1")).send({ task: "Still there?" });
    const replayed = llm.calls[1]!.messages.find(
      (m) => m.role === "user" && Array.isArray(m.content),
    );
    expect((replayed?.content as ContentPart[])[1]).toEqual({
      type: "text",
      text: "[image unavailable: receipt]",
    });
  });
});
