import { describe, expect, test } from "bun:test";
import { scriptedLLM } from "../scripted-llm.ts";

describe("scriptedLLM", () => {
  test("supports string replies and reports unused replies", async () => {
    const llm = scriptedLLM(["hello", { content: "world", finishReason: "stop" }]);
    await expect(llm.chat({ messages: [] })).resolves.toEqual({
      content: "hello",
      finishReason: "stop",
    });
    expect(llm.calls).toHaveLength(1);
    expect(() => llm.assertDone()).toThrow("1 unused response");
    await llm.chat({ messages: [] });
    expect(() => llm.assertDone()).not.toThrow();
  });

  test("reports extra calls and can reset for deterministic replay", async () => {
    const llm = scriptedLLM(["again"]);
    const params = { messages: [] };
    await llm.chat(params);
    await expect(llm.chat(params)).rejects.toThrow("scripted LLM exhausted after 1 calls");
    expect(llm.calls).toHaveLength(2);
    expect(() => llm.assertDone()).toThrow("1 extra call");
    llm.reset();
    expect(llm.calls).toHaveLength(0);
    await expect(llm.chat(params)).resolves.toEqual({ content: "again", finishReason: "stop" });
    expect(() => llm.assertDone()).not.toThrow();
  });
});
