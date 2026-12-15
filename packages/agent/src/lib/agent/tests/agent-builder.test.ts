import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { agent, InMemoryMemoryStore, LocalAgent, tool } from "../../../index.ts";
import { freshRunner, scriptedLLM } from "../../tests/engine-harness.ts";

const double = tool("double")
  .description("Double a number")
  .input(z.object({ n: z.number() }))
  .execute(({ n }) => 2 * n);
const answer = { content: "ok", finishReason: "stop" } as const;

describe("agent presets", () => {
  it("derives independent configurations and executes fluent tools", async () => {
    const llm = scriptedLLM([
      {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [{ id: "d", name: "double", input: { n: 4 } }],
      },
      answer,
      answer,
    ]);
    const base = agent("helper").instructions("Help").model(llm);
    const specialized = base.tools(double).maxSteps(2).build();
    const plain = base.build();
    expect(specialized).toBeInstanceOf(LocalAgent);
    expect(await (await specialized.invoke("double four")).text).toBe("ok");
    expect(llm.calls[1]!.messages.at(-1)).toMatchObject({ role: "tool", content: "8" });
    expect(await plain.stream("Hi").text).toBe("ok");
    expect(llm.calls[2]!.messages).toEqual([
      { role: "system", content: "Help" },
      { role: "user", content: "Hi" },
    ]);
    expect(llm.calls[2]!.tools ?? []).toHaveLength(0);
  });

  it("uses the supplied runner, memory and namespace across thread handles", async () => {
    const { runner, storage } = freshRunner();
    const llm = scriptedLLM([answer, answer]);
    const assistant = agent("support")
      .model(llm)
      .build({ runner, memory: new InMemoryMemoryStore(), namespaceId: "team" });
    const thread = await assistant.thread("inbox");
    await thread.send("one", { runId: "run-1" });
    expect((await storage.loadWorkflow("run-1"))?.status).toBe("completed");
    const again = await assistant.thread("inbox");
    expect(await again.stream("two").text).toBe("ok");
    expect(llm.calls[1]!.messages).toContainEqual({ role: "user", content: "one" });
  });

  it("forwards typed output and engine options", async () => {
    const llm = scriptedLLM([
      {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [{ id: "r", name: "_respond", input: { count: 5 } }],
      },
    ]);
    const assistant = agent("report")
      .output(z.object({ count: z.number() }))
      .model(llm)
      .configure({ maxTokens: 512 })
      .build();
    const out = await assistant.invoke({ task: "count" });
    expect(await out.output).toEqual({ count: 5 });
    expect(llm.calls[0]!.maxTokens).toBe(512);
  });

  it("checks configured limits just like the dedicated setter", () => {
    for (const maxSteps of [0, -1, 1.5, NaN, Infinity]) {
      expect(() => agent("helper").configure({ maxSteps })).toThrow(
        'Agent "helper" requires maxSteps to be a positive integer',
      );
    }
  });

  it("rejects invalid settings and duplicate tools at the point of use", () => {
    expect(() => agent(" ")).toThrow("name");
    expect(() => agent("a").maxSteps(0)).toThrow("positive integer");
    expect(() => agent("a").tools(double).tools(double)).toThrow('Duplicate tool "double"');
  });
});
