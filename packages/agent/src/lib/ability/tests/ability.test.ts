import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { agent } from "../../agent/agent-builder.ts";
import { scriptedLLM } from "../../testing/scripted-llm.ts";
import { tool, type ToolScope } from "../../tool.ts";
import type { AgentAbility } from "../ability.ts";

const ping = (name: string) =>
  tool({ name, description: name, parameters: z.object({}), execute: async () => "pong" });

function ability(name: string, extra: Partial<AgentAbility> = {}): AgentAbility {
  return { name, instructions: `Use ${name}.`, tools: [ping(`${name}_ping`)], ...extra };
}

describe("abilities", () => {
  it("bring tools and instructions, whatever the order of the calls", async () => {
    const llm = scriptedLLM(["hi"]);
    const built = agent("a")
      .model(llm)
      .abilities(ability("web"), ability("files"))
      .tools(ping("own"))
      .instructions("You help.")
      .build();
    await built.invoke("hello");
    const [call] = llm.calls;
    expect(call!.messages[0]!.content).toBe("You help.\n\n# web\nUse web.\n\n# files\nUse files.");
    expect(call!.tools!.map((t) => t.name).sort()).toEqual(["files_ping", "own", "web_ping"]);
  });

  it("must have different names and tools", () => {
    const base = agent("a").model(scriptedLLM([]));
    expect(() => base.abilities(ability("web"), ability("web"))).toThrow('ability "web"');
    const clash = base.abilities(ability("web"), ability("net", { tools: [ping("web_ping")] }));
    expect(() => clash.build()).toThrow('tool "web_ping"');
  });

  it("clean up after every way a turn stops here", async () => {
    const settled: Array<ToolScope["threadId"]> = [];
    const hooks = {
      settled: async ({ scope }: { scope: ToolScope }) => {
        settled.push(scope.threadId);
        throw new Error("ignored");
      },
    };
    const ask = { ...ping("ask"), requireApproval: true };
    const llm = scriptedLLM([
      "answered",
      {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [{ id: "c1", name: "ask", input: {} }],
      },
      "approved",
    ]);
    const built = agent("a")
      .model(llm)
      .abilities(ability("x", { tools: [ask], hooks }))
      .configure({ llmRetry: false })
      .build({ namespaceId: "n" });
    const thread = await built.thread("t");
    expect(await thread.send("one").then((r) => r.text)).toBe("answered");
    expect(settled).toEqual(["t"]);
    await thread.send("two").catch(() => {});
    expect(settled).toEqual(["t", "t"]);
    await thread.resume!("c1", { approved: true });
    expect(settled).toEqual(["t", "t", "t"]);
    await thread.send("three").catch(() => {});
    expect(settled).toHaveLength(4);
    await built.invoke("one-shot").catch(() => {});
    expect(settled.at(-1)).toBeUndefined();
    expect(settled).toHaveLength(5);
  });
});
