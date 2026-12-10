import { describe, expect, it } from "bun:test";
import { InMemoryWorkflowStorage, createWorkflowRunner } from "@promin/workflow";
import { LocalAgent } from "../local-agent.ts";
import type { AgentEvent } from "../types.ts";
import type { LLMProvider } from "../../llm-provider.ts";

async function collect(stream: AsyncIterable<AgentEvent>): Promise<AgentEvent[]> {
  const events: AgentEvent[] = [];
  for await (const event of stream) events.push(event);
  return events;
}

describe("LocalAgent guardrails", () => {
  it("forwards policies to one-shot and thread turns and surfaces their safe events", async () => {
    let calls = 0;
    let checks = 0;
    const llm: LLMProvider = {
      chat: async () => ({ content: `raw-${++calls}`, finishReason: "stop" }),
    };
    const agent = new LocalAgent({
      namespaceId: "acme",
      runner: createWorkflowRunner({ storage: new InMemoryWorkflowStorage() }),
      agent: {
        name: "guarded",
        llm,
        guardrails: {
          output: [
            {
              id: "safe-output",
              stage: "output",
              evaluate: (response) => {
                checks += 1;
                return {
                  action: "transform",
                  value: { ...response, content: `safe-${calls}` },
                  reason: "normalized",
                  metadata: { classifier: "local", unsafe: { content: response.content } },
                };
              },
            },
          ],
        },
      },
    });

    const oneShot = await agent.invoke({ task: "one" });
    expect(await oneShot.text).toBe("safe-1");
    const oneShotEvents = await collect(oneShot.fullStream);

    const thread = await agent.thread("thread-1");
    const turn = await thread.send({ task: "two" });
    expect(await turn.text).toBe("safe-2");
    const threadEvents = await collect(turn.fullStream);

    expect(checks).toBe(2);
    for (const events of [oneShotEvents, threadEvents]) {
      expect(events).toContainEqual({
        type: "guardrail-checked",
        guardrailId: "safe-output",
        stage: "output",
        action: "transform",
        startedAt: expect.any(Number),
        durationMs: expect.any(Number),
        reason: "normalized",
        metadata: { classifier: "local" },
      });
      const checked = events.find((event) => event.type === "guardrail-checked");
      expect(JSON.stringify(checked)).not.toContain("raw-");
    }
  });
});
