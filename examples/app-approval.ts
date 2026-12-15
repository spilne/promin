import { agent, promin, tool } from "@promin/agent";
import { scriptedLLM } from "@promin/agent/testing";
import { z } from "zod";

// Simulate a reviewer and an outbox. Nothing leaves this process.
export async function reviewDraft(approved: boolean) {
  const outbox: string[] = [];
  const publish = tool("publish")
    .description("Publish a reviewed announcement.")
    .input(z.object({ text: z.string() }))
    .configure({ requireApproval: true })
    .execute(({ text }) => {
      outbox.push(text);
      return "Published";
    });

  const model = scriptedLLM([
    {
      content: null,
      finishReason: "tool_calls",
      toolCalls: [
        { id: "draft-1", name: "publish", input: { text: "Office hours start Monday." } },
      ],
    },
    approved ? "Published." : "Kept as a draft.",
  ]);
  const events: string[] = [];
  const app = promin()
    .model(model)
    .agents({ editor: agent("editor").tools(publish) })
    .use({
      afterTurn: async ({ finishReason }) => {
        events.push(finishReason);
      },
    })
    .build();

  const run = await app.agent("editor").invoke("Publish the announcement.", {
    onApprovalRequired: async () => ({ approved, by: "demo-reviewer" }),
  });
  model.assertDone();
  return { answer: await run.text, outbox, events };
}

if (import.meta.main) console.log(await reviewDraft(process.argv.includes("--approve")));
