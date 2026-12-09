// ---------------------------------------------------------------------------
// typed-client.ts — the typed chat client from a Node / Bun program.
//
//   bun --conditions=@promin/source packages/zorya/examples/chat/typed-client.ts
//
// Talks to ZORYA_URL when set (run chat-demo-server.ts first), else starts
// the demo server in this process. Creates a thread, streams a turn with a
// tool call, streams one that waits for an approval, approves it while
// streaming the resumed turn, then reads the thread's history page by page.
// ---------------------------------------------------------------------------

import { ZoryaChatClient, type ChatTurnEvent } from "@promin/zorya-client/chat";
import { CHAT_DEMO_AGENT, createChatDemoServer } from "./chat-demo-server.ts";

let url = process.env.ZORYA_URL;
const local = url === undefined ? await createChatDemoServer() : undefined;
if (local) {
  local.listen({ port: 4199 });
  await local.ready();
  url = "http://localhost:4199";
}

const chat = new ZoryaChatClient({
  url: url!,
  agentId: CHAT_DEMO_AGENT,
  namespaceId: "demo",
  resourceId: "alice",
  // headers: { authorization: `Bearer ${process.env.ZORYA_API_KEY}` },
});

/** Print a turn's events as they arrive; answer the last one. */
async function show(stream: AsyncIterable<ChatTurnEvent>): Promise<ChatTurnEvent | undefined> {
  let last: ChatTurnEvent | undefined;
  for await (const event of stream) {
    last = event;
    switch (event.type) {
      case "text-delta":
        process.stdout.write(event.delta);
        break;
      case "tool-call":
        console.log(`\n[tool] ${event.toolName}(${JSON.stringify(event.input)})`);
        break;
      case "tool-result":
        console.log(
          `[tool] ${event.toolName} -> ${event.content}${event.failed ? " (failed)" : ""}`,
        );
        break;
      case "approval-required":
        console.log(
          `\n[approval] ${event.toolName}(${JSON.stringify(event.input)}) waits for a decision`,
        );
        break;
      case "done":
        console.log(
          `\n[done] ${event.finishReason}, ${event.usage.inputTokens}+${event.usage.outputTokens} tokens`,
        );
        break;
      case "error":
        console.log(`\n[error] ${event.error}${event.message ? `: ${event.message}` : ""}`);
        break;
    }
  }
  return last;
}

const thread = await chat.createThread({ title: "Order questions" });
console.log(`thread ${thread.threadId}`);

await show(chat.streamMessage({ threadId: thread.threadId, content: "Where is order o-123?" }));

const suspended = await show(
  chat.streamMessage({ threadId: thread.threadId, content: "Please refund order o-123." }),
);
if (suspended?.type === "suspended") {
  for (const approval of suspended.approvals) {
    console.log(`approving ${approval.toolName} (${approval.toolCallId})`);
    await show(
      chat.decideApproval({
        threadId: thread.threadId,
        toolCallId: approval.toolCallId,
        approved: true,
      }),
    );
  }
}

for await (const page of chat.pageMessages({ threadId: thread.threadId, pageSize: 10 })) {
  for (const message of page.messages) {
    const text =
      message.role === "assistant" && message.toolCalls?.length
        ? message.toolCalls
            .map((call) => `calls ${call.name}(${JSON.stringify(call.input)})`)
            .join(", ")
        : typeof message.content === "string"
          ? message.content
          : JSON.stringify(message.content);
    console.log(`${message.role.padEnd(9)} ${text}`);
  }
}

await local?.stop();
