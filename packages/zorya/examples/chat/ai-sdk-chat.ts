// ---------------------------------------------------------------------------
// ai-sdk-chat.ts — a Zorya agent behind the AI SDK's chat, without a UI
// framework. `useChat` (React, Vue, Svelte) wraps the same `AbstractChat`
// and `DefaultChatTransport`, so the options below carry over as they are.
//
//   bun --conditions=@promin/source packages/zorya/examples/chat/ai-sdk-chat.ts
//
// Talks to ZORYA_URL when set (run chat-demo-server.ts first), else starts
// the demo server in this process. Sends a question (a tool call and its
// answer stream into the assistant message), then a refund request that
// waits for an approval: the stream ends with the approval-required data
// part; the app approves through the typed client and calls `sendMessage()`
// with no message, which streams the resumed turn into the same message.
// ---------------------------------------------------------------------------

import {
  AbstractChat,
  DefaultChatTransport,
  type ChatState,
  type ChatStatus,
  type UIMessage,
} from "ai";
import {
  APPROVAL_REQUIRED_DATA,
  ZoryaChatClient,
  type ChatApprovalRequiredData,
  type ChatStreamMetadata,
} from "@promin/zorya-client/chat";
import { CHAT_DEMO_AGENT, createChatDemoServer } from "./chat-demo-server.ts";

/** The chat's messages: Zorya's metadata and its approval-required data part. */
type ZoryaUIMessage = UIMessage<
  ChatStreamMetadata,
  { [APPROVAL_REQUIRED_DATA]: ChatApprovalRequiredData }
>;

/** A chat whose state is a plain array — what a framework binding keeps in its own reactive state. */
class ConsoleChat extends AbstractChat<ZoryaUIMessage> {
  constructor(params: { id: string; transport: DefaultChatTransport<ZoryaUIMessage> }) {
    let messages: ZoryaUIMessage[] = [];
    let status: ChatStatus = "ready";
    let error: Error | undefined;
    const state: ChatState<ZoryaUIMessage> = {
      get status() {
        return status;
      },
      set status(next) {
        status = next;
      },
      get error() {
        return error;
      },
      set error(next) {
        error = next;
      },
      get messages() {
        return messages;
      },
      set messages(next) {
        messages = next;
      },
      pushMessage: (message) => {
        messages = [...messages, message];
      },
      popMessage: () => {
        messages = messages.slice(0, -1);
      },
      replaceMessage: (index, message) => {
        messages = messages.map((m, i) => (i === index ? message : m));
      },
      snapshot: (value) => structuredClone(value),
    };
    super({ id: params.id, transport: params.transport, state });
  }
}

let url = process.env.ZORYA_URL;
const local = url === undefined ? await createChatDemoServer() : undefined;
if (local) {
  local.listen({ port: 4198 });
  await local.ready();
  url = "http://localhost:4198";
}

const zorya = new ZoryaChatClient({
  url: url!,
  agentId: CHAT_DEMO_AGENT,
  namespaceId: "demo",
  resourceId: "alice",
});

const chat = new ConsoleChat({
  // The chat id is the Zorya thread id.
  id: `chat-${crypto.randomUUID()}`,
  transport: new DefaultChatTransport<ZoryaUIMessage>({
    api: zorya.chatUrl,
    // The scope the agent routes need: { namespaceId, resourceId | ownerId }.
    body: zorya.chatBody,
    // headers: { authorization: `Bearer ${token}` },
    // Zorya keeps the thread's history: send only the new message.
    prepareSendMessagesRequest: ({ id, messages, body, trigger, messageId }) => ({
      body: { ...body, id, trigger, messageId, message: messages.at(-1) },
    }),
  }),
});

/** Print the assistant message the last request built. */
function printAnswer(): ZoryaUIMessage | undefined {
  const message = chat.messages.at(-1);
  if (message?.role !== "assistant") return undefined;
  for (const part of message.parts) {
    if (part.type === "text") console.log(`assistant: ${part.text}`);
    else if (part.type === "dynamic-tool" || part.type.startsWith("tool-")) {
      console.log(`  tool part: ${JSON.stringify(part)}`);
    } else if (part.type === `data-${APPROVAL_REQUIRED_DATA}` && "data" in part) {
      console.log(`  approvals: ${JSON.stringify(part.data.approvals)}`);
    }
  }
  if (message.metadata?.usage) console.log(`  usage: ${JSON.stringify(message.metadata.usage)}`);
  return message;
}

/** The approvals the latest assistant message waits for. */
function pendingApprovals(
  message: ZoryaUIMessage | undefined,
): ChatApprovalRequiredData["approvals"] {
  for (const part of message?.parts ?? []) {
    if (part.type === `data-${APPROVAL_REQUIRED_DATA}` && "data" in part)
      return part.data.approvals;
  }
  return [];
}

console.log("user: Where is order o-7?");
await chat.sendMessage({ text: "Where is order o-7?" });
printAnswer();

console.log("user: Refund order o-7, please.");
await chat.sendMessage({ text: "Refund order o-7, please." });
const waiting = printAnswer();

for (const approval of pendingApprovals(waiting)) {
  console.log(`approving ${approval.toolName} (${approval.toolCallId})`);
  // Decide through the approve route (it checks the approver's permission)...
  await zorya.approve({ threadId: chat.id, toolCallId: approval.toolCallId, approved: true });
}
// ...then continue: the resumed turn streams into the same assistant message.
await chat.sendMessage();
printAnswer();
if (chat.error) console.error(chat.error);

await local?.stop();
