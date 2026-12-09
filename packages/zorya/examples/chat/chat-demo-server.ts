// ---------------------------------------------------------------------------
// chat-demo-server.ts — a Zorya server with one chat agent, for the chat
// client examples next to it.
//
//   bun --conditions=@promin/source packages/zorya/examples/chat/chat-demo-server.ts
//
// The agent, "orders", runs on a scripted model (no API key, no network):
// a message naming an order (`o-123`) makes it call `lookup_order`; a
// message asking for a refund calls `refund_order`, which waits for a
// person to approve it. Everything is in memory and the server runs in
// insecure mode: local development only.
// ---------------------------------------------------------------------------

import {
  contentText,
  InMemoryAgentRegistry,
  InMemoryMemoryStore,
  InMemoryPendingApprovalStore,
  resolveLocalAgent,
  tool,
  type LLMProvider,
} from "@promin/agent";
import { createWorkflowRunner, InMemoryBlobStore, InMemoryWorkflowStorage } from "@promin/workflow";
import { z } from "zod";
import { LocalWorkflows, ZoryaAgents, ZoryaServer } from "../../src/index.ts";

/** The agent the examples talk to. */
export const CHAT_DEMO_AGENT = "orders";

/** Calls a tool for a message naming an order, then answers with what the tool returned. */
function scriptedModel(): LLMProvider {
  let calls = 0;
  return {
    chat: async ({ messages }) => {
      const last = messages.at(-1);
      if (last?.role === "tool") {
        return {
          content: `Here is what I found: ${last.content}`,
          finishReason: "stop",
          usage: { inputTokens: 40, outputTokens: 12 },
        };
      }
      const text = last?.role === "user" ? contentText(last.content) : "";
      const orderId = /\bo-\d+\b/.exec(text)?.[0];
      if (orderId === undefined) {
        return {
          content: "Tell me an order id, like o-123, and I can look it up or refund it.",
          finishReason: "stop",
          usage: { inputTokens: 20, outputTokens: 16 },
        };
      }
      calls++;
      return {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [
          {
            id: `call-${calls}`,
            name: /refund/i.test(text) ? "refund_order" : "lookup_order",
            input: { orderId },
          },
        ],
        usage: { inputTokens: 30, outputTokens: 8 },
      };
    },
  };
}

const lookupOrder = tool({
  name: "lookup_order",
  description: "Look an order up by id.",
  parameters: z.object({ orderId: z.string() }),
  execute: async ({ orderId }) => ({ orderId, status: "shipped", carrier: "DHL" }),
});

const refundOrder = tool({
  name: "refund_order",
  description: "Refund an order. A person approves every refund.",
  parameters: z.object({ orderId: z.string() }),
  requireApproval: true,
  execute: async ({ orderId }) => ({ orderId, refunded: true }),
});

/** Build the demo server (not listening yet). */
export async function createChatDemoServer(): Promise<ZoryaServer> {
  const storage = new InMemoryWorkflowStorage();
  const runner = createWorkflowRunner({ storage });
  const memory = new InMemoryMemoryStore();
  const approvals = new InMemoryPendingApprovalStore();
  const registry = new InMemoryAgentRegistry();
  // Attachments: clients upload to /api/blobs, and the agent moves inline
  // images of a turn here. The server and the agent share the one store.
  const blobs = new InMemoryBlobStore();
  const llm = scriptedModel();
  await registry.register({
    id: CHAT_DEMO_AGENT,
    backend: {
      type: "local",
      // The resolver below ignores the model and runs the scripted one.
      model: { provider: "scripted", id: "orders-demo" },
      role: {
        inline: {
          systemPrompt: "You are the order desk.",
          tools: ["lookup_order", "refund_order"],
        },
      },
    },
    metadata: { description: "Looks orders up and refunds them (refunds need an approval)." },
  });
  const agents = new ZoryaAgents({
    registry,
    memory,
    approvals,
    resolve: (recipe) =>
      resolveLocalAgent(recipe, {
        runner,
        memory,
        approvals,
        blobs,
        llm: () => llm,
        tools: { lookup_order: lookupOrder, refund_order: refundOrder },
      }),
  });
  const workflows = new LocalWorkflows({ storage, runner, definitions: {} });
  return ZoryaServer.builder().workflows(workflows).agents(agents).blobs(blobs).insecure().build();
}

if (import.meta.main) {
  const port = Number(process.env.PORT ?? 4100);
  const server = await createChatDemoServer();
  server.listen({ port });
  await server.ready();
  console.log(`chat demo: http://localhost:${port}  (agent "${CHAT_DEMO_AGENT}")`);
  process.on("SIGINT", () => void server.stop().then(() => process.exit(0)));
}
