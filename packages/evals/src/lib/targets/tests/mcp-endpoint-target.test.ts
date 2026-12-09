import { describe, expect, it } from "bun:test";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import {
  connectMcpClient,
  handleMcpEndpointRequest,
  resolveMcpEndpointTools,
  tool,
  type LLMChatParams,
  type LLMProvider,
  type LLMResponse,
  type RegisteredMcpEndpoint,
} from "@promin/agent";
import { z } from "zod";
import { runEval } from "../../runner.ts";
import { toolCalls } from "../../scorers/tool-calls.ts";
import { mcpEndpointTarget } from "../mcp-endpoint-target.ts";

const bookings: Array<{ city: string; seats: number }> = [];
const book = tool({
  name: "book_table",
  description: "Book a table.",
  parameters: z.object({ city: z.string(), seats: z.number() }),
  execute: async (input) => {
    bookings.push(input);
    return { ok: true, ref: `R-${bookings.length}` };
  },
});

const endpoint = {
  id: "dining",
  version: "v2",
  enabled: true,
  active: true,
  createdAt: 0,
  trust: "trusted",
  title: "Dining",
  instructions: "Book tables for the user.",
  tools: [{ kind: "tool", tool: "book_table" }],
  capabilities: [],
  namespaces: null,
  trustClientApproval: false,
  metadata: { description: null, tags: [] },
} as unknown as RegisteredMcpEndpoint;

async function connect() {
  const tools = await resolveMcpEndpointTools({ endpoint, shared: { book_table: book } });
  return connectMcpClient({
    transport: new StreamableHTTPClientTransport(new URL("http://test/mcp/dining"), {
      fetch: (url, init) =>
        handleMcpEndpointRequest({
          req: new Request(String(url), init),
          endpoint,
          tools,
          scope: {},
        }),
    }),
  });
}

/** Replies from a script and records what the model was shown. */
function scripted(responses: LLMResponse[]): LLMProvider & { seen: LLMChatParams[] } {
  const seen: LLMChatParams[] = [];
  let i = 0;
  return {
    seen,
    chat: async (params) => {
      seen.push(params);
      const r = responses[i++];
      if (!r) throw new Error("script exhausted");
      return r;
    },
  };
}

describe("mcpEndpointTarget", () => {
  it("runs the model against the server's own tools and instructions", async () => {
    const llm = scripted([
      {
        content: null,
        finishReason: "tool_calls",
        toolCalls: [{ id: "t1", name: "book_table", input: { city: "Rome", seats: 2 } }],
        usage: { inputTokens: 10, outputTokens: 5 },
      },
      { content: "Booked R-1.", finishReason: "stop", usage: { inputTokens: 20, outputTokens: 4 } },
    ]);
    const target = mcpEndpointTarget({
      id: "mcp:dining",
      version: "v2",
      connect,
      model: { provider: "test", id: "m1", llm },
    });
    const summary = await runEval({
      dataset: {
        id: "d",
        async *cases() {
          yield {
            id: "rome",
            input: "Table for two in Rome",
            metadata: {
              toolCalls: {
                calls: [{ tool: "book_table", args: { city: "Rome", seats: "number" } }],
              },
            },
          };
        },
      },
      target,
      scorers: [toolCalls()],
    });
    expect(summary.passRate).toBe(1);
    expect(summary.targetVersion).toBe("v2");
    const sample = summary.caseResults[0]?.samples[0];
    expect(sample?.output.output).toBe("Booked R-1.");
    expect(sample?.output.metrics.inputTokens).toBe(30);
    expect(bookings).toEqual([{ city: "Rome", seats: 2 }]);

    const first = llm.seen[0];
    expect(first?.tools?.map((t) => t.name)).toEqual(["book_table"]);
    expect(first?.tools?.[0]?.description).toBe("Book a table.");
    expect(JSON.stringify(first?.messages ?? first)).toContain("Book tables for the user.");
  });

  it("reports a connection failure as the case's error", async () => {
    const target = mcpEndpointTarget({
      id: "mcp:down",
      connect: () => Promise.reject(new Error("refused")),
      model: { provider: "test", id: "m1", llm: scripted([]) },
    });
    const out = await target.run({ id: "c", input: "hi" });
    expect(out.error).toBe("refused");
  });
});
