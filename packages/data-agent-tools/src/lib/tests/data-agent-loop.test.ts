// An agent answers an analytical question over a few hundred thousand rows
// through describe_dataset → query_dataset, driven by a scripted model. The
// test asserts the model's context only ever held previews, not the data.

import { afterAll, describe, expect, it } from "bun:test";
import { DataFrame } from "@promin/data";
import { LocalAgent, type LLMChatParams, type LLMProvider, type LLMResponse } from "@promin/agent";
import { createWorkflowRunner, InMemoryWorkflowStorage } from "@promin/workflow";
import { createDataTools } from "../data-tools.ts";
import { createDataWorkspace, type DataWorkspace } from "../data-workspace.ts";
import { revenueByRegion, salesRows } from "./fixtures.ts";

const ROWS = 300_000;
const PREVIEW_ROWS = 5;
const SALES = salesRows(ROWS);
const EXPECTED = revenueByRegion(SALES.filter((r) => r.year === 2024));

interface ToolMessageJson {
  dataset?: string;
  rowCount?: number;
  preview?: unknown[];
}

/**
 * Plays an analyst: describe the dataset, run one aggregate query on what
 * the description showed, then answer from the query's preview.
 */
function scriptedAnalyst(seen: LLMChatParams[]): LLMProvider {
  return {
    chat: async (params): Promise<LLMResponse> => {
      seen.push(params);
      const toolResults = params.messages.filter((m) => m.role === "tool");
      if (toolResults.length === 0) {
        return {
          content: null,
          finishReason: "tool_calls",
          toolCalls: [
            { id: "call-describe", name: "describe_dataset", input: { dataset: "sales" } },
          ],
        };
      }
      if (toolResults.length === 1) {
        const described = JSON.parse(String(toolResults[0]!.content)) as {
          columns: Array<{ name: string }>;
        };
        const names = described.columns.map((c) => c.name);
        if (!names.includes("region") || !names.includes("amount")) throw new Error("bad schema");
        return {
          content: null,
          finishReason: "tool_calls",
          toolCalls: [
            {
              id: "call-query",
              name: "query_dataset",
              input: {
                dataset: "sales",
                filter: [{ column: "year", op: "eq", value: 2024 }],
                groupBy: ["region"],
                aggregate: [{ name: "revenue", fn: "sum", column: "amount" }],
                sort: [{ column: "revenue", order: "desc" }],
                limit: 1,
              },
            },
          ],
        };
      }
      const result = JSON.parse(String(toolResults[1]!.content)) as {
        preview: Array<{ region: string; revenue: number }>;
      };
      const top = result.preview[0]!;
      return {
        content: `The top region in 2024 is ${top.region} with revenue ${top.revenue}.`,
        finishReason: "stop",
      };
    },
  };
}

for (const engine of ["duckdb", "memory"] as const) {
  describe(`data agent loop (${engine} engine)`, () => {
    let workspace: DataWorkspace | undefined;
    afterAll(() => workspace?.close());

    it(`answers over ${ROWS} rows while the context only holds previews`, async () => {
      workspace = createDataWorkspace({
        engine,
        limits: { previewRows: PREVIEW_ROWS, maxProfileRows: 20_000 },
        datasets: [
          {
            kind: "frame",
            name: "sales",
            description: "Sales: one row per order",
            frame: DataFrame.fromArray(SALES),
          },
        ],
      });
      const seen: LLMChatParams[] = [];
      const agent = new LocalAgent({
        namespaceId: "acme",
        runner: createWorkflowRunner({ storage: new InMemoryWorkflowStorage() }),
        agent: {
          name: "analyst",
          llm: scriptedAnalyst(seen),
          systemPrompt: "Answer questions about the datasets with the data tools.",
          tools: { ...createDataTools({ workspace }) },
        },
      });

      const run = await agent.invoke({ task: "Which region had the highest revenue in 2024?" });
      const top = EXPECTED[0]!;
      expect(await run.text).toBe(
        `The top region in 2024 is ${top.region} with revenue ${top.revenue}.`,
      );
      expect(seen).toHaveLength(3);

      // Every tool result the model saw is a handle + bounded preview.
      const toolMessages = seen.at(-1)!.messages.filter((m) => m.role === "tool");
      expect(toolMessages).toHaveLength(2);
      for (const message of toolMessages) {
        const content = String(message.content);
        expect(content.length).toBeLessThan(12_000);
        const parsed = JSON.parse(content) as ToolMessageJson;
        expect(parsed.preview?.length ?? 0).toBeLessThanOrEqual(PREVIEW_ROWS);
      }
      const described = JSON.parse(String(toolMessages[0]!.content)) as ToolMessageJson;
      expect(described.rowCount).toBe(ROWS);
      const queried = JSON.parse(String(toolMessages[1]!.content)) as ToolMessageJson;
      expect(queried.dataset).toMatch(/^r_[0-9a-f]{12}$/);

      // The whole context of every model call stays tiny next to the data.
      const dataChars = JSON.stringify(SALES.slice(0, 10_000)).length * (ROWS / 10_000);
      for (const params of seen) {
        const contextChars = params.messages.reduce(
          (sum, m) =>
            sum +
            (typeof m.content === "string" ? m.content.length : JSON.stringify(m.content).length),
          0,
        );
        expect(contextChars).toBeLessThan(15_000);
        expect(contextChars).toBeLessThan(dataChars / 1_000);
      }
      // No row past the preview leaked: ids beyond the first preview rows never appear.
      const transcript = JSON.stringify(seen.at(-1)!.messages);
      expect(transcript).not.toContain(`"id":${PREVIEW_ROWS + 1},`);
    }, 120_000);
  });
}
