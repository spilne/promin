---
title: "Agent data tools — an agent analyzes 250k rows through previews"
description: "describe_dataset and sql_query over a frame and a confined CSV, with a scripted model offline or a real one."
---

<!-- @embed examples/03-data/07-agent-data-tools.ts -->

```ts
/**
 * An agent answers analytical questions over 250 000 rows with the data
 * tool pack: it sees dataset handles, schemas, row counts and small
 * previews, never the rows themselves.
 *
 * Runs offline with a scripted model:
 *   bun --conditions=@promin/source examples/03-data/07-agent-data-tools.ts
 *
 * With a real model, set OPENAI_API_KEY (and optionally OPENAI_MODEL); the
 * model then picks the tools itself:
 *   OPENAI_API_KEY=sk-... bun --conditions=@promin/source examples/03-data/07-agent-data-tools.ts
 */

import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import {
  LocalAgent,
  openai,
  type LLMProvider,
  type LLMResponse,
  type Message,
} from "@promin/agent";
import { DataFrame } from "@promin/data";
import { createDataTools, createDataWorkspace } from "@promin/data-agent-tools";
import { createWorkflowRunner, InMemoryWorkflowStorage } from "@promin/workflow";

// --- Data: an in-memory frame of orders, plus a CSV of customers on disk ---

const REGIONS = ["north", "south", "east", "west", "central"];
const orders = DataFrame.fromArray(
  Array.from({ length: 250_000 }, (_, i) => ({
    order_id: i + 1,
    customer_id: (i % 400) + 1,
    region: REGIONS[(i * 7) % REGIONS.length]!,
    amount: ((i * 37) % 1000) + 0.5,
  })),
);

const dataRoot = await mkdtemp(join(tmpdir(), "agent-data-"));
const customers = ["customer_id,segment"];
for (let id = 1; id <= 400; id++) customers.push(`${id},${id % 3 === 0 ? "enterprise" : "retail"}`);
await Bun.write(join(dataRoot, "customers.csv"), `${customers.join("\n")}\n`);

// --- The workspace: named datasets, confined paths, bounded results ---

const workspace = createDataWorkspace({
  dataRoot, // file datasets must live under it
  outputRoot: join(dataRoot, "exports"), // export_dataset writes here (approval-gated)
  limits: { previewRows: 5, queryTimeoutMs: 20_000 },
  datasets: [
    { kind: "frame", name: "orders", description: "One row per order", frame: orders },
    { kind: "file", name: "customers", path: "customers.csv", description: "Customer segments" },
  ],
});
const tools = createDataTools({ workspace });

// --- The model: a real one when an API key is set, a scripted analyst otherwise ---

/** Describe → SQL over a join → answer from the preview. */
function scriptedAnalyst(): LLMProvider {
  return {
    chat: async ({ messages }): Promise<LLMResponse> => {
      const results = messages.filter((m: Message) => m.role === "tool");
      if (results.length === 0) {
        return {
          content: null,
          finishReason: "tool_calls",
          toolCalls: [{ id: "c1", name: "describe_dataset", input: { dataset: "orders" } }],
        };
      }
      if (results.length === 1) {
        return {
          content: null,
          finishReason: "tool_calls",
          toolCalls: [
            {
              id: "c2",
              name: "sql_query",
              input: {
                sql: `SELECT c.segment, o.region, SUM(o.amount) AS revenue
                      FROM orders o JOIN customers c USING (customer_id)
                      GROUP BY ALL ORDER BY revenue DESC LIMIT 3`,
              },
            },
          ],
        };
      }
      const top = JSON.parse(String(results[1]!.content)) as {
        preview: Array<{ segment: string; region: string; revenue: number }>;
      };
      const best = top.preview[0]!;
      return {
        content: `The biggest segment/region pair is ${best.segment} in ${best.region} (revenue ${best.revenue}).`,
        finishReason: "stop",
      };
    },
  };
}

const apiKey = process.env["OPENAI_API_KEY"];
const llm = apiKey
  ? openai(process.env["OPENAI_MODEL"] ?? "gpt-4o", { apiKey })
  : scriptedAnalyst();

const agent = new LocalAgent({
  namespaceId: "examples",
  runner: createWorkflowRunner({ storage: new InMemoryWorkflowStorage() }),
  agent: {
    name: "analyst",
    llm,
    systemPrompt:
      "You are a data analyst. Use the data tools: list_datasets, describe_dataset, then " +
      "query_dataset or sql_query. Aggregate in the query; results only show a preview.",
    tools: { ...tools },
  },
});

const run = await agent.invoke({
  task: "Which customer segment and region bring in the most revenue?",
});
console.log(await run.text);

const sent = (await run.messages).filter((m) => m.role === "tool");
console.log(
  `Tool results the model saw: ${sent.length}, ${sent.reduce((n, m) => n + String(m.content).length, 0)} characters in total.`,
);

await workspace.close();
await rm(dataRoot, { recursive: true, force: true });
```

<!-- @end -->
