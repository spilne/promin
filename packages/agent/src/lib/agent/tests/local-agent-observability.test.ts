// ---------------------------------------------------------------------------
// LocalAgent.withObservability: a host-wide trace exporter and metrics sink
// fill in where the agent has none, and never replace the agent's own.
// ---------------------------------------------------------------------------

import { describe, expect, it } from "bun:test";
import { createWorkflowRunner, InMemoryWorkflowStorage } from "@promin/workflow";
import type { LLMProvider } from "../../llm-provider.ts";
import { InMemoryAgentMetrics } from "../../metrics/types.ts";
import type { AgentTraceExporter } from "../../trace-export.ts";
import { LocalAgent } from "../local-agent.ts";

const answer: LLMProvider = { chat: async () => ({ content: "done", finishReason: "stop" }) };

function recordingExporter(): AgentTraceExporter & { readonly turns: string[] } {
  const turns: string[] = [];
  return { turns, exportTurn: ({ trace }) => void turns.push(trace.workflowId) };
}

function agent(own?: { traceExporter?: AgentTraceExporter }): LocalAgent {
  return new LocalAgent({
    namespaceId: "acme",
    runner: createWorkflowRunner({ storage: new InMemoryWorkflowStorage() }),
    agent: {
      name: "helper",
      llm: answer,
      llmProvider: "openai",
      llmModel: "gpt-test",
      ...own,
    },
  });
}

describe("LocalAgent.withObservability", () => {
  it("exports turns and records metrics through the host-wide sinks", async () => {
    const host = recordingExporter();
    const metrics = new InMemoryAgentMetrics();
    const observed = agent().withObservability({ traceExporter: host, metrics });
    await observed.invoke({ task: "go" });
    expect(host.turns).toHaveLength(1);
    expect(metrics.counterTotal("llm.calls")).toBe(1);
    expect(metrics.histogramSamples("gen_ai.client.operation.duration")).toHaveLength(1);
  });

  it("keeps the agent's own exporter", async () => {
    const own = recordingExporter();
    const host = recordingExporter();
    await agent({ traceExporter: own })
      .withObservability({ traceExporter: host })
      .invoke({ task: "go" });
    expect(own.turns).toHaveLength(1);
    expect(host.turns).toHaveLength(0);
  });
});
