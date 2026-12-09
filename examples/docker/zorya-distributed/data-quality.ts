import { contentText, tool, type LLMProvider } from "@promin/agent";
import { z } from "zod";

export const dataQualityAgentId = "data-quality-agent";
export const profileWorkflowName = "profile-dataset";

const datasetIdSchema = z.enum(["orders", "inventory"]);
export type DatasetId = z.infer<typeof datasetIdSchema>;
export const datasets = [
  { id: "orders", label: "Orders", description: "Order totals and sales regions" },
  { id: "inventory", label: "Inventory", description: "Stock counts by warehouse" },
] satisfies Array<{ id: DatasetId; label: string; description: string }>;

export const profileRequest = z.object({ datasetId: datasetIdSchema });
export const chatRequest = profileRequest.extend({ question: z.string().trim().min(1).max(500) });
export const profileRunId = z.templateLiteral(["dataset-profile-", z.uuid()]);
const profileCommand = profileRequest.extend({ workflowId: profileRunId });
const chatTask = chatRequest.extend({ workflowId: profileRunId });

export type CoordinatorFetch = (path: string, init?: RequestInit) => Promise<Response>;

export function createCoordinatorFetch(url: string, apiKey: string): CoordinatorFetch {
  return (path, init) => {
    const headers = new Headers(init?.headers);
    headers.set("authorization", `Bearer ${apiKey}`);
    return fetch(new URL(path, url), { ...init, headers });
  };
}

export async function startDatasetProfile(
  coordinator: CoordinatorFetch,
  command: z.infer<typeof profileCommand>,
  signal?: AbortSignal,
): Promise<string> {
  const { datasetId, workflowId } = profileCommand.parse(command);
  const response = await coordinator(`/api/workflows/${profileWorkflowName}/runs`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ workflowId, input: { datasetId } }),
    signal: signal ?? null,
  });
  if (!response.ok) throw new Error(`Zorya declined the profile run (HTTP ${response.status}).`);
  return z.object({ workflowId: profileRunId }).parse(await response.json()).workflowId;
}

export function createProfileTool(coordinator: CoordinatorFetch) {
  return tool({
    name: "profileDataset",
    description: "Queue a quality profile of a selected sample dataset.",
    parameters: profileCommand,
    idempotent: true,
    execute: async (input, context) => ({
      workflowId: await startDatasetProfile(coordinator, input, context?.signal),
    }),
  });
}

// The Compose demo uses a scripted provider so the full tool path runs offline.
export function createDataQualityAgent(): LLMProvider {
  const chat: LLMProvider["chat"] = async ({ messages, tools }) => {
    const last = messages.at(-1);
    if (last?.role === "tool") {
      return {
        content: last.isError
          ? "The profile could not be started."
          : "Profile queued. The report will appear in the workspace when the worker finishes.",
        finishReason: "stop",
      };
    }

    let task: unknown;
    try {
      task = JSON.parse(last?.role === "user" ? contentText(last.content) : "");
    } catch {
      return {
        content: "Select a sample dataset in the data-quality app.",
        finishReason: "stop",
      };
    }

    const parsed = chatTask.safeParse(task);
    if (!parsed.success || !tools?.some(({ name }) => name === "profileDataset")) {
      return { content: "The selected dataset could not be profiled.", finishReason: "stop" };
    }
    const { question, ...input } = parsed.data;
    if (!/\b(profile|quality|check|wrong|missing|duplicates?|issues?|inspect)\b/i.test(question)) {
      return {
        content: "Ask me to check the quality of the selected dataset.",
        finishReason: "stop",
      };
    }
    return {
      content: null,
      finishReason: "tool_calls",
      toolCalls: [{ id: "profile-selected-dataset", name: "profileDataset", input }],
    };
  };

  return {
    chat,
    async *chatStream(params) {
      const response = await chat(params);
      for (const delta of response.content?.match(/\S+\s*/g) ?? []) yield { delta };
      yield {
        delta: "",
        finishReason: response.finishReason,
        ...(response.toolCalls && { toolCalls: response.toolCalls }),
      };
    },
  };
}
