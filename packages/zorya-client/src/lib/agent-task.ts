// ---------------------------------------------------------------------------
// runAgentTask — execute an agentAction on a ZoryaWorker with streaming
// wired automatically.
//
// The "AgentWorker" pattern: a worker hosts an agent task, and each drive
// of the run emits on the worker's per-run bus (`worker.agentBus`), which
// is registered as the run's live stream and persisted to the run's
// `AGENT_EVENTS_STREAM`; dashboard SSE clients on
// `/api/runs/:id/agent-stream` get the events live (through the worker
// WebSocket relay) and replayed from storage.
//
// The task runs through `worker.run`: it holds one of the worker's slots,
// `stop` waits for it, and the worker must host the agent's workflow (list
// `agentAction(config)` in its `workflows`) so that after a crash or an
// approval suspension Zorya can queue the run for a worker that resumes it.
// Give that hosted definition `busFor: (id) => worker.agentBus(id)` so a
// resumed run streams too.
//
// Usage:
//
//   const research = { name: "research", llm, tools: { search, readUrl }, systemPrompt: "..." };
//   const worker: ZoryaWorker = new ZoryaWorker({
//     client,
//     workflows: [agentAction({ ...research, busFor: (id) => worker.agentBus(id) })],
//   });
//   const result = await runAgentTask(worker, research, {
//     workflowId: "research-1",
//     input: { task: "Summarize the latest paper on X" },
//   });
//
// While `result` resolves, any dashboard tab open on
// `/api/runs/research-1/agent-stream` receives the agent's events live.
// ---------------------------------------------------------------------------

import { agentAction, type SessionEventBus } from "@promin/agent";
import type { AgentActionConfig, AgentInput, AgentResult } from "@promin/agent";
import type { Workflow } from "@promin/workflow";
import type { ZoryaWorker } from "./worker.ts";

export interface RunAgentTaskParams {
  /** Stable workflow id for the agent run. Doubles as the SSE stream key. */
  workflowId: string;
  /** Task + optional message history fed into agentAction. */
  input: AgentInput;
  /**
   * Also emit the run's events here, for in-process subscribers (a CLI
   * logger, say), while this call drives the run.
   */
  bus?: SessionEventBus;
}

/**
 * Run an agent task on a worker with end-to-end streaming wired.
 *
 * The run emits on the worker's bus for it (`worker.agentBus`): live to
 * dashboard SSE clients through the worker control socket, and persisted
 * for replay. Storage I/O routes through the worker's runner (bound to the
 * ZoryaClient's `RemoteWorkflowStorage`), so journaled activities and run
 * history land on the central server like any other workflow. The run
 * goes through `worker.run`: it takes a slot, `stop` waits for it, and the
 * worker must host `agentAction(config)` (same name and version).
 */
export async function runAgentTask<TOutput = unknown>(
  worker: ZoryaWorker,
  // biome-ignore lint/suspicious/noExplicitAny: TOutput is inferred from outputSchema if given
  config: AgentActionConfig<any>,
  params: RunAgentTaskParams,
): Promise<AgentResult & { output?: TOutput }> {
  const extra = params.bus;
  const forwards: Array<() => void> = [];
  // The two `agentAction` overloads disambiguate on outputSchema's
  // presence; spreading `config` makes TS pick neither. Cast to the
  // implementation signature — runtime behavior is identical.
  // biome-ignore lint/suspicious/noExplicitAny: see comment above
  const wf = (agentAction as (cfg: AgentActionConfig<any>) => ReturnType<typeof agentAction>)({
    ...config,
    busFor: (workflowId) => {
      const bus = worker.agentBus(workflowId);
      if (bus && extra) forwards.push(bus.subscribe((event) => extra.emit(event)));
      return bus ?? extra;
    },
  });
  try {
    // `worker.run` refuses a task whose workflow the worker doesn't host:
    // no worker could resume it.
    return (await worker.run({
      workflow: wf as unknown as Workflow<unknown, unknown>,
      workflowId: params.workflowId,
      input: params.input,
      runSource: "agent",
    })) as AgentResult & { output?: TOutput };
  } finally {
    for (const stop of forwards) stop();
  }
}
