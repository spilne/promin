// ---------------------------------------------------------------------------
// runAgentTask — execute an agentAction on a ZoryaWorker with streaming
// wired automatically.
//
// The "AgentWorker" pattern: a worker hosts an agent task, the agent's
// SessionEventBus is registered on `worker.streams[workflowId]` for legacy
// servers and local observers. New servers negotiate protocol v1 and the
// agent engine persists fenced event batches that any replica can replay.
//
// Implemented as a free function rather than a new class because:
//   - The wiring is three lines (bus + register + run + cleanup).
//   - Callers usually have one ZoryaWorker, and adding a wrapper class
//     forces them to construct two parallel objects.
//   - Future fancier agent-side features (auto-discovery, batch
//     dispatch) can compose on top without disturbing the helper.
//
// The task runs through `worker.run`: it holds one of the worker's slots,
// `stop` waits for it, and the worker must host the agent's workflow (list
// `agentAction(config)` in its `workflows`) so that after a crash or an
// approval suspension Zorya can queue the run for a worker that resumes it.
//
// Usage:
//
//   const research = { name: "research", llm, tools: { search, readUrl }, systemPrompt: "..." };
//   const worker = new ZoryaWorker({ client, workflows: [agentAction(research)] });
//   const result = await runAgentTask(worker, research, {
//     workflowId: "research-1",
//     input: { task: "Summarize the latest paper on X" },
//   });
//
// While `result` resolves, any dashboard tab open on
// `/api/runs/research-1/agent-stream` receives the agent's events live.
// ---------------------------------------------------------------------------

import { agentAction, SessionEventBus } from "@promin/agent";
import type { AgentActionConfig, AgentInput, AgentResult } from "@promin/agent";
import type { Workflow } from "@promin/workflow";
import type { ZoryaWorker } from "./worker.ts";

export interface RunAgentTaskParams {
  /** Stable workflow id for the agent run. Doubles as the SSE stream key. */
  workflowId: string;
  /** Task + optional message history fed into agentAction. */
  input: AgentInput;
  /**
   * Bring-your-own bus when the caller wants additional in-process
   * subscribers (e.g. a CLI logger). The helper still registers it on
   * `worker.streams` so the dashboard sees the same events.
   */
  bus?: SessionEventBus;
}

/**
 * Run an agent task on a worker with end-to-end streaming wired.
 *
 * Pairs the agent's SessionEventBus with `worker.streams[workflowId]` for
 * local/legacy observers and negotiates a fenced durable event stream for
 * current servers. On completion (success or failure) the local registration
 * is removed; durable viewers close when the stored run reaches a terminal
 * state.
 *
 * Storage I/O routes through the worker's runner (which is bound to the
 * ZoryaClient's `RemoteWorkflowStorage`), so journaled activities + run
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
  const bus = params.bus ?? new SessionEventBus();
  // The two `agentAction` overloads disambiguate on outputSchema's
  // presence; spreading `config` makes TS pick neither. Cast to the
  // implementation signature — runtime behavior is identical.
  // biome-ignore lint/suspicious/noExplicitAny: see comment above
  const wf = (agentAction as (cfg: AgentActionConfig<any>) => ReturnType<typeof agentAction>)({
    ...config,
    bus,
  });
  // Register before the run so the dashboard catches turn.start. The
  // subscribe shape `(observer) => unsubscribe` matches the contract the
  // worker's control-socket command handler expects — it'll fan every
  // emitted event out as a WS frame on the active streamId.
  const unregister = worker.registerStream(params.workflowId, (observer) =>
    bus.subscribe(observer),
  );
  try {
    // `worker.run` refuses a task whose workflow the worker doesn't host:
    // no worker could resume it.
    const result = (await worker.run({
      workflow: wf as unknown as Workflow<unknown, unknown>,
      workflowId: params.workflowId,
      input: params.input,
      runSource: "agent",
    })) as AgentResult & { output?: TOutput };
    return result;
  } finally {
    unregister();
    // The durable path is written from inside agentAction under the run
    // lock's fence. This local registration remains for older servers and
    // same-process observers.
  }
}
