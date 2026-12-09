// ---------------------------------------------------------------------------
// liveScored — decorate an Agent so it scores its own production runs.
//
// An explicit delegating wrapper (not a Proxy). Only `invoke` / `stream` and
// thread `send` / `stream` get the scoring hook; the rest pass through and
// `withScope` re-wraps (sharing the concurrency budget). Every run is handed
// to one `LiveScorer` (`createLiveScorer`), which samples it, scores it
// off-thread and pushes a `LiveScore` to the sink — the response is never
// blocked and a scoring fault never reaches the run.
// ---------------------------------------------------------------------------

import type {
  Agent,
  AgentInvokeOpts,
  AgentRunOutput,
  AgentScope,
  AgentThread,
} from "@promin/agent";
import { SystemWallClock } from "@promin/workflow";
import { createLiveScorer, type LiveScorer } from "./live-scorer.ts";
import type { LiveScoringConfig } from "./types.ts";

export interface LiveScoredParams<Input, Output> extends LiveScoringConfig {
  readonly agent: Agent<Input, Output>;
}

/**
 * Wrap an `Agent` so every sampled run is scored off-thread. Sampling is
 * deterministic on the run id (`opts.runId`). Throws `RangeError` for a
 * sampling rate outside 0..1 or a non-positive `maxConcurrent`.
 */
export function liveScored<Input, Output>(
  params: LiveScoredParams<Input, Output>,
): Agent<Input, Output> {
  const { agent, ...config } = params;
  return wrapAgent({ agent, config, scorer: createLiveScorer(config), scope: {} });
}

function wrapAgent<Input, Output>(params: {
  readonly agent: Agent<Input, Output>;
  readonly config: LiveScoringConfig;
  readonly scorer: LiveScorer;
  readonly scope: AgentScope;
}): Agent<Input, Output> {
  const { agent, config, scorer, scope } = params;
  const clock = config.clock ?? SystemWallClock;

  const observe = (observed: {
    run: AgentRunOutput<Output>;
    startedAt: number;
    input: Input;
    opts: AgentInvokeOpts | undefined;
    threadId?: string;
    resourceId?: string | null;
  }): void => {
    const { opts } = observed;
    const namespaceId = opts?.namespaceId ?? scope.namespaceId;
    const resourceId = opts?.resourceId ?? observed.resourceId ?? scope.resourceId;
    scorer.observe({
      run: observed.run,
      input: observed.input,
      startedAt: observed.startedAt,
      context: {
        ...(opts?.runId !== undefined && { runId: opts.runId }),
        ...(namespaceId !== undefined && { namespaceId }),
        ...(resourceId !== undefined && resourceId !== null && { resourceId }),
        ...(observed.threadId !== undefined && { threadId: observed.threadId }),
      },
    });
  };

  const wrapThread = (inner: AgentThread<Input, Output>): AgentThread<Input, Output> => {
    const thread: AgentThread<Input, Output> = {
      id: inner.id,
      resourceId: inner.resourceId,
      isNew: inner.isNew,
      async send(input, opts) {
        const startedAt = clock.currentTimeMs();
        const run = await inner.send(input, opts);
        observe({ run, startedAt, input, opts, threadId: inner.id, resourceId: inner.resourceId });
        return run;
      },
      stream(input, opts) {
        const startedAt = clock.currentTimeMs();
        const run = inner.stream(input, opts);
        observe({ run, startedAt, input, opts, threadId: inner.id, resourceId: inner.resourceId });
        return run;
      },
      messages: (range) => inner.messages(range),
      workingMemory: () => inner.workingMemory(),
      setWorkingMemory: (markdown) => inner.setWorkingMemory(markdown),
      metadata: () => inner.metadata(),
      setMetadata: (metadata) => inner.setMetadata(metadata),
      title: () => inner.title(),
      setTitle: (title) => inner.setTitle(title),
      setArchived: (archivedAt) => inner.setArchived(archivedAt),
      delete: () => inner.delete(),
    };
    if (inner.resume !== undefined) {
      const innerResume = inner.resume.bind(inner);
      thread.resume = (callId, decision, opts) => innerResume(callId, decision, opts);
    }
    if (inner.resumeStream !== undefined) {
      const innerResumeStream = inner.resumeStream.bind(inner);
      thread.resumeStream = (callId, decision, opts) => innerResumeStream(callId, decision, opts);
    }
    return thread;
  };

  return {
    async invoke(input, opts) {
      const startedAt = clock.currentTimeMs();
      const run = await agent.invoke(input, opts);
      observe({ run, startedAt, input, opts });
      return run;
    },
    stream(input, opts) {
      const startedAt = clock.currentTimeMs();
      const run = agent.stream(input, opts);
      observe({ run, startedAt, input, opts });
      return run;
    },
    async thread(threadId, opts) {
      return wrapThread(await agent.thread(threadId, opts));
    },
    listThreads: (listParams) => agent.listThreads(listParams),
    compactThread: (threadId, opts) => agent.compactThread(threadId, opts),
    distillThread: (threadId, opts) => agent.distillThread(threadId, opts),
    withScope: (next) =>
      wrapAgent({ ...params, agent: agent.withScope(next), scope: { ...scope, ...next } }),
  };
}
