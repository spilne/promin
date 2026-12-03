import { EMPTY_USAGE } from "../../budget/budget.ts";
import { formatToolError } from "../../agent-shared.ts";
import { isChildControlFlow } from "../../delegation/run-delegated-call.ts";
import { buildDagWorkflow, MAX_DAG_DEPTH, type DurableDagOutput } from "../durable-executor.ts";
import type { SubDagNode } from "../types.ts";
import { childRunId, childRunsExhausted, type RunAttempt } from "./env.ts";

type SubDagRoute =
  | {
      readonly ok: true;
      readonly depth: number;
      readonly ancestors: ReadonlyArray<string>;
    }
  | { readonly ok: false; readonly error: string };

/** Run one sub-DAG node attempt as a child of the current DAG run. */
export const runSubDagAttempt: RunAttempt<SubDagNode> = function* (env, params) {
  const { node, key } = params;
  const routed = yield* env.ctx.activity(
    `${key}-route`,
    async (): Promise<SubDagRoute> => {
      const depth = (env.input.parent?.depth ?? 0) + 1;
      if (depth > MAX_DAG_DEPTH) {
        return {
          ok: false,
          error: `dag_too_deep: DAG "${node.dagId}" would start at depth ${depth}`,
        };
      }
      const ancestors = [...(env.input.parent?.ancestors ?? []), env.input.dagId];
      if (node.dagId === env.input.dagId || ancestors.includes(node.dagId)) {
        return {
          ok: false,
          error: `dag_cycle: DAG "${node.dagId}" is already in the ancestor chain`,
        };
      }
      const found = await env.config.registry.get({ id: node.dagId, version: node.version });
      if (!found) {
        return {
          ok: false,
          error: `dag_not_found: DAG "${node.dagId}" version ${node.version}`,
        };
      }
      if (!found.enabled) {
        return { ok: false, error: `dag_disabled: DAG "${node.dagId}" is disabled` };
      }
      return { ok: true, depth, ancestors };
    },
    { idempotent: true },
  );
  if (!routed.ok) {
    return { ok: false, error: routed.error, retryable: false, spend: EMPTY_USAGE, childRuns: 0 };
  }
  const claim = params.claimChildRun ? yield* params.claimChildRun() : { allowed: true, grant: 0 };
  if (!claim.allowed) {
    return {
      ok: false,
      error: childRunsExhausted(),
      retryable: false,
      spend: EMPTY_USAGE,
      childRuns: 0,
    };
  }

  const workflowId = childRunId({ runId: env.ctx.workflowId, key });
  env.openChildren.add(workflowId);
  let result: DurableDagOutput;
  try {
    result = yield* env.ctx.child<DurableDagOutput>(
      buildDagWorkflow(env.config, { signal: params.signal }),
      {
        workflowId,
        input: {
          dagId: node.dagId,
          version: node.version,
          initialInput: params.nodeInput,
          scope: env.input.scope,
          ...(params.budget && { budget: params.budget }),
          parent: {
            depth: routed.depth,
            ancestors: routed.ancestors,
            childRunsAllowed: claim.grant,
          },
        },
        ...(params.wakeBy && { wakeBy: params.wakeBy }),
      },
    );
  } catch (error) {
    // A parked child stays open: the run cancels it if it ends without it.
    if (isChildControlFlow(error)) throw error;
    env.openChildren.delete(workflowId);
    return {
      ok: false,
      error: formatToolError(error),
      retryable: true,
      spendUnknown: true,
      spend: EMPTY_USAGE,
      childRuns: 0,
    };
  }
  env.openChildren.delete(workflowId);

  if (!result.ok) {
    return {
      ok: false,
      error: `sub_dag_failed: ${JSON.stringify(result.errors)}`,
      retryable: false,
      ...(params.signal.aborted && { cancelled: true }),
      spend: result.spend,
      childRuns: result.childRuns,
    };
  }
  return {
    ok: true,
    output: result.outputs,
    spend: result.spend,
    childRuns: result.childRuns,
  };
};
