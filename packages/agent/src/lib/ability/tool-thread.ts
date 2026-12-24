import type { FileThread } from "../files/types.ts";
import type { ToolExecuteContext } from "../tool.ts";

/** The conversation a tool call belongs to; a run without a thread is one of its own. */
export function threadOf(ctx: ToolExecuteContext | undefined): FileThread {
  const threadId = ctx?.scope?.threadId ?? ctx?.turnId;
  if (threadId === undefined) throw new Error("This tool runs only in an agent's turn.");
  return { namespaceId: ctx?.scope?.namespaceId ?? "default", threadId };
}

/** The person on whose behalf the turn runs. */
export function startedBy(ctx: ToolExecuteContext | undefined): string | null {
  return ctx?.scope?.securityContext?.actor.id ?? null;
}

/** Unique for every tool call and the same when it is repeated after a crash. */
export function callKey(ctx: ToolExecuteContext | undefined): string {
  if (!ctx?.toolCallId || !ctx.turnId) throw new Error("This tool runs only in an agent's turn.");
  return `${ctx.turnId}:${ctx.toolCallId}`;
}
