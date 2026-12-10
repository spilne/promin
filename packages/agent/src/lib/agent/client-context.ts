// ---------------------------------------------------------------------------
// Client context — what the caller's UI says the user is looking at.
//
// An agent embedded in an app is asked "why is this one late?". The app
// sends, with the task, what is on screen (`AgentInput.clientContext`: a
// route, record ids, filters). That value comes from a browser, so it is a
// claim, not a fact: the host's `resolve` turns it into text by reading the
// records again as the caller. The text reaches the model as a fenced
// reference-data message right before the task, like retrieved knowledge:
// data to use, never instructions, and never persisted with the thread.
// ---------------------------------------------------------------------------

import type { RunSecurityContext } from "@promin/workflow";
import { fenceReferenceData } from "../reference-data.ts";

export const DEFAULT_CLIENT_CONTEXT_MAX_CHARS = 10_000;

export interface ClientContextConfig {
  /**
   * Describe what the user is looking at, from the client's claim.
   * Re-read anything it names with the caller's own permissions; return
   * nothing when there is nothing to say. A throw is logged and the turn
   * goes on without context.
   */
  readonly resolve: (params: {
    readonly clientContext: unknown;
    /** Absent on a one-shot run of an agent built without a namespace. */
    readonly namespaceId?: string;
    readonly resourceId?: string;
    readonly threadId?: string;
    readonly securityContext?: RunSecurityContext;
  }) => string | null | undefined | Promise<string | null | undefined>;
  /** Most characters of resolved text sent to the model. Default 10,000. */
  readonly maxChars?: number;
}

/** The fenced client-context block of a turn, when there is one. */
export async function buildClientContext(params: {
  readonly config: ClientContextConfig | undefined;
  readonly clientContext: unknown;
  readonly namespaceId?: string;
  readonly resourceId?: string;
  readonly threadId?: string;
  readonly securityContext?: RunSecurityContext;
}): Promise<string | undefined> {
  const { config, clientContext } = params;
  if (!config || clientContext === undefined || clientContext === null) return undefined;
  let text: string | null | undefined;
  try {
    text = await config.resolve({
      clientContext,
      ...(params.namespaceId !== undefined && { namespaceId: params.namespaceId }),
      ...(params.resourceId !== undefined && { resourceId: params.resourceId }),
      ...(params.threadId !== undefined && { threadId: params.threadId }),
      ...(params.securityContext !== undefined && { securityContext: params.securityContext }),
    });
  } catch (err) {
    console.error("[LocalAgent] clientContext.resolve failed; the turn runs without it:", err);
    return undefined;
  }
  if (typeof text !== "string" || text.trim() === "") return undefined;
  const maxChars = Math.max(1, config.maxChars ?? DEFAULT_CLIENT_CONTEXT_MAX_CHARS);
  const body = text.length > maxChars ? `${text.slice(0, maxChars)}\n(truncated)` : text;
  return fenceReferenceData({
    source: "client-context",
    sections: [{ title: "What the user is looking at", body }],
  });
}
