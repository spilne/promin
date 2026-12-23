import { z } from "zod";
import { tool, type AgentTool, type ToolExecuteContext } from "../tool.ts";
import type { CodingWorkspace } from "./coding-workspace.ts";

/** Several repositories in one conversation, each in a workspace of its own. */
export interface WorkspaceRepositories {
  /** What the model may open. */
  readonly names: ReadonlyArray<string>;
  /** The opened workspace of a repository. Called for every tool call, so keep what it returns. */
  readonly open: (name: string) => Promise<CodingWorkspace>;
}

export interface WorkspaceToolsConfig {
  /** One workspace, or several: then every tool takes the repository's name as `repo`. */
  readonly workspace: CodingWorkspace | WorkspaceRepositories;
  /**
   * Prefix that makes tool call ids unique within the workspace, for a
   * provider that numbers them anew in every turn. Must be the same when the
   * turn is replayed.
   */
  readonly callScope?: string;
}

/**
 * Shell and file tools on a `CodingWorkspace`. They are `idempotent`: the
 * workspace answers a repeated call from its record.
 */
export function createWorkspaceTools(config: WorkspaceToolsConfig): AgentTool[] {
  const { workspace, callScope } = config;
  const several = "names" in workspace ? workspace : undefined;
  /** `repo` was checked against `names` by the tool's schema. */
  const use = async (repo: unknown): Promise<CodingWorkspace> =>
    "names" in workspace ? workspace.open(String(repo)) : workspace;
  const target = several && {
    repo: z.enum(several.names as [string, ...string[]]).describe("Repository to work in"),
  };
  const call = (ctx: ToolExecuteContext | undefined) => {
    if (!ctx?.toolCallId) throw new Error("Workspace tools need the engine's toolCallId.");
    const callId = callScope ? `${callScope}:${ctx.toolCallId}` : ctx.toolCallId;
    return { callId, ...(ctx.signal && { signal: ctx.signal }) };
  };
  const path = z.string().min(1).describe("Path relative to the repository root");
  return [
    tool({
      name: "shell",
      description:
        "Run a POSIX shell command in the repository. Returns the exit code and the output; " +
        "long output is cut in the middle and the full log stays in a file. No network.",
      idempotent: true,
      parameters: z.object({
        ...target,
        command: z.string().min(1),
        timeoutSeconds: z.number().int().positive().optional(),
      }),
      execute: async ({ repo, command, timeoutSeconds }, ctx) =>
        (await use(repo)).shell({
          ...call(ctx),
          command,
          ...(timeoutSeconds && { timeoutMs: timeoutSeconds * 1000 }),
        }),
    }),
    tool({
      name: "sandbox",
      description:
        "Look after the sandbox the repository is in. It starts by itself when you first use it. " +
        "status: image, base commit, changed files, free disk and memory. " +
        "reset: throw away all changes. " +
        "restart: a fresh sandbox with your changes kept; ends every process and drops files git ignores.",
      idempotent: true,
      parameters: z.object({ ...target, action: z.enum(["status", "reset", "restart"]) }),
      execute: async ({ repo, action }, ctx) => {
        const chosen = await use(repo);
        if (action === "status") return chosen.status();
        if (action === "reset") return chosen.reset(call(ctx));
        await chosen.suspend();
        return `Fresh sandbox.\n${await chosen.status()}`;
      },
    }),
    tool({
      name: "read_file",
      description: "Read a text file of the repository, optionally only some of its lines.",
      idempotent: true,
      parameters: z.object({
        ...target,
        path,
        offset: z.number().int().positive().optional().describe("First line, counted from 1"),
        limit: z.number().int().positive().optional().describe("Number of lines"),
      }),
      execute: async ({ repo, path, offset = 1, limit }) => {
        const content = await (await use(repo)).readFile({ path });
        if (content === null) return `${path} does not exist.`;
        if (offset === 1 && limit === undefined) return content;
        const end = limit === undefined ? undefined : offset - 1 + limit;
        return content
          .split("\n")
          .slice(offset - 1, end)
          .join("\n");
      },
    }),
    tool({
      name: "write_file",
      description: "Create a file, or replace all of its content.",
      idempotent: true,
      parameters: z.object({ ...target, path, content: z.string() }),
      execute: async ({ repo, ...input }, ctx) =>
        (await use(repo)).writeFile({ ...call(ctx), ...input }),
    }),
    tool({
      name: "edit_file",
      description: "Replace text in a file. The old text must occur exactly once.",
      idempotent: true,
      parameters: z.object({
        ...target,
        path,
        oldText: z.string().min(1),
        newText: z.string(),
      }),
      execute: async ({ repo, ...input }, ctx) =>
        (await use(repo)).editFile({ ...call(ctx), ...input }),
    }),
  ] as AgentTool[];
}
