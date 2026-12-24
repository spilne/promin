import { z } from "zod";
import { tool, type AgentTool, type ToolExecuteContext } from "../tool.ts";
import type { Workspace } from "./workspace.ts";

/** Several workspaces in one conversation: repositories, or folders for data and media. */
export interface WorkspaceSet {
  /** What the model may open. */
  readonly names: ReadonlyArray<string>;
  /**
   * The workspace of that name in the conversation of `ctx`. Called for
   * every tool call, so keep what it returns.
   */
  readonly open: (name: string, ctx: ToolExecuteContext) => Promise<Workspace>;
}

export interface WorkspaceToolsConfig {
  /** One workspace, or several: then every tool takes the name as `workspace`. */
  readonly workspace: Workspace | WorkspaceSet;
  /**
   * Prefix that makes tool call ids unique within the workspace, for a
   * provider that numbers them anew in every turn. Must be the same when the
   * turn is replayed.
   */
  readonly callScope?: string;
  /** Adds tools that copy files of the conversation (`Workspace`'s `files`) in and out. */
  readonly fileTools?: boolean;
}

/**
 * Shell and file tools on a `Workspace`. They are `idempotent`: the
 * workspace answers a repeated call from its record.
 */
export function createWorkspaceTools(config: WorkspaceToolsConfig): AgentTool[] {
  const { workspace, callScope } = config;
  const several = "names" in workspace ? workspace : undefined;
  /** `name` was checked against `names` by the tool's schema. */
  const use = async (name: unknown, ctx: ToolExecuteContext | undefined): Promise<Workspace> =>
    "names" in workspace ? workspace.open(String(name), ctx ?? {}) : workspace;
  const target = several && {
    workspace: z.enum(several.names as [string, ...string[]]).describe("Workspace to work in"),
  };
  const call = (ctx: ToolExecuteContext | undefined) => {
    if (!ctx?.toolCallId) throw new Error("Workspace tools need the engine's toolCallId.");
    const callId = callScope ? `${callScope}:${ctx.toolCallId}` : ctx.toolCallId;
    return { callId, ...(ctx.signal && { signal: ctx.signal }) };
  };
  const path = z.string().min(1).describe("Path relative to the workspace's root");
  const fetchFile = tool({
    name: "fetch_file",
    description: "Copy a file of the conversation (see list_files) into the workspace.",
    idempotent: true,
    parameters: z.object({
      ...target,
      name: z.string().min(1).describe("Name of the file in the conversation"),
      path: path.optional().describe("Where to put it. Default: its name, in the root"),
    }),
    execute: async ({ workspace: from, name, path = name }, ctx) =>
      (await use(from, ctx)).importFile({ ...call(ctx), name, path }),
  });
  const saveFile = tool({
    name: "save_file",
    description:
      "Save a file of the workspace as a file of the conversation, so that it stays and people " +
      "and other workspaces can use it. Replaces a file with the same name.",
    idempotent: true,
    parameters: z.object({
      ...target,
      path,
      name: z.string().min(1).optional().describe("Default: the last part of the path"),
    }),
    execute: async ({ workspace: from, path, name = path }, ctx) =>
      (await use(from, ctx)).exportFile({ ...call(ctx), path, name }),
  });
  return [
    tool({
      name: "shell",
      description:
        "Run a POSIX shell command in the workspace. Returns the exit code and the output; " +
        "long output is cut in the middle and the full log stays in a file. No network.",
      idempotent: true,
      parameters: z.object({
        ...target,
        command: z.string().min(1),
        timeoutSeconds: z.number().int().positive().optional(),
      }),
      execute: async ({ workspace: name, command, timeoutSeconds }, ctx) =>
        (await use(name, ctx)).shell({
          ...call(ctx),
          command,
          ...(timeoutSeconds && { timeoutMs: timeoutSeconds * 1000 }),
        }),
    }),
    tool({
      name: "sandbox",
      description:
        "Look after the sandbox the workspace is in. It starts by itself when you first use it. " +
        "status: image, changed files, free disk and memory. " +
        "reset: throw away all changes. " +
        "restart: a fresh sandbox with your changes kept; ends every process and drops files git ignores and large files you did not save.",
      idempotent: true,
      parameters: z.object({ ...target, action: z.enum(["status", "reset", "restart"]) }),
      execute: async ({ workspace: name, action }, ctx) => {
        const chosen = await use(name, ctx);
        if (action === "status") return chosen.status();
        if (action === "reset") return chosen.reset(call(ctx));
        await chosen.suspend();
        return `Fresh sandbox.\n${await chosen.status()}`;
      },
    }),
    tool({
      name: "read_file",
      description: "Read a text file of the workspace, optionally only some of its lines.",
      idempotent: true,
      parameters: z.object({
        ...target,
        path,
        offset: z.number().int().positive().optional().describe("First line, counted from 1"),
        limit: z.number().int().positive().optional().describe("Number of lines"),
      }),
      execute: async ({ workspace: name, path, offset = 1, limit }, ctx) => {
        const content = await (await use(name, ctx)).readFile({ path });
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
      execute: async ({ workspace: name, ...input }, ctx) =>
        (await use(name, ctx)).writeFile({ ...call(ctx), ...input }),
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
      execute: async ({ workspace: name, ...input }, ctx) =>
        (await use(name, ctx)).editFile({ ...call(ctx), ...input }),
    }),
    ...(config.fileTools ? [fetchFile, saveFile] : []),
  ] as AgentTool[];
}
