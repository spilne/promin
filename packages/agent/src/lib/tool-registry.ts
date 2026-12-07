import { relative } from "node:path";
import { SystemWallClock, type WallClock } from "@promin/workflow";
import {
  resolvePollIntervalMs,
  startModuleDirSync,
  type FileReconcileResult,
} from "./discovery/module-dir-sync.ts";
import type { AgentTool } from "./tool.ts";
import type { LLMToolDefinition } from "./llm-provider.ts";
import { agentToolJsonSchema } from "./tool-json-schema.ts";

export interface ToolRegistry {
  /** Returns a snapshot of the currently loaded tools, keyed by tool name. */
  getTools(): Record<string, AgentTool<any, any>>;
  close(): void;
}

export interface FileToolRegistryConfig {
  /** Directory to scan and watch for tool files. */
  dir: string;
  /**
   * Set to false to disable file watching after initial load. Default: true.
   * With `false` and no `pollIntervalMs`, the tools are loaded once and
   * never reloaded.
   */
  watch?: boolean;
  /**
   * How often, in ms, the directory is listed and reconciled with the loaded
   * tools: new files are loaded, files whose content changed are reloaded,
   * removed files are unloaded. This — not the file watcher — is what picks
   * up a tool written through another host on a shared network filesystem.
   * Default: `5_000` while `watch` is on. `0` or `false` disables polling.
   */
  pollIntervalMs?: number | false;
  /** Source of the poll timer. Default: `SystemWallClock`. Tests pass a `FakeWallClock`. */
  clock?: WallClock;
  /**
   * Scan subdirectories recursively for tool files.
   * Subdirectories act as categories — tool names stay flat (from t.name), only the
   * file path is nested. Default: true.
   */
  recursive?: boolean;
  onLoad?: (name: string, category?: string) => void;
  onUnload?: (name: string, category?: string) => void;
  onError?: (file: string, error: unknown) => void;
  /**
   * Called after every pass over the directory (the initial load, each
   * poll, each file-watcher event) with the files it loaded, unloaded and
   * left `pending` — read for the first time with this content, applied
   * once read again unchanged.
   */
  onReconcile?: (result: FileReconcileResult) => void;
}

const TOOL_EXTENSIONS = new Set([".ts", ".js"]);

/**
 * Builds LLMToolDefinition[] from a tool map, enriching the description
 * with usage guidance and examples when present.
 */
export function buildToolDefs(tools: Record<string, AgentTool<any, any>>): LLMToolDefinition[] {
  return Object.entries(tools).map(([key, t]) => ({
    name: key,
    description: enrichDescription(t),
    parameters: agentToolJsonSchema(t),
  }));
}

function enrichDescription(t: AgentTool<any, any>): string {
  let desc = t.description;
  if (t.usage) desc += `\n\nUsage: ${t.usage}`;
  if (t.examples?.length) {
    desc += "\n\nExamples:";
    for (const ex of t.examples) {
      desc += `\n- Input: ${JSON.stringify(ex.input)} → ${ex.output}`;
    }
  }
  return desc;
}

/**
 * Creates a ToolRegistry backed by a directory of tool files.
 *
 * Each file must export a default AgentTool. The tool's `name` field becomes
 * the registry key. The registry follows the directory — through a file
 * watcher and a poll (see `pollIntervalMs`), which share one reconcile path —
 * and the new tools are available on the next LLM call (next think step /
 * next turn) after they were loaded.
 *
 * Safe on a directory several hosts share: a file is imported only after its
 * content was read twice unchanged (never mid-write; the initial load reads
 * everything at once), imported once per content hash, and unloaded only
 * after two reads in a row found it gone. Dot files, `*.tmp` and `*~` files
 * are ignored, so an atomic writer's temp file is never loaded as a tool.
 *
 * Example tool file (tools/calculator.ts):
 *   import { tool } from "@promin/agent";
 *   import { z } from "zod";
 *   export default tool({
 *     name: "calculator",
 *     description: "...",
 *     parameters: z.object({ expression: z.string() }),
 *     execute: async ({ expression }) => String(eval(expression)),
 *   });
 */
export async function createFileToolRegistry(
  config: FileToolRegistryConfig,
): Promise<ToolRegistry> {
  const tools = new Map<string, AgentTool<any, any>>();
  const fileToName = new Map<string, string>();

  function categoryOf(filePath: string): string | undefined {
    const rel = relative(config.dir, filePath);
    const parts = rel.split("/");
    return parts.length > 1 ? parts[0] : undefined;
  }

  function loadModule(params: {
    readonly filePath: string;
    readonly module: Readonly<Record<string, unknown>>;
  }): void {
    const { filePath } = params;
    const t = params.module["default"] as AgentTool<any, any> | undefined;
    if (!t?.name || typeof t.execute !== "function") {
      config.onError?.(
        filePath,
        new Error("Tool file must export a default AgentTool with name and execute"),
      );
      return;
    }
    const prev = fileToName.get(filePath);
    if (prev && prev !== t.name) tools.delete(prev);
    tools.set(t.name, t);
    fileToName.set(filePath, t.name);
    config.onLoad?.(t.name, categoryOf(filePath));
  }

  function unloadFile(filePath: string): void {
    const name = fileToName.get(filePath);
    if (!name) return;
    tools.delete(name);
    fileToName.delete(filePath);
    config.onUnload?.(name, categoryOf(filePath));
  }

  // Resolves once every tool file in the directory is loaded.
  const sync = await startModuleDirSync({
    dir: config.dir,
    recursive: config.recursive !== false,
    extensions: TOOL_EXTENSIONS,
    watch: config.watch !== false,
    pollIntervalMs: resolvePollIntervalMs(config),
    clock: config.clock ?? SystemWallClock,
    onModule: loadModule,
    onRemoved: ({ filePath }) => unloadFile(filePath),
    onError: (file, error) => config.onError?.(file, error),
    ...(config.onReconcile !== undefined && { onReconcile: config.onReconcile }),
  });

  return {
    getTools(): Record<string, AgentTool<any, any>> {
      return Object.fromEntries(tools);
    },
    close() {
      sync.close();
      tools.clear();
      fileToName.clear();
    },
  };
}
