// ---------------------------------------------------------------------------
// Tool search — keep a large tool set out of the prompt until it is needed.
//
// An agent with hundreds of tools pays for every definition on every model
// call, and picks worse the more it is shown. With `toolSearch`, only the
// `always` tools are offered up front. The rest are listed by name in the
// description of one engine tool, `_search_tools`; a search loads the
// matching tools, which the model can call from its next step on.
//
// This file is the pure part: ranking tools against a query and the texts
// the model reads. The engine (`agent-action.ts`) journals which tools each
// search loaded, so a replay offers the same set.
// ---------------------------------------------------------------------------

import type { LLMToolDefinition } from "./llm-provider.ts";
import type { AgentTool } from "./tool.ts";

export const SEARCH_TOOL_NAME = "_search_tools";

export const DEFAULT_TOOL_SEARCH_MAX_RESULTS = 5;

/** Characters of tool names listed in the search tool's description. */
const INDEX_BUDGET_CHARS = 4_000;

/** Characters of a tool's description shown in a search result. */
const RESULT_DESCRIPTION_CHARS = 200;

export interface ToolSearchConfig {
  /**
   * Tools offered on every step. Every other tool is deferred: listed by
   * name, loaded through `_search_tools`. Names that match no tool are
   * ignored.
   */
  readonly always: ReadonlyArray<string>;
  /** Most tools one search loads. Default 5. */
  readonly maxResults?: number;
}

/** Lower-case words of `text`: split on non-alphanumerics and camelCase. */
function wordsOf(text: string): string[] {
  return text
    .replace(/([a-z0-9])([A-Z])/g, "$1 $2")
    .toLowerCase()
    .split(/[^a-z0-9]+/)
    .filter((word) => word.length > 1);
}

/** Equal, or one is a prefix of the other (`job` / `jobs`, `exception` / `exceptions`). */
function matches(word: string, query: string): boolean {
  if (word === query) return true;
  if (word.length < 3 || query.length < 3) return false;
  return word.startsWith(query) || query.startsWith(word);
}

/**
 * The tools in `tools` that best match `query`, best first. A query word
 * found in a tool's name counts three times one found in its description
 * or usage; a query naming a tool exactly puts it first. Ties go to the
 * name's alphabetical order, so the result is the same on every run.
 */
export function searchTools(params: {
  readonly query: string;
  readonly tools: Readonly<Record<string, AgentTool<any, any>>>;
  readonly maxResults?: number;
}): string[] {
  const limit = Math.max(1, params.maxResults ?? DEFAULT_TOOL_SEARCH_MAX_RESULTS);
  const queryWords = [...new Set(wordsOf(params.query))];
  const exact = params.query.trim().toLowerCase();
  const scored = Object.entries(params.tools).flatMap(([name, tool]) => {
    const nameWords = wordsOf(name);
    const textWords = new Set(wordsOf(`${tool.description} ${tool.usage ?? ""}`));
    let score = name.toLowerCase() === exact ? 100 : 0;
    for (const query of queryWords) {
      if (nameWords.some((word) => matches(word, query))) score += 3;
      else if ([...textWords].some((word) => matches(word, query))) score += 1;
    }
    return score > 0 ? [{ name, score }] : [];
  });
  return scored
    .sort((a, b) => b.score - a.score || a.name.localeCompare(b.name))
    .slice(0, limit)
    .map((entry) => entry.name);
}

/** The `_search_tools` definition, listing the deferred tools not yet loaded by name. */
export function searchToolDefinition(params: {
  readonly unloaded: ReadonlyArray<string>;
}): LLMToolDefinition {
  const names = [...params.unloaded].sort((a, b) => a.localeCompare(b));
  const listed: string[] = [];
  let used = 0;
  for (const name of names) {
    if (used + name.length + 2 > INDEX_BUDGET_CHARS) break;
    listed.push(name);
    used += name.length + 2;
  }
  const more = names.length - listed.length;
  const index =
    names.length === 0
      ? "Every tool is loaded already."
      : `Tools not loaded yet: ${listed.join(", ")}${more > 0 ? `, and ${more} more` : ""}.`;
  return {
    name: SEARCH_TOOL_NAME,
    description:
      "Find and load more tools. You can only call a tool after it is loaded. " +
      "Describe what you need in a few words, or give a tool's name; the matching " +
      `tools are loaded and you can call them from your next step. ${index}`,
    parameters: {
      type: "object",
      properties: {
        query: { type: "string", description: "What the tool should do, or a tool name." },
      },
      required: ["query"],
      additionalProperties: false,
    },
  };
}

/** What the model reads after a search. */
export function searchResultContent(params: {
  readonly query: string;
  readonly found: ReadonlyArray<string>;
  readonly tools: Readonly<Record<string, AgentTool<any, any>>>;
}): string {
  const { query, found, tools } = params;
  if (found.length === 0) {
    return `No tools match "${query}". Try other words, or a name from the list in this tool's description.`;
  }
  const lines = found.map((name) => {
    const description = tools[name]?.description ?? "";
    const short =
      description.length > RESULT_DESCRIPTION_CHARS
        ? `${description.slice(0, RESULT_DESCRIPTION_CHARS)}…`
        : description;
    return `- ${name}: ${short}`;
  });
  return `Loaded ${found.length} tool${found.length === 1 ? "" : "s"}; call them from your next step:\n${lines.join("\n")}`;
}

/** The query of a `_search_tools` call, or why its input is unusable. */
export function parseSearchInput(input: unknown): { query: string } | { error: string } {
  const query =
    typeof input === "object" && input !== null ? (input as { query?: unknown }).query : undefined;
  return typeof query === "string" && query.trim() !== ""
    ? { query: query.trim() }
    : { error: 'Invalid input: pass { "query": "<what you need>" }.' };
}
