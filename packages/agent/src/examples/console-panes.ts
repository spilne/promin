import type { Fact, MemoryStore, ThreadKey } from "../lib/memory/types.ts";
import type { Message } from "../lib/message.ts";
import { describeContent } from "../lib/content-text.ts";
import type { CommandDef, TreeNode } from "../terminal.ts";
import type { InMemoryWorkflowStorage, WorkflowRunner } from "@promin/workflow";
import type { InMemoryScheduler } from "@promin/workflow/scheduler";

export type { CommandDef };

export function buildHelp(
  commands: CommandDef[],
  tools: Record<string, { description: string }>,
): string[] {
  const CMD_COL = 26;
  const TOOL_COL = 24;
  const lines: string[] = [];

  for (const c of commands) {
    const label = c.args ? `${c.cmd} ${c.args}` : c.cmd;
    const d = typeof c.desc === "function" ? c.desc() : c.desc;
    lines.push(`  ${label.padEnd(CMD_COL)}— ${d}`);
  }
  lines.push(`  ${"exit".padEnd(CMD_COL)}— quit`);

  const toolEntries = Object.entries(tools);
  if (toolEntries.length > 0) {
    lines.push(
      "",
      `  ${":<tool> [json]".padEnd(CMD_COL)}— call tool directly (: to autocomplete)`,
      "",
    );
    for (const [name, def] of toolEntries) {
      const desc = def.description.split("\n")[0] ?? "";
      lines.push(`  :${name.padEnd(TOOL_COL)} ${desc}`);
    }
  }

  lines.push(
    "",
    "  Multi-line input: end a line with \\ to continue on the next line.",
    "  Ctrl+C during a turn: interrupt (background run continues).",
    "  Ctrl+C at prompt: exit.",
    "  Approval prompt: answer 'always' to enable auto-approve for the session.",
  );

  return lines;
}

export const WORKFLOW_ICON: Record<string, string> = {
  completed: "✓",
  failed: "✗",
  running: "◎",
  pending: "○",
  sleeping: "⏸",
  waiting_for_signal: "⏳",
};

export function buildHistory(msgs: ReadonlyArray<Message>): string[] {
  if (!msgs.length) return ["(no history yet)"];
  const lines: string[] = [];
  for (const m of msgs) {
    if (m.role === "system") {
      lines.push("", "\x1b[2m[system]\x1b[0m", m.content ?? "");
    } else if (m.role === "user") {
      lines.push("", "\x1b[2m[user]\x1b[0m", describeContent(m.content));
    } else if (m.role === "assistant") {
      if (m.content) lines.push("", "\x1b[2m[assistant]\x1b[0m", m.content);
      for (const tc of m.toolCalls ?? [])
        lines.push("", `\x1b[2m[tool: ${tc.name}]\x1b[0m`, JSON.stringify(tc.input));
    } else if (m.role === "tool") {
      lines.push("", `\x1b[2m[result: ${m.toolCallId?.slice(0, 8)}]\x1b[0m`, m.content ?? "");
    }
  }
  lines.push("", `\x1b[2m${msgs.length} messages\x1b[0m`);
  return lines;
}

interface LifecycleMachine {
  getState(id: string): Promise<{ current: string; context: unknown } | null>;
  getHistory(params: {
    id: string;
  }): Promise<Array<{ from: string; event: string; to: string; createdAt: Date }>>;
}

export async function buildAgentState(
  machine: LifecycleMachine,
  sessionId: string,
): Promise<string[]> {
  const st = await machine.getState(sessionId);
  const transitions = await machine.getHistory({ id: sessionId });
  if (!st) return ["(no state yet)"];
  const lines: string[] = [
    `state: \x1b[1m${st.current}\x1b[0m   context: ${JSON.stringify(st.context)}`,
    "",
  ];
  for (const t of transitions)
    lines.push(
      `  ${t.from} \x1b[2m──[\x1b[0m${t.event}\x1b[2m]──▶\x1b[0m ${t.to}   \x1b[2m${t.createdAt.toLocaleTimeString()}\x1b[0m`,
    );
  if (!transitions.length) lines.push("  (no transitions yet)");
  return lines;
}

export async function buildStepsTree(
  storage: InMemoryWorkflowStorage,
  runner: WorkflowRunner,
  workflowName: string,
): Promise<TreeNode[]> {
  const runs = await storage.listWorkflows({ name: workflowName });
  return Promise.all(
    runs.map(async (run): Promise<TreeNode> => {
      const info = await runner.getStatus({
        workflowId: run.workflowId,
        includeStepResults: false,
      });
      if (!info) return { label: `? ${run.workflowId}`, children: [], expanded: false };

      const stepNodes = await Promise.all(
        Object.entries(info.steps).map(async ([name, step]): Promise<TreeNode> => {
          const entries = await storage.loadJournal({ workflowId: run.workflowId, stepName: name });
          const entryNodes: TreeNode[] = entries.map((entry): TreeNode => {
            const icon =
              entry.exit?.tag === "Success" ? "✓" : entry.exit?.tag === "Failure" ? "✗" : "○";
            const lbl =
              entry.stepType === "signal" ? `signal: ${entry.activityName}` : entry.activityName;
            const raw = entry.exit?.tag === "Success" ? JSON.stringify(entry.exit.value) : null;

            const children: TreeNode[] = [];
            if (raw) {
              try {
                const lines = JSON.stringify(JSON.parse(raw), null, 2).split("\n");
                children.push(
                  ...lines.map((l): TreeNode => ({ label: l, children: [], expanded: false })),
                );
              } catch {
                children.push({ label: raw, children: [], expanded: false });
              }
            } else if (entry.exit?.tag === "Failure") {
              children.push({ label: entry.exit.error, children: [], expanded: false });
            }

            const preview = raw
              ? `  →  ${raw.length > 60 ? `${raw.slice(0, 60)}…` : raw}`
              : entry.exit?.tag === "Failure"
                ? `  ✗  ${entry.exit.error.slice(0, 60)}`
                : "";
            return { label: `${icon} ${lbl}\x1b[2m${preview}\x1b[0m`, children, expanded: false };
          });
          return {
            label: `${WORKFLOW_ICON[step.status] ?? "?"} ${name}`,
            children: entryNodes,
            expanded: false,
          };
        }),
      );

      return {
        label: `${WORKFLOW_ICON[info.state] ?? "?"} ${run.workflowId}  \x1b[2m(${info.state})\x1b[0m`,
        children: stepNodes,
        expanded: true,
      };
    }),
  );
}

/** Resource + thread facts for `key`, newest first, optionally filtered by a substring. */
export async function buildMemories(params: {
  store: MemoryStore;
  key: ThreadKey;
  query?: string;
}): Promise<string[]> {
  const { store, key, query } = params;
  const resourceFacts = key.resourceId
    ? await store.listResourceFacts({ namespaceId: key.namespaceId, resourceId: key.resourceId })
    : [];
  const threadFacts = await store.listThreadFacts(key);
  const needle = query?.toLowerCase();
  const facts: Fact[] = [...resourceFacts, ...threadFacts]
    .filter((f) => !needle || f.text.toLowerCase().includes(needle))
    .sort((a, b) => b.createdAt - a.createdAt)
    .slice(0, 50);
  if (!facts.length) return [query ? `(no memories matching "${query}")` : "(no memories yet)"];
  return facts.map(
    (f) =>
      `  \x1b[2m[${new Date(f.createdAt).toLocaleTimeString()}] ${f.id.slice(0, 8)}\x1b[0m  ${f.text}`,
  );
}

export async function buildSchedules(scheduler: InMemoryScheduler): Promise<string[]> {
  const schedules = await scheduler.list();
  if (!schedules.length) return ["(no active schedules)"];
  const lines = schedules.map((s) => {
    const trigger = s.cron ?? (s.intervalMs ? `every ${s.intervalMs}ms` : "unknown");
    const status = s.enabled === false ? " \x1b[2m[paused]\x1b[0m" : "";
    const task = s.metadata?.task ?? "(no task)";
    return `  \x1b[1m${s.id}\x1b[0m${status}  ${trigger}  →  "${task}"`;
  });
  lines.push("", "\x1b[2m/cancel-schedule <id>   /pause-schedule <id>\x1b[0m");
  return lines;
}

export function buildEventLog(
  events: Array<{ type: string; ts: number; [key: string]: unknown }>,
  limit?: number,
): string[] {
  if (events.length === 0) return [];
  const slice = limit ? events.slice(-limit) : [...events];
  return slice.reverse().map((e) => {
    const t = new Date(e.ts).toLocaleTimeString();
    const rest = { ...e } as Record<string, unknown>;
    delete rest.type;
    delete rest.ts;
    const detail = Object.entries(rest)
      .map(([k, v]) => {
        if (k === "task" || k === "answer") {
          const s = String(v);
          return `${k}=${s.length > 60 ? `${s.slice(0, 57)}…` : s}`;
        }
        if (k === "input" && typeof v === "object" && v !== null)
          return `input=${JSON.stringify(v).slice(0, 40)}`;
        return `${k}=${JSON.stringify(v)}`;
      })
      .join("  ");
    return `  [${t}] ${e.type}  ${detail}`;
  });
}
