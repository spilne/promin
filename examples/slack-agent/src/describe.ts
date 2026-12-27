import type { ApprovalRequest, ToolCall } from "@promin/agent";

/** One line per tool call for the thread. Never file contents or whole commands. */
export function describeCall({ name, input: raw }: Pick<ToolCall, "name" | "input">): string {
  const input = (raw ?? {}) as Record<string, unknown>;
  const text = (key: string) => (typeof input[key] === "string" ? input[key] : undefined);
  const place = text("workspace") ? ` in ${text("workspace")}` : "";
  switch (name) {
    case "shell": {
      // Just the program: arguments may hold anything.
      const program = /^\s*(?:cd\s+\S+\s*&&\s*)?([\w./-]+)/.exec(text("command") ?? "")?.[1];
      const isScript = !program || /^(for|while|until|if|case|set|export)$/.test(program);
      return `Running ${isScript ? "a script" : program}${place}`;
    }
    case "run_in_background":
      return `Starting "${text("title")}"${place}`;
    case "read_file":
      return `Reading ${text("path")}${place}`;
    case "write_file":
    case "edit_file":
      return `Editing ${text("path")}${place}`;
    case "fetch_file":
      return `Copying ${text("name")}${place}`;
    case "save_file":
      return `Saving ${text("path")}`;
    case "view_file":
      return `Looking at ${text("name")}`;
    case "post_file":
      return `Posting ${text("name")}`;
    case "sandbox":
      return `Sandbox ${text("action")}${place}`;
    case "open_pull_request":
      return `Opening a pull request${place}`;
    case "find_models":
      return "Looking for a model";
    case "run_model":
      return `Running ${text("model")}: ${text("title")}`;
    case "search_lessons":
      return "Searching what it was taught";
    case "remember":
      return "Saving a lesson";
    case "loadSkill":
      return `Reading the skill ${text("id")}`;
    default:
      return name.replace("__", ": ").replaceAll("_", " ");
  }
}

/** The question for an approval; `undefined` shows the tool and its whole input. */
export function questionFor({ toolName, input }: ApprovalRequest): string | undefined {
  if (toolName !== "remember") return undefined;
  const { lesson } = input as { lesson: string };
  return `**May I remember this for the whole team?**\n\n> ${lesson.replaceAll("\n", "\n> ")}`;
}
