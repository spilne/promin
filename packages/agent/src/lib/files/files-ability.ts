import { z } from "zod";
import type { AgentAbility } from "../ability/ability.ts";
import { threadOf } from "../ability/tool-thread.ts";
import { tool } from "../tool.ts";
import { formatBytes, type AgentFiles } from "./agent-files.ts";

/** Shows the model which files the conversation has. Other abilities move them. */
export function createFilesAbility(params: { readonly files: AgentFiles }): AgentAbility {
  return {
    name: "Files",
    instructions:
      "The conversation has files: those people attached and those you saved. They stay, while a " +
      "sandbox does not. Whatever people should get must be saved as a file of the conversation.",
    tools: [
      tool({
        name: "list_files",
        description: "List the files of this conversation with their type and size.",
        idempotent: true,
        parameters: z.object({}),
        execute: async (_, ctx) => {
          const found = await params.files.list({ thread: threadOf(ctx) });
          if (found.length === 0) return "This conversation has no files.";
          return found
            .map(({ name, mediaType, size }) => `- ${name} (${mediaType}, ${formatBytes(size)})`)
            .join("\n");
        },
      }),
    ],
  };
}
