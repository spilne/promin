import { z } from "zod";
import type { AgentAbility } from "../ability/ability.ts";
import { threadOf } from "../ability/tool-thread.ts";
import { tool } from "../tool.ts";
import { formatBytes, type AgentFiles } from "./agent-files.ts";
import { readImageInfo } from "./image-info.ts";

// Providers refuse a request with a larger picture, and the picture stays in the history.
const MAX_IMAGE_BYTES = 1_000_000;
const MAX_IMAGE_SIDE = 2_000;

/**
 * Shows the model the files of the conversation. Other abilities move them.
 * To see pictures, the agent needs the same `blobs` as `files`.
 */
export function createFilesAbility(params: { readonly files: AgentFiles }): AgentAbility {
  return {
    name: "Files",
    instructions:
      "The conversation has files: those people attached and those you saved. They stay, while a " +
      "sandbox does not. Whatever people should get must be saved as a file of the conversation. Look at a picture with view_file, also to check " +
      "one you made. To see a video, a document or a chart, make pictures of it first; many small " +
      "ones fit in one picture.",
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
      tool({
        name: "view_file",
        description:
          "Look at a picture of this conversation: PNG, JPEG, GIF or WebP, up to 1 MB and " +
          `${MAX_IMAGE_SIDE} pixels a side.`,
        idempotent: true,
        parameters: z.object({ name: z.string() }),
        execute: async ({ name }, ctx) => {
          const thread = threadOf(ctx);
          const file = await params.files.get({ thread, name });
          if (!file) throw new Error(`This conversation has no file ${name}.`);
          const [ref, ...more] = file.chunks;
          if (!ref || more.length > 0 || file.size > MAX_IMAGE_BYTES) {
            throw new Error(`${name} is ${formatBytes(file.size)}. Make a smaller copy to view.`);
          }
          const { namespaceId } = thread;
          const [bytes] = await Array.fromAsync(params.files.read({ namespaceId, file }));
          const image = readImageInfo(bytes!);
          if (!image) throw new Error(`${name} is not a picture that can be shown.`);
          const { mediaType, width, height } = image;
          if (Math.min(width, height) < 1 || Math.max(width, height) > MAX_IMAGE_SIDE) {
            throw new Error(`${name} is ${width}x${height} pixels. Make a smaller copy to view.`);
          }
          const { size } = file;
          return { name, width, height, source: { type: "blob" as const, ref, mediaType, size } };
        },
        toModelOutput: ({ name, width, height }) => `${name}, ${width}x${height} pixels:`,
        toModelMedia: ({ name, source }) => [{ type: "image", source, alt: name }],
      }),
    ],
  };
}
