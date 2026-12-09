// Helpers for host tests: a small project in a temp dir, a scripted model.

import { mkdir, mkdtemp, readdir, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import type { LLMProvider } from "@promin/agent";
import type { HostLogger } from "../project-host.ts";

const WORKSPACE_ROOT = path.resolve(import.meta.dir, "../../../../../..");

export const quiet: HostLogger = { info: () => {}, warn: () => {}, error: () => {} };

/** Replies with the tool result after one `now` call. */
export const toolCaller: LLMProvider = {
  chat: async ({ messages }) => {
    const last = messages.at(-1);
    if (last?.role === "tool")
      return { content: `tool said ${last.content}`, finishReason: "stop" };
    return {
      content: null,
      toolCalls: [{ id: "c1", name: "now", input: {} }],
      finishReason: "tool_calls",
    };
  },
};

/** A project in a temp dir whose node_modules point at the workspace's. */
export async function tempProject(): Promise<string> {
  const dir = await mkdtemp(path.join(tmpdir(), "promin-host-"));
  await mkdir(path.join(dir, "node_modules"));
  for (const name of await readdir(path.join(WORKSPACE_ROOT, "node_modules"))) {
    if (name === ".bin") continue;
    await symlink(
      path.join(WORKSPACE_ROOT, "node_modules", name),
      path.join(dir, "node_modules", name),
    );
  }
  const write = async (rel: string, content: string) => {
    await mkdir(path.dirname(path.join(dir, rel)), { recursive: true });
    await writeFile(path.join(dir, rel), content);
  };
  await write(
    "src/agents/helper.ts",
    `export const helper = {
  id: "helper",
  backend: {
    type: "local",
    model: { provider: "test", id: "tool-caller" },
    role: { inline: { systemPrompt: "Help.", tools: ["now"] } },
  },
  metadata: { description: "helps", capabilities: [], tags: [] },
};
`,
  );
  await write(
    "src/tools/now.ts",
    `import { tool } from "@promin/agent";
import { z } from "zod";
export default tool({ name: "now", description: "A fixed time.", parameters: z.object({}), execute: async () => ({ at: "noon" }) });
`,
  );
  await write(
    "src/workflows/hello.ts",
    `import { workflow } from "@promin/workflow";
export const hello = workflow<{ who: string }>({ name: "hello" }).step("say", async ({ input }) => "hi " + input.who).build();
`,
  );
  await write(
    "src/evals/suite.ts",
    `export const suite = { id: "helper-suite", dataset: { kind: "inline", id: "d", cases: [{ id: "c", input: "time?" }] }, scorers: [{ kind: "toolTrajectory", expected: ["now"], mode: "exact" }] };
`,
  );
  return dir;
}
