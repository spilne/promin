import { posix } from "node:path";
import { z } from "zod";
import type { AgentAbility } from "../ability/ability.ts";
import { startedBy, threadOf } from "../ability/tool-thread.ts";
import { safeFileName } from "../files/agent-files.ts";
import { tool } from "../tool.ts";
import type { Sandboxes, SandboxSnapshot } from "../workspace/sandboxes.ts";
import type { AgentJobs } from "./jobs-ability.ts";
import { JobFailedError, type AgentJobHandler } from "./types.ts";

const KIND = "command";
const DEFAULT_TIMEOUT_MS = 55 * 60 * 1000;

interface CommandInput {
  readonly snapshot: SandboxSnapshot;
  readonly command: string;
  readonly outputs: ReadonlyArray<string>;
}

export interface CommandJobsConfig {
  readonly sandboxes: Sandboxes;
  readonly jobs: AgentJobs;
  /** Names of the workspaces, as in the specs of `sandboxes`. */
  readonly workspaces: ReadonlyArray<string>;
  /** Longest a command may run. Default 55 minutes; the sandbox host must allow it. */
  readonly timeoutMs?: number;
}

/**
 * Long commands: a render, a big test run, a data export. Each runs in a
 * sandbox of its own that starts with a copy of the workspace, so the turn's
 * sandbox can go and the two do not disturb each other. When its worker dies
 * the command starts over.
 */
export function createCommandJobs(config: CommandJobsConfig): {
  readonly ability: AgentAbility;
  readonly handler: AgentJobHandler;
} {
  const { sandboxes, jobs, timeoutMs = DEFAULT_TIMEOUT_MS } = config;
  const path = z.string().min(1);
  return {
    ability: {
      name: "Long commands",
      instructions:
        "Use run_in_background for commands that may take more than a few minutes. Try them on a " +
        "small sample first: a mistake in a long one costs a lot of time.",
      tools: [
        tool({
          name: "run_in_background",
          description:
            "Run a shell command as a background job, in a new sandbox that starts with a copy of " +
            "the workspace (without files git ignores and large files you did not save). Its other " +
            "changes are dropped: name the files to keep in outputs. They become files of the " +
            "conversation and replace those with the same name.",
          idempotent: true,
          parameters: z.object({
            workspace: z.enum(config.workspaces as [string, ...string[]]),
            title: z.string().min(1).max(100).describe("What it does, in a few words"),
            command: z.string().min(1),
            outputs: z.array(path).max(50).describe("Paths of the files to keep"),
          }),
          execute: async ({ workspace: name, title, command, outputs }, ctx) => {
            const thread = threadOf(ctx);
            const id = jobs.idFor(ctx);
            const known = await jobs.store.get({ id });
            // The turn may have changed the workspace since; a repeated call keeps its first copy.
            const input: CommandInput = known
              ? (known.input as CommandInput)
              : { snapshot: await sandboxes.snapshot({ name, thread }), command, outputs };
            const job = { id, thread, kind: KIND, title, input, startedBy: startedBy(ctx) };
            return jobs.start({ job, ...(ctx?.signal && { signal: ctx.signal }) });
          },
        }),
      ],
    },
    handler: {
      kind: KIND,
      run: async ({ job, signal }) => {
        const { snapshot, command, outputs } = job.input as CommandInput;
        const workspace = await sandboxes.detached({
          id: job.id,
          attempt: job.epoch,
          thread: job.thread,
          snapshot,
          commandTimeoutMs: timeoutMs,
        });
        try {
          const output = await workspace.shell({ callId: "run", command, signal });
          const failed = !output.startsWith("exit code: 0\n") && output !== "exit code: 0";
          const saved: string[] = [];
          for (const [i, { path, name }] of namedOutputs(outputs).entries()) {
            const callId = `save-${i}`;
            saved.push(await workspace.exportFile({ callId, path, name, signal }));
          }
          const result = [output, ...saved].join("\n");
          if (failed) throw new JobFailedError({ message: result });
          return { result };
        } finally {
          await workspace.suspend().catch(() => {});
        }
      },
    },
  };
}

/** A file is saved under the last part of its path, or the whole path where that is not unique. */
function namedOutputs(outputs: ReadonlyArray<string>): Array<{ path: string; name: string }> {
  const paths = [...new Set(outputs.map((path) => posix.normalize(path)))];
  const count = (name: string) => paths.filter((path) => safeFileName(path) === name).length;
  const used = new Set<string>();
  return paths.map((path) => {
    const short = safeFileName(path);
    const wanted = count(short) === 1 ? short : safeFileName(path.replaceAll("/", "-"));
    let name = wanted;
    for (let n = 2; used.has(name); n++) name = `${n}-${wanted}`;
    used.add(name);
    return { path, name };
  });
}
