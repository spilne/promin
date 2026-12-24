import { createHash } from "node:crypto";
import { tool, type AgentAbility, type Sandboxes } from "@promin/agent";
import { z } from "zod";
import type { AgentConfig } from "./config.ts";
import type { Publisher } from "./publish.ts";

/** Publishes the work in a repository's sandbox. */
export function createPullRequests(params: {
  readonly config: AgentConfig;
  readonly sandboxes: Sandboxes;
  readonly publisher: Publisher;
}): AgentAbility {
  const { config, sandboxes, publisher } = params;
  const repositories = new Map(
    config.sandboxes.flatMap(({ name, repository }) => (repository ? [[name, repository]] : [])),
  );
  return {
    name: "Pull requests",
    instructions:
      "When code is broken, find the cause, fix it with a test, run the tests and open a pull " +
      "request. Keep changes small. A fix may need several repositories: open one pull request " +
      "for each and mention the others in it.",
    tools: [
      tool({
        name: "open_pull_request",
        description:
          "Publish all changes in the workspace of a repository as a pull request, or update the " +
          "one this conversation has.",
        idempotent: true,
        parameters: z.object({
          workspace: z.enum([...repositories.keys()] as [string, ...string[]]),
          title: z.string().max(100),
          body: z.string(),
        }),
        execute: async ({ workspace: name, title, body }, ctx) => {
          const { threadId } = ctx!.scope!;
          const thread = { namespaceId: config.name, threadId: threadId! };
          const patch = await (await sandboxes.open(name, ctx!)).patch();
          const hash = createHash("sha256").update(threadId!).digest("hex").slice(0, 12);
          return publisher.publish({
            name,
            repository: repositories.get(name)!,
            baseCommit: (await sandboxes.baseCommit({ name, thread }))!,
            branch: `agent/${hash}`,
            patch,
            title,
            body,
          });
        },
      }),
    ],
  };
}
