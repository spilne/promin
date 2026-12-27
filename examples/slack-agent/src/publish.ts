import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { z } from "zod";
import type { Repository } from "./config.ts";
import { AGENT_EMAIL, githubRepository, runGit } from "./git.ts";

/** Changes here run with the repository's own secrets, or decide who reviews. */
const PROTECTED = /^(\.github|\.gitlab-ci\.yml|\.circleci)(\/|$)|(^|\/)CODEOWNERS$/;

export interface PublishRequest {
  /** What people call the repository. */
  readonly name: string;
  readonly repository: Repository;
  /** The commit the patch applies to. */
  readonly baseCommit: string;
  readonly branch: string;
  readonly patch: Uint8Array;
  readonly title: string;
  readonly body: string;
}

const PullSchema = z.object({ html_url: z.string() });

/**
 * Turns a sandbox's patch into a branch and a pull request.
 *
 * It runs in the worker, which has the token; the sandbox never does. The
 * patch is data here: it is applied to a fresh clone and nothing in it runs.
 */
export class Publisher {
  constructor(
    private readonly config: {
      readonly githubApiUrl: string;
      readonly githubToken: () => Promise<string>;
    },
  ) {}

  /** The pull request's URL, or the branch for a remote that is not GitHub. Repeating it updates both. */
  async publish(request: PublishRequest): Promise<string> {
    const { name, repository, baseCommit, branch, patch, title, body } = request;
    if (patch.byteLength === 0) return "Nothing to publish: there are no changes.";
    const github = githubRepository(repository.url);
    const token = github ? await this.config.githubToken() : undefined;
    const dir = await mkdtemp(join(tmpdir(), "publish-"));
    const git = (args: string[], stdin?: Uint8Array) => runGit({ dir, args, stdin, token });
    const ref = `refs/heads/${branch}`;
    try {
      await git(["init", "-q"]);
      // The sandbox does not know what people pushed, so its patch would undo that.
      let head = (await git(["ls-remote", repository.url, ref])).split("\t")[0]!.trim();
      if (head !== "") {
        await git(["fetch", "-q", "--depth", "1", repository.url, ref]);
        const [commit, committer] = (await git(["log", "-1", "--format=%H %ce", "FETCH_HEAD"]))
          .trim()
          .split(" ");
        head = commit!;
        if (committer !== AGENT_EMAIL) {
          return (
            `Not published: somebody else pushed commits to the branch ${branch} of ${name}, and ` +
            "publishing would delete them. Your changes are safe in the workspace. Tell the user: " +
            "they can merge the pull request, or delete the branch, and then ask you again."
          );
        }
      }
      await git(["fetch", "-q", "--depth", "1", repository.url, baseCommit]);
      await git(["checkout", "-q", "--detach", "FETCH_HEAD"]);
      await git(["apply", "--index", "--binary", "--whitespace=nowarn", "-"], patch);
      const files = await git(["diff", "--cached", "--name-only", "-z", "--no-renames"]);
      const refused = files.split("\0").filter((file) => PROTECTED.test(file));
      if (refused.length > 0) {
        return `Not published: only people may change ${refused.join(", ")}. Undo that and try again.`;
      }
      await git(["commit", "-q", "-m", title, "-m", body]);
      await git(["push", "-q", `--force-with-lease=${ref}:${head}`, repository.url, `HEAD:${ref}`]);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
    if (!github) return `Pushed branch ${branch} of ${name}.`;
    return this.pullRequest({ request, ...github, token: token! });
  }

  private async pullRequest(params: {
    readonly request: PublishRequest;
    readonly owner: string;
    readonly repo: string;
    readonly token: string;
  }): Promise<string> {
    const { request, owner, repo, token } = params;
    const url = `${this.config.githubApiUrl}/repos/${owner}/${repo}/pulls`;
    const init = {
      headers: { authorization: `Bearer ${token}`, accept: "application/vnd.github+json" },
      signal: AbortSignal.timeout(30_000),
    };
    const head = `${owner}:${request.branch}`;
    const open = await fetch(`${url}?state=open&head=${encodeURIComponent(head)}`, init);
    const [existing] = z.array(PullSchema).parse(await readJson(open));
    if (existing) return `Updated ${existing.html_url}`;
    const created = await fetch(url, {
      ...init,
      method: "POST",
      body: JSON.stringify({
        title: request.title,
        body: request.body,
        head: request.branch,
        base: request.repository.branch,
      }),
    });
    return `Opened ${PullSchema.parse(await readJson(created)).html_url}`;
  }
}

async function readJson(response: Response): Promise<unknown> {
  if (!response.ok) {
    throw new Error(`GitHub answered ${response.status}: ${(await response.text()).slice(0, 300)}`);
  }
  return response.json();
}
