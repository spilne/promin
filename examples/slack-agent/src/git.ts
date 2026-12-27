export function githubRepository(url: string): { owner: string; repo: string } | undefined {
  const match = /^https:\/\/github\.com\/([^/]+)\/(.+?)(?:\.git)?$/.exec(url);
  return match ? { owner: match[1]!, repo: match[2]! } : undefined;
}

/** Committer of what the agent pushes. */
export const AGENT_EMAIL = "coding-agent@users.noreply.github.com";

/** Runs git without any configuration, hook or prompt of the machine or the repository. */
export async function runGit(params: {
  readonly dir: string;
  readonly args: string[];
  readonly stdin?: Uint8Array | undefined;
  readonly token?: string | undefined;
}): Promise<string> {
  const identity = { NAME: "Coding agent", EMAIL: AGENT_EMAIL };
  const child = Bun.spawn(["git", "-c", "core.hooksPath=/dev/null", ...params.args], {
    cwd: params.dir,
    stdin: params.stdin ?? "ignore",
    stdout: "pipe",
    stderr: "pipe",
    env: {
      PATH: process.env["PATH"],
      HOME: params.dir,
      GIT_CONFIG_GLOBAL: "/dev/null",
      GIT_CONFIG_SYSTEM: "/dev/null",
      GIT_TERMINAL_PROMPT: "0",
      GIT_AUTHOR_NAME: identity.NAME,
      GIT_AUTHOR_EMAIL: identity.EMAIL,
      GIT_COMMITTER_NAME: identity.NAME,
      GIT_COMMITTER_EMAIL: identity.EMAIL,
      // In the environment, so that the token is in no command line and no file.
      ...(params.token && {
        GIT_CONFIG_COUNT: "1",
        GIT_CONFIG_KEY_0: "http.https://github.com/.extraheader",
        GIT_CONFIG_VALUE_0: `Authorization: Basic ${Buffer.from(`x-access-token:${params.token}`).toString("base64")}`,
      }),
    },
  });
  const [stdout, stderr, code] = await Promise.all([
    new Response(child.stdout).text(),
    new Response(child.stderr).text(),
    child.exited,
  ]);
  if (code !== 0) throw new Error(`git ${params.args[0]} failed: ${stderr.slice(0, 500)}`);
  return stdout;
}
