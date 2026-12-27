/** The commit `scratchWorkspaceSetup` makes: no files, no author, no date. */
export const SCRATCH_COMMIT = "e973cc7d357b193b681119c8e0fd38a9ba5e03ff";

/**
 * `Workspace` setup script for a folder that starts empty: data, documents,
 * media, scripts. Only the image's tools matter, and it needs `git`, which
 * keeps the work. Use it with `baseCommit: SCRATCH_COMMIT`.
 */
export function scratchWorkspaceSetup(params: { readonly directory: string }): string {
  const directory = `'${params.directory.replaceAll("'", "'\\''")}'`;
  return [
    `mkdir -p ${directory} && cd ${directory} && git init -q --object-format=sha1 .`,
    `tree=$(git mktree < /dev/null)`,
    `commit=$(printf 'tree %s\\nauthor promin <> 0 +0000\\ncommitter promin <> 0 +0000\\n\\nempty\\n' "$tree" | git hash-object -t commit -w --stdin)`,
    `git update-ref HEAD "$commit"`,
  ].join(" && ");
}
