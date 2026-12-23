/**
 * `CodingWorkspace` setup script for a repository on a shared read-only
 * volume. The sandbox borrows the git objects of `mirror` (a bare clone)
 * instead of copying them, so even a large repository costs one checkout.
 *
 * The mirror must keep `commit` as long as a workspace may use it: refresh it
 * with `git fetch`, and turn its garbage collection off.
 */
export function sharedRepositorySetup(params: {
  readonly mirror: string;
  readonly commit: string;
  readonly directory: string;
  /** Command that installs packages, run in the repository without a network. */
  readonly install?: string | undefined;
}): string {
  const { mirror, commit, directory, install } = params;
  return [
    `mkdir -p ${quote(directory)} && cd ${quote(directory)} && git init -q .`,
    `printf '%s\\n' ${quote(`${mirror}/objects`)} > .git/objects/info/alternates`,
    `git -c advice.detachedHead=false checkout -q --detach ${quote(commit)}`,
    ...(install ? [`{ ${install}\n}`] : []),
  ].join(" && ");
}

function quote(value: string): string {
  return `'${value.replaceAll("'", "'\\''")}'`;
}
