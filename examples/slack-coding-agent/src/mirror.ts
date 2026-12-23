import { existsSync } from "node:fs";
import { mkdir, rename, rm } from "node:fs/promises";
import { dirname } from "node:path";
import { readCatalog, readSettings, secretReader } from "./config.ts";
import { githubRepository, runGit } from "./git.ts";
import { log } from "./log.ts";
import { connect, RepositoryHeads } from "./state.ts";

/** Brings every mirror on the shared volume up to date. The one writer of that volume. */
export async function refreshMirrors(): Promise<void> {
  const settings = readSettings();
  const secret = secretReader(settings);
  const { sql } = await connect(await secret("DATABASE_URL"));
  const heads = new RepositoryHeads(sql);
  for (const { name, url, branch, mirror } of await readCatalog(settings)) {
    if (!mirror) continue;
    const token = githubRepository(url) ? await secret("GITHUB_TOKEN") : undefined;
    const git = (params: { dir: string; args: string[] }) => runGit({ ...params, token });
    if (existsSync(mirror)) {
      await git({ dir: mirror, args: ["fetch", "-q", "--prune", "origin"] });
    } else {
      const partial = `${mirror}.partial`;
      await rm(partial, { recursive: true, force: true });
      await mkdir(dirname(mirror), { recursive: true });
      await git({ dir: dirname(mirror), args: ["clone", "-q", "--mirror", url, partial] });
      // Running sandboxes read these objects, so none may be removed under them.
      await git({ dir: partial, args: ["config", "gc.auto", "0"] });
      await rename(partial, mirror);
    }
    const commit = (
      await git({ dir: mirror, args: ["rev-parse", `refs/heads/${branch}^{commit}`] })
    ).trim();
    await heads.save({ name, commit });
    log("mirror-refreshed", { name, commit });
  }
  await sql.end();
}
