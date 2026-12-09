// ---------------------------------------------------------------------------
// scaffoldProject — write a rendered template into a directory.
// ---------------------------------------------------------------------------

import { existsSync } from "node:fs";
import { mkdir, readdir, writeFile } from "node:fs/promises";
import path from "node:path";
import { packageVersion, renderTemplate, type TemplateVariables } from "./template.ts";

/**
 * Versions of the third-party packages a new project depends on. Kept equal
 * to the versions this repository builds and tests with (a test checks).
 */
export const THIRD_PARTY_VERSIONS = {
  zodVersion: "^4.6.6",
  typesBunVersion: "^1.3.3",
  typescriptVersion: "~5.9.2",
} as const;

/** Refusal to scaffold: a bad name or a directory that is not empty. */
export class ScaffoldError extends Error {
  readonly _tag = "ScaffoldError";
  constructor(message: string) {
    super(message);
    this.name = "ScaffoldError";
  }
}

/**
 * A valid npm package name derived from `name`: lower-cased, spaces and
 * disallowed characters turned into `-`. Throws when nothing usable is left.
 */
export function toPackageName(name: string): string {
  const trimmed = name.trim();
  if (/^@[a-z0-9-~][a-z0-9-._~]*\/[a-z0-9-~][a-z0-9-._~]*$/.test(trimmed)) return trimmed;
  const slug = trimmed
    .toLowerCase()
    .replace(/[^a-z0-9-._~]+/g, "-")
    .replace(/^[-._]+/, "")
    .replace(/-+$/, "");
  if (slug.length === 0 || slug.length > 214) {
    throw new ScaffoldError(`"${name}" cannot be turned into a package name`);
  }
  return slug;
}

/** Entries of `dir` other than ones that are harmless to scaffold next to. */
async function blockingEntries(dir: string): Promise<string[]> {
  if (!existsSync(dir)) return [];
  const harmless = new Set([".git", ".DS_Store", ".idea", ".vscode"]);
  return (await readdir(dir)).filter((e) => !harmless.has(e));
}

export interface ScaffoldResult {
  readonly targetDir: string;
  readonly projectName: string;
  readonly packageName: string;
  /** Written files, relative to `targetDir`. */
  readonly files: ReadonlyArray<string>;
}

/**
 * Render the template into `targetDir` (created when missing). Refuses a
 * directory that already has content unless `force`; with `force`, template
 * files overwrite same-named files and nothing else is touched.
 */
export async function scaffoldProject(params: {
  readonly targetDir: string;
  /** Default: the target directory's name. */
  readonly projectName?: string;
  readonly force?: boolean;
  /** Default: this package's version. */
  readonly prominVersion?: string;
  readonly template?: string;
}): Promise<ScaffoldResult> {
  const targetDir = path.resolve(params.targetDir);
  const projectName = (params.projectName ?? path.basename(targetDir)).trim();
  const packageName = toPackageName(projectName);
  if (!params.force) {
    const existing = await blockingEntries(targetDir);
    if (existing.length > 0) {
      throw new ScaffoldError(
        `${targetDir} is not empty (${existing.slice(0, 3).join(", ")}${existing.length > 3 ? ", …" : ""}); ` +
          `pick another directory or pass --force`,
      );
    }
  }
  const variables: TemplateVariables = {
    projectName,
    packageName,
    prominVersion: params.prominVersion ?? packageVersion(),
    ...THIRD_PARTY_VERSIONS,
  };
  const files = await renderTemplate({
    variables,
    ...(params.template !== undefined && { template: params.template }),
  });
  for (const file of files) {
    const out = path.join(targetDir, ...file.path.split("/"));
    await mkdir(path.dirname(out), { recursive: true });
    await writeFile(out, file.content);
  }
  return { targetDir, projectName, packageName, files: files.map((f) => f.path) };
}
