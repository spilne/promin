// ---------------------------------------------------------------------------
// The project template: files under `templates/<name>/`, each with a
// `.tmpl` suffix (so no tool in this repo picks a template up as source),
// rendered by substituting `{{variable}}` placeholders.
// ---------------------------------------------------------------------------

import { readFileSync } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import path from "node:path";
import { fileURLToPath } from "node:url";

/** Values the template's `{{placeholders}}` are filled with. */
export interface TemplateVariables {
  /** Display name, e.g. `my-app`. */
  readonly projectName: string;
  /** npm package name of the new project. */
  readonly packageName: string;
  /** Version of the `@promin/*` packages the project depends on. */
  readonly prominVersion: string;
  readonly zodVersion: string;
  readonly typesBunVersion: string;
  readonly typescriptVersion: string;
}

/** One rendered file, at a path relative to the project root (`/`-separated). */
export interface TemplateFile {
  readonly path: string;
  readonly content: string;
}

/** Template names npm would drop or that would be hidden in this repo, by output name. */
const DOTFILES: Readonly<Record<string, string>> = {
  gitignore: ".gitignore",
  dockerignore: ".dockerignore",
  "env.example": ".env.example",
};

// src/lib and dist/lib both sit two levels below the package root.
const PACKAGE_ROOT = fileURLToPath(new URL("../../", import.meta.url));

/** Directory of the template `name`. */
export function templateDir(name = "default"): string {
  return path.join(PACKAGE_ROOT, "templates", name);
}

/** This package's version: the version every `@promin/*` package is released at. */
export function packageVersion(): string {
  const parsed: unknown = JSON.parse(readFileSync(path.join(PACKAGE_ROOT, "package.json"), "utf8"));
  const version = (parsed as { readonly version?: unknown } | null)?.version;
  if (typeof version !== "string") throw new Error("create-promin: package.json has no version");
  return version;
}

/** Output path of a template file (relative, `/`-separated). */
export function outputPath(templatePath: string): string {
  const withoutSuffix = templatePath.replace(/\.tmpl$/, "");
  const dir = path.posix.dirname(withoutSuffix);
  const base = path.posix.basename(withoutSuffix);
  const renamed = DOTFILES[base] ?? base;
  return dir === "." ? renamed : `${dir}/${renamed}`;
}

/**
 * Replace every `{{name}}` in `source` with its variable. Throws on a
 * placeholder that has no variable, so a typo never ships as literal text.
 */
export function substitute(params: {
  readonly source: string;
  readonly variables: TemplateVariables;
  readonly file?: string;
}): string {
  const values: Readonly<Record<string, string>> = {
    ...params.variables,
    // Headings and build-file comments must stay on one line.
    projectNameLine: params.variables.projectName.replace(/[\r\n\u2028\u2029]+/g, " "),
    projectNameLiteral: JSON.stringify(params.variables.projectName),
  };
  return params.source.replace(/\{\{\s*([A-Za-z]+)\s*\}\}/g, (match, name: string) => {
    const value = values[name];
    if (value === undefined) {
      throw new Error(
        `unknown template placeholder ${match}${params.file ? ` in ${params.file}` : ""}`,
      );
    }
    return value;
  });
}

async function listFiles(root: string, dir = ""): Promise<string[]> {
  const entries = await readdir(path.join(root, dir), { withFileTypes: true });
  const out: string[] = [];
  for (const entry of entries.sort((a, b) => a.name.localeCompare(b.name))) {
    const rel = dir === "" ? entry.name : `${dir}/${entry.name}`;
    if (entry.isDirectory()) out.push(...(await listFiles(root, rel)));
    else if (entry.isFile() && entry.name.endsWith(".tmpl")) out.push(rel);
  }
  return out;
}

/** Render every file of the template `name` with `variables`. */
export async function renderTemplate(params: {
  readonly variables: TemplateVariables;
  readonly template?: string;
}): Promise<TemplateFile[]> {
  const root = templateDir(params.template);
  const files: TemplateFile[] = [];
  for (const rel of await listFiles(root)) {
    const source = await readFile(path.join(root, rel), "utf8");
    files.push({
      path: outputPath(rel),
      content: substitute({ source, variables: params.variables, file: rel }),
    });
  }
  return files;
}
