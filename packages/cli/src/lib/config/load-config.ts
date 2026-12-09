// ---------------------------------------------------------------------------
// Finding, importing and validating a project's `promin.config.ts`, and
// resolving its relative paths against the project root.
// ---------------------------------------------------------------------------

import { existsSync } from "node:fs";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";
import { z } from "zod";
import { ProminConfigSchema, type ProminConfig, type ProminDirs } from "./config-schema.ts";

/** Config file names, in the order they are looked for. */
export const CONFIG_FILE_NAMES = [
  "promin.config.ts",
  "promin.config.mts",
  "promin.config.js",
  "promin.config.mjs",
] as const;

/** A config file that could not be imported or does not validate. */
export class ProminConfigError extends Error {
  readonly _tag = "ProminConfigError";
  constructor(message: string) {
    super(message);
    this.name = "ProminConfigError";
  }
}

/** Command-line values that win over the config file. */
export interface ProminConfigOverrides {
  readonly port?: number;
  readonly hostname?: string;
}

/** A validated config whose paths are absolute. */
export interface ResolvedProminConfig {
  /** Absolute project root. */
  readonly root: string;
  /** Absolute path of the config file, or `null` when the project has none. */
  readonly configFile: string | null;
  /** Display name: `config.name`, else the `package.json` name, else the folder name. */
  readonly name: string;
  readonly config: ProminConfig;
  /** `config.dirs`, absolute. */
  readonly dirs: Readonly<ProminDirs>;
  /** `config.dataDir`, absolute. */
  readonly dataDir: string;
}

/** The config file in `dir`, or `null`. */
export function findConfigFile(dir: string): string | null {
  for (const name of CONFIG_FILE_NAMES) {
    const file = path.join(dir, name);
    if (existsSync(file)) return file;
  }
  return null;
}

/**
 * Validate `input` (a config file's default export, `undefined` for none)
 * and resolve it against `root`. Throws `ProminConfigError` with every
 * problem listed when it does not validate.
 */
export function resolveProminConfig(params: {
  readonly root: string;
  readonly input: unknown;
  readonly configFile: string | null;
  readonly packageName?: string;
  readonly overrides?: ProminConfigOverrides;
}): ResolvedProminConfig {
  const root = path.resolve(params.root);
  const parsed = ProminConfigSchema.safeParse(params.input ?? {});
  if (!parsed.success) {
    const where = params.configFile ? path.relative(root, params.configFile) : "config";
    throw new ProminConfigError(`invalid ${where}:\n${z.prettifyError(parsed.error)}`);
  }
  const overrides = params.overrides ?? {};
  const config: ProminConfig = {
    ...parsed.data,
    ...(overrides.port !== undefined && { port: overrides.port }),
    ...(overrides.hostname !== undefined && { hostname: overrides.hostname }),
  };
  const abs = (p: string): string => path.resolve(root, p);
  return {
    root,
    configFile: params.configFile,
    name: config.name ?? params.packageName ?? path.basename(root),
    config,
    dirs: {
      agents: abs(config.dirs.agents),
      tools: abs(config.dirs.tools),
      skills: abs(config.dirs.skills),
      workflows: abs(config.dirs.workflows),
      evals: abs(config.dirs.evals),
    },
    dataDir: abs(config.dataDir),
  };
}

/**
 * Load the project at `dir`: import its config file (when there is one),
 * validate it and resolve its paths. Throws `ProminConfigError` when the
 * directory does not exist, the file cannot be imported or it does not
 * validate.
 */
export async function loadProminConfig(params: {
  readonly dir: string;
  readonly overrides?: ProminConfigOverrides;
}): Promise<ResolvedProminConfig> {
  const root = path.resolve(params.dir);
  if (!existsSync(root)) throw new ProminConfigError(`project directory not found: ${root}`);
  const configFile = findConfigFile(root);
  let input: unknown;
  if (configFile) {
    let mod: { readonly default?: unknown };
    try {
      mod = await import(pathToFileURL(configFile).href);
    } catch (err) {
      throw new ProminConfigError(
        `failed to load ${path.relative(root, configFile)}: ${err instanceof Error ? err.message : String(err)}`,
      );
    }
    if (mod.default === undefined) {
      throw new ProminConfigError(
        `${path.relative(root, configFile)} must default-export its config (export default defineConfig({ ... }))`,
      );
    }
    input = mod.default;
  }
  const packageName = await readPackageName(root);
  return resolveProminConfig({
    root,
    input,
    configFile,
    ...(packageName !== undefined && { packageName }),
    ...(params.overrides !== undefined && { overrides: params.overrides }),
  });
}

async function readPackageName(root: string): Promise<string | undefined> {
  try {
    const manifest: unknown = JSON.parse(await readFile(path.join(root, "package.json"), "utf8"));
    const name = (manifest as { readonly name?: unknown } | null)?.name;
    return typeof name === "string" && name.length > 0 ? name : undefined;
  } catch {
    return undefined;
  }
}
