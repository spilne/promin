// ---------------------------------------------------------------------------
// scanEvalSuites — discover eval suites (`EvalSuiteSeed` exports) in a
// directory tree, the way the workflow and agent scanners discover theirs.
//
// Detection is structural: an export counts as a suite when it is an object
// with a string `id`, an object `dataset` and a `scorers` array. A module
// may export one suite or an array of them. Dot entries, `node_modules`,
// tests, benches and declaration files are skipped.
// ---------------------------------------------------------------------------

import { readdir } from "node:fs/promises";
import path from "node:path";
import { pathToFileURL } from "node:url";
import type { EvalSuiteSeed } from "@promin/zorya";

const EXTENSIONS = [".ts", ".tsx", ".js", ".mjs"];
const MAX_DEPTH = 10;

export interface EvalSuiteScanResult {
  readonly suites: EvalSuiteSeed[];
  /** Source file per suite id. */
  readonly sources: Record<string, string>;
  /** Duplicate ids (the last one wins). */
  readonly warnings: string[];
  /** Directories or modules that could not be read or imported. */
  readonly errors: string[];
}

/** Whether `value` has the shape of an `EvalSuiteSeed`. */
export function isEvalSuiteSeed(value: unknown): value is EvalSuiteSeed {
  if (typeof value !== "object" || value === null) return false;
  const o = value as {
    readonly id?: unknown;
    readonly dataset?: unknown;
    readonly scorers?: unknown;
  };
  return (
    typeof o.id === "string" &&
    o.id.length > 0 &&
    typeof o.dataset === "object" &&
    o.dataset !== null &&
    Array.isArray(o.scorers)
  );
}

function isModuleFile(name: string): boolean {
  if (!EXTENSIONS.some((ext) => name.endsWith(ext))) return false;
  return !(name.includes(".test.") || name.includes(".bench.") || name.endsWith(".d.ts"));
}

/** Import every module under `root` and collect the eval suites it exports. */
export async function scanEvalSuites(params: {
  readonly root: string;
}): Promise<EvalSuiteScanResult> {
  const byId = new Map<string, EvalSuiteSeed>();
  const sources: Record<string, string> = {};
  const warnings: string[] = [];
  const errors: string[] = [];

  const collect = (params: { readonly value: unknown; readonly file: string }): void => {
    const candidates = Array.isArray(params.value) ? params.value : [params.value];
    for (const candidate of candidates) {
      if (!isEvalSuiteSeed(candidate)) continue;
      const existing = byId.get(candidate.id);
      if (existing === candidate) continue;
      if (existing) {
        warnings.push(
          `duplicate eval suite "${candidate.id}": ${sources[candidate.id]} vs ${params.file} — last wins`,
        );
      }
      byId.set(candidate.id, candidate);
      sources[candidate.id] = params.file;
    }
  };

  const walk = async (dir: string, depth: number): Promise<void> => {
    if (depth > MAX_DEPTH) return;
    let entries;
    try {
      entries = await readdir(dir, { withFileTypes: true });
    } catch (err) {
      errors.push(`failed to read ${dir}: ${err instanceof Error ? err.message : String(err)}`);
      return;
    }
    for (const entry of entries.sort((a, b) => a.name.localeCompare(b.name))) {
      if (entry.name.startsWith(".") || entry.name === "node_modules") continue;
      const full = path.join(dir, entry.name);
      if (entry.isDirectory()) {
        if (entry.name !== "tests") await walk(full, depth + 1);
        continue;
      }
      if (!entry.isFile() || !isModuleFile(entry.name)) continue;
      let exports: Readonly<Record<string, unknown>>;
      try {
        exports = await import(pathToFileURL(full).href);
      } catch (err) {
        errors.push(
          `failed to import ${full}: ${err instanceof Error ? err.message : String(err)}`,
        );
        continue;
      }
      for (const value of Object.values(exports)) collect({ value, file: full });
    }
  };

  await walk(path.resolve(params.root), 0);
  return { suites: [...byId.values()], sources, warnings, errors };
}
