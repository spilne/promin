// ---------------------------------------------------------------------------
// What every folder poller (the agent, skill and fragment scanners, the file
// tool registry, the file model catalog) shares for reading a directory that
// other processes — possibly on other hosts, over a network filesystem —
// write to:
//
//   - `isIgnoredEntryName`: dot entries and editor / atomic-writer leftovers
//     are never content.
//   - `FileSettleTracker`: a file's bytes are used only once the same content
//     hash was observed twice in a row, so a file caught mid-write is not
//     taken for its final content. Everything seen before the first pass
//     ends is used at once, so a host that awaits its first scan boots with
//     its files loaded. Hashes are compared with the poller's own earlier
//     read — never a timestamp from another host.
//   - `ContentKeyedImporter`: a module is imported under a URL derived from
//     its content hash, so the same bytes are imported once and different
//     bytes always re-import, whatever the file's mtime says.
//   - `SettlingFileReader`: the two combined, as a scanner uses them.
// ---------------------------------------------------------------------------

import { createHash } from "node:crypto";
import { readFile } from "node:fs/promises";
import { pathToFileURL } from "node:url";

/**
 * Whether a directory entry is never content: a dot file or dot directory
 * (`.git`, `.foo.md`, an atomic writer's `.foo.md.1234.tmp`), a `*.tmp`
 * file, or an editor backup (`foo.md~`).
 */
export function isIgnoredEntryName(name: string): boolean {
  return name.startsWith(".") || name.endsWith(".tmp") || name.endsWith("~");
}

/** sha256 of `bytes` (a string is hashed as UTF-8), hex-encoded. */
export function sha256Hex(bytes: Uint8Array | string): string {
  return createHash("sha256").update(bytes).digest("hex");
}

/**
 * Per-path settle state of one poller. `observe` records what a path holds
 * now and answers whether that may be used: always during the first pass,
 * afterwards only when the previous observation of the path was the same.
 */
export class FileSettleTracker {
  private readonly last = new Map<string, string>();
  private firstPassDone = false;

  /**
   * Record `hash` as the current content of `path`. Returns whether the
   * content is settled (usable now).
   */
  observe(params: { readonly path: string; readonly hash: string }): boolean {
    const previous = this.last.get(params.path);
    this.last.set(params.path, params.hash);
    return !this.firstPassDone || previous === params.hash;
  }

  /** Forget `path`: its next observation counts as new content. */
  forget(path: string): void {
    this.last.delete(path);
  }

  /**
   * End a pass over the whole directory: paths not in `seen` are forgotten
   * (a file that comes back is new content), and the first-pass exemption
   * ends.
   */
  endPass(params: { readonly seen: ReadonlySet<string> }): void {
    for (const path of this.last.keys()) {
      if (!params.seen.has(path)) this.last.delete(path);
    }
    this.firstPassDone = true;
  }
}

export type ContentKeyedImport =
  | { readonly status: "loaded"; readonly module: Readonly<Record<string, unknown>> }
  /** The file changed while it was being imported; nothing can be said about what was loaded. */
  | { readonly status: "unstable" };

/**
 * Imports module files under a cache key derived from their content hash.
 * The runtime reads the file again when it imports, so the bytes it loads
 * can differ from the bytes that were hashed; the file is hashed once more
 * after the import and a mismatch is reported as `unstable` — and that path's
 * cache keys are retired, so a module loaded from other bytes is never
 * served for this hash later.
 */
export class ContentKeyedImporter {
  private readonly generations = new Map<string, number>();

  /** Import `absPath`, whose current bytes hash to `hash`. Rejects when the import fails. */
  async load(params: {
    readonly absPath: string;
    readonly hash: string;
  }): Promise<ContentKeyedImport> {
    const { absPath, hash } = params;
    const generation = this.generations.get(absPath) ?? 0;
    const key = generation === 0 ? hash : `${hash}.${generation}`;
    const retire = (): void => {
      this.generations.set(absPath, generation + 1);
    };
    let module: Readonly<Record<string, unknown>>;
    try {
      // The path form, not a `file:` URL: Bun keys its module cache on the
      // query of a path specifier but drops the query of a `file:` URL, which
      // would serve the first import of the file for good.
      module = await import(`${absPath}?v=${key}`);
    } catch (err) {
      // A failed import of bytes that were not the hashed ones must not be
      // remembered as this hash failing.
      if ((await hashFile(absPath)) !== hash) {
        retire();
        return { status: "unstable" };
      }
      throw err;
    }
    if ((await hashFile(absPath)) !== hash) {
      retire();
      return { status: "unstable" };
    }
    return { status: "loaded", module };
  }
}

/** Content hash of a file, or `null` when it cannot be read. */
async function hashFile(absPath: string): Promise<string | null> {
  try {
    return sha256Hex(await readFile(absPath));
  } catch {
    return null;
  }
}

export type SettledRead =
  | { readonly status: "ready"; readonly bytes: Buffer; readonly hash: string }
  /** The content changed since the previous scan (or while it was read); not used yet. */
  | { readonly status: "pending" };

export type SettledImport =
  | { readonly status: "loaded"; readonly module: Readonly<Record<string, unknown>> }
  | { readonly status: "pending" };

/**
 * File access of one scanner instance. With `settle`, it remembers each
 * file's content hash between scans and answers `pending` for content that
 * was not there on the previous scan (the first scan reads everything).
 * With `settle`, run one scan at a time and call `endScan` after each.
 */
export class SettlingFileReader {
  private readonly tracker: FileSettleTracker | null;
  private readonly importer = new ContentKeyedImporter();
  private seen = new Set<string>();

  constructor(config: { readonly settle: boolean }) {
    this.tracker = config.settle ? new FileSettleTracker() : null;
  }

  /** Read `absPath`. Rejects when the file cannot be read. */
  async read(absPath: string): Promise<SettledRead> {
    const bytes = await readFile(absPath);
    const hash = sha256Hex(bytes);
    this.seen.add(absPath);
    if (this.tracker && !this.tracker.observe({ path: absPath, hash })) {
      return { status: "pending" };
    }
    return { status: "ready", bytes, hash };
  }

  /**
   * Import the module at `absPath`. `byContent` keys the import on the
   * file's content hash (a changed file is re-imported); without it — and
   * without `settle` — the runtime's own module cache decides. Rejects when
   * the file cannot be read or imported.
   */
  async importModule(params: {
    readonly absPath: string;
    readonly byContent: boolean;
  }): Promise<SettledImport> {
    const { absPath, byContent } = params;
    if (!byContent && !this.tracker) {
      return { status: "loaded", module: await import(pathToFileURL(absPath).href) };
    }
    const read = await this.read(absPath);
    if (read.status === "pending") return read;
    if (!byContent) {
      return { status: "loaded", module: await import(pathToFileURL(absPath).href) };
    }
    const loaded = await this.importer.load({ absPath, hash: read.hash });
    if (loaded.status === "unstable") {
      this.tracker?.forget(absPath);
      return { status: "pending" };
    }
    return loaded;
  }

  /** End one scan of the whole tree. */
  endScan(): void {
    this.tracker?.endPass({ seen: this.seen });
    this.seen = new Set();
  }
}
