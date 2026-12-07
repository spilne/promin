// ---------------------------------------------------------------------------
// `startModuleDirSync` — keep a set of imported modules equal to the module
// files in a directory. The engine behind `createFileToolRegistry` and
// `createFileModelCatalog`.
//
// Two triggers, one reconcile path:
//
//   - A poll every `pollIntervalMs` lists the directory and reconciles every
//     file. This is what makes replicas that share a network filesystem
//     converge: change notifications do not cross hosts.
//   - A file-watcher event reconciles the files it names right away, and
//     once more a moment later. On a local disk that keeps hot reload fast.
//
// What a reconcile does with a file:
//
//   - New or changed content is imported only once the same content hash was
//     read twice in a row (see `FileSettleTracker`), so a module caught
//     mid-write is never executed. The first pass (boot) imports everything.
//   - The import is keyed on the content hash: unchanged bytes are never
//     imported again, changed bytes always are.
//   - A file that is gone is unloaded once two reads in a row found it gone,
//     so one stale directory listing unloads nothing.
//   - Dot entries, `*.tmp` and `*~` files are never modules.
//
// A pass that cannot list the directory changes nothing.
// ---------------------------------------------------------------------------

import { watch as watchFs } from "node:fs";
import { readdir, readFile } from "node:fs/promises";
import { extname, join, sep } from "node:path";
import type { TimerHandle, WallClock } from "@promin/workflow";
import {
  ContentKeyedImporter,
  FileSettleTracker,
  isIgnoredEntryName,
  sha256Hex,
} from "./file-settle.ts";

/** What one reconcile pass did, as absolute file paths. */
export interface FileReconcileResult {
  /** Files whose module was imported (new, or changed content). */
  readonly loaded: string[];
  /** Files that are gone and were unloaded. */
  readonly unloaded: string[];
  /** Files whose content (or absence) was read for the first time; applied once read again unchanged. */
  readonly pending: string[];
}

/** Starts watching `dir`; `onEvent` gets the changed path relative to `dir`, or `null` when unknown. */
export type DirWatcher = (params: {
  readonly dir: string;
  readonly recursive: boolean;
  readonly onEvent: (relativePath: string | null) => void;
  readonly onError: (err: unknown) => void;
}) => { close(): void };

export interface ModuleDirSyncConfig {
  readonly dir: string;
  /** Include subdirectories. */
  readonly recursive: boolean;
  /** File extensions (with the dot) that are modules. */
  readonly extensions: ReadonlySet<string>;
  /** React to file-watcher events. */
  readonly watch: boolean;
  /** Poll interval in ms; `0` disables polling. */
  readonly pollIntervalMs: number;
  /** Source of the poll and settle timers. */
  readonly clock: WallClock;
  /** A file's module was imported: its first load, or its content changed. */
  readonly onModule: (params: {
    readonly filePath: string;
    readonly module: Readonly<Record<string, unknown>>;
  }) => void;
  /** A file that was loaded (or failed to load) is gone. */
  readonly onRemoved: (params: { readonly filePath: string }) => void;
  /** A file could not be read or imported, or the directory could not be listed or watched. */
  readonly onError: (file: string, error: unknown) => void;
  /** Called after every reconcile pass, including the first. */
  readonly onReconcile?: (result: FileReconcileResult) => void;
  /** File watcher. Default: `fs.watch`. */
  readonly watcher?: DirWatcher;
}

export interface ModuleDirSync {
  /** Stop polling and watching. Idempotent. */
  close(): void;
}

/** Default poll interval of the file tool registry and the file model catalog. */
export const DEFAULT_MODULE_POLL_INTERVAL_MS = 5_000;

/** How long after a watcher event its files are read again to see whether they settled. */
const WATCH_SETTLE_MS = 200;

/** Stands in for a content hash when the file does not exist. */
const MISSING = "missing";

/**
 * The poll interval a `{ watch, pollIntervalMs }` config asks for: `0` or
 * `false` disables polling; unset, a watching registry polls every 5 s and
 * one with `watch: false` (loaded once, never reloaded) does not poll.
 */
export function resolvePollIntervalMs(config: {
  readonly watch?: boolean;
  readonly pollIntervalMs?: number | false;
}): number {
  if (config.pollIntervalMs === false) return 0;
  if (config.pollIntervalMs !== undefined) return Math.max(0, config.pollIntervalMs);
  return config.watch === false ? 0 : DEFAULT_MODULE_POLL_INTERVAL_MS;
}

/**
 * Load every module file in `config.dir`, then keep the loaded set in step
 * with the directory. Resolves after the first pass; rejects when the
 * directory cannot be listed then.
 */
export async function startModuleDirSync(config: ModuleDirSyncConfig): Promise<ModuleDirSync> {
  const tracker = new FileSettleTracker();
  const importer = new ContentKeyedImporter();
  /** Per file: the content hash last handed to `import` (loaded or failed). */
  const applied = new Map<string, string>();
  let closed = false;
  let running = false;
  let queuedFull = false;
  const queuedPaths = new Set<string>();
  let recheck: TimerHandle | null = null;
  const recheckPaths = new Set<string>();

  function isModulePath(relativePath: string): boolean {
    if (!config.extensions.has(extname(relativePath))) return false;
    return !relativePath.split(sep).some((segment) => isIgnoredEntryName(segment));
  }

  async function listModuleFiles(): Promise<string[]> {
    const entries = await readdir(config.dir, { recursive: config.recursive });
    return entries.filter(isModulePath).map((entry) => join(config.dir, entry));
  }

  /** Content hash of `filePath`, `MISSING` when it does not exist, `null` when it is not a readable file. */
  async function currentHash(filePath: string): Promise<string | null> {
    try {
      return sha256Hex(await readFile(filePath));
    } catch (err) {
      const code = (err as NodeJS.ErrnoException | undefined)?.code;
      if (code === "ENOENT" || code === "ENOTDIR") return MISSING;
      // A directory that happens to carry a module extension is not a module.
      if (code !== "EISDIR") config.onError(filePath, err);
      return null;
    }
  }

  async function reconcileFile(params: {
    readonly filePath: string;
    readonly result: FileReconcileResult;
  }): Promise<void> {
    const { filePath, result } = params;
    const hash = await currentHash(filePath);
    if (hash === null || closed) return;
    const settled = tracker.observe({ path: filePath, hash });
    if (hash === MISSING) {
      if (!applied.has(filePath)) {
        tracker.forget(filePath);
      } else if (!settled) {
        result.pending.push(filePath);
      } else {
        applied.delete(filePath);
        tracker.forget(filePath);
        config.onRemoved({ filePath });
        result.unloaded.push(filePath);
      }
      return;
    }
    if (applied.get(filePath) === hash) return;
    if (!settled) {
      result.pending.push(filePath);
      return;
    }
    try {
      const loaded = await importer.load({ absPath: filePath, hash });
      if (closed) return;
      if (loaded.status === "unstable") {
        tracker.forget(filePath);
        result.pending.push(filePath);
        return;
      }
      applied.set(filePath, hash);
      config.onModule({ filePath, module: loaded.module });
      result.loaded.push(filePath);
    } catch (err) {
      if (closed) return;
      // These bytes do not import; they are not tried again until they change.
      applied.set(filePath, hash);
      config.onError(filePath, err);
    }
  }

  /** One pass over the whole directory (`paths` unset) or over the named files. */
  async function pass(params: { readonly paths?: ReadonlySet<string> }): Promise<void> {
    const result: FileReconcileResult = { loaded: [], unloaded: [], pending: [] };
    const targets = new Set<string>(params.paths);
    if (params.paths === undefined) {
      for (const filePath of await listModuleFiles()) targets.add(filePath);
      // Files that were loaded and are no longer listed are read as missing.
      for (const filePath of applied.keys()) targets.add(filePath);
    }
    await Promise.all([...targets].map((filePath) => reconcileFile({ filePath, result })));
    if (closed) return;
    if (params.paths === undefined) {
      tracker.endPass({ seen: targets });
    } else if (result.pending.length > 0) {
      // A watcher event is not followed by another one once the file is
      // complete, so look again shortly.
      for (const filePath of result.pending) recheckPaths.add(filePath);
      scheduleRecheck();
    }
    config.onReconcile?.(result);
  }

  function scheduleRecheck(): void {
    if (recheck !== null || closed) return;
    recheck = config.clock.setTimeout(() => {
      recheck = null;
      const paths = [...recheckPaths];
      recheckPaths.clear();
      request({ paths });
    }, WATCH_SETTLE_MS);
    recheck.unref?.();
  }

  /** Queue a pass; passes run one at a time. */
  function request(params: { readonly paths?: ReadonlyArray<string> }): void {
    if (closed) return;
    if (params.paths === undefined) queuedFull = true;
    else for (const filePath of params.paths) queuedPaths.add(filePath);
    if (running) return;
    running = true;
    void drain();
  }

  async function drain(): Promise<void> {
    try {
      while (!closed && (queuedFull || queuedPaths.size > 0)) {
        const paths = queuedFull ? undefined : new Set(queuedPaths);
        queuedFull = false;
        queuedPaths.clear();
        try {
          await pass(paths === undefined ? {} : { paths });
        } catch (err) {
          // The directory could not be listed: nothing is loaded or unloaded.
          if (!closed) reportError(config.dir, err);
        }
      }
    } finally {
      running = false;
    }
  }

  function reportError(file: string, err: unknown): void {
    try {
      config.onError(file, err);
    } catch {
      // A throwing error hook must not turn into an unhandled rejection.
    }
  }

  // First pass: everything in the directory is loaded before this resolves.
  await pass({});

  let poll: TimerHandle | null = null;
  if (config.pollIntervalMs > 0) {
    poll = config.clock.setInterval(() => request({}), config.pollIntervalMs);
    poll.unref?.();
  }

  let watching: { close(): void } | null = null;
  if (config.watch) {
    try {
      watching = (config.watcher ?? fsWatcher)({
        dir: config.dir,
        recursive: config.recursive,
        onEvent: (relativePath) => {
          if (relativePath === null) {
            // An event that names no file. The next poll covers it; without
            // polling, look at everything now.
            if (config.pollIntervalMs === 0) request({});
          } else if (isModulePath(relativePath)) {
            request({ paths: [join(config.dir, relativePath)] });
          }
        },
        onError: (err) => reportError(config.dir, err),
      });
    } catch (err) {
      // No watcher on this filesystem: polling still reconciles.
      reportError(config.dir, err);
    }
  }

  return {
    close() {
      if (closed) return;
      closed = true;
      poll?.clear();
      recheck?.clear();
      watching?.close();
    },
  };
}

const fsWatcher: DirWatcher = ({ dir, recursive, onEvent, onError }) => {
  const watcher = watchFs(dir, { recursive }, (_event, filename) => {
    onEvent(typeof filename === "string" && filename.length > 0 ? filename : null);
  });
  watcher.on("error", onError);
  return { close: () => watcher.close() };
};
