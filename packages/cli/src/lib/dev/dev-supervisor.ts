// ---------------------------------------------------------------------------
// The `promin dev` reload loop: run the project host as a child process and
// replace it whenever a project file changes.
//
// Restarting the process — rather than re-importing changed modules into a
// live one — is what makes every edit visible: the runtime's module cache
// keeps the first import of a file and of everything it imports, so a
// cache-busting query on the changed file alone still serves stale
// dependencies (an agent recipe importing a shared prompt module, a
// workflow importing a helper). A fresh process imports the project from
// disk, applies changed recipes to the persistent SQLite registries, and
// registers new and edited workflows, tools, skills and eval suites alike.
//
// Change events are debounced, so an editor's save burst (or a `git
// checkout`) restarts once. A host that crashes is not restarted until the
// next change: restarting a broken file in a loop helps nobody.
// ---------------------------------------------------------------------------

import { watch as watchFs } from "node:fs";
import path from "node:path";
import { SystemWallClock, type TimerHandle, type WallClock } from "@promin/workflow";

/** A running host process. */
export interface HostProcess {
  /** Resolves with the exit code (`null` when killed by a signal). */
  readonly exited: Promise<number | null>;
  kill(signal: "SIGTERM" | "SIGKILL"): void;
}

/** Starts a host process. `generation` counts restarts, from 0. */
export type SpawnHost = (params: { readonly generation: number }) => HostProcess;

/** Watches `dir` recursively; `onChange` gets each changed path relative to `dir`. */
export type ProjectWatcher = (params: {
  readonly dir: string;
  readonly onChange: (relativePath: string) => void;
  readonly onError: (err: unknown) => void;
}) => { close(): void };

export interface DevSupervisorLogger {
  info(message: string): void;
  warn(message: string): void;
}

export interface DevSupervisorConfig {
  /** Project root to watch. */
  readonly root: string;
  readonly spawnHost: SpawnHost;
  /** Whether a change to `relativePath` restarts the host. Default: `isWatchedPath` with no extra ignores. */
  readonly shouldRestart?: (relativePath: string) => boolean;
  /** File watcher. Default: recursive `fs.watch`. */
  readonly watcher?: ProjectWatcher;
  /** Quiet period after the last change before restarting, in ms. Default: 150. */
  readonly debounceMs?: number;
  /** How long a stopping host may take before it is killed, in ms. Default: 15 000. */
  readonly stopTimeoutMs?: number;
  /** Time source for the debounce and the stop timeout. Default: `SystemWallClock`. */
  readonly clock?: WallClock;
  readonly logger?: DevSupervisorLogger;
}

export interface DevSupervisor {
  /** How many times the host was restarted for a change. */
  readonly restarts: number;
  /** Stop watching and stop the host. Idempotent; resolves once the host exited. */
  stop(): Promise<void>;
}

const MODULE_EXTENSIONS = new Set([".ts", ".tsx", ".mts", ".js", ".mjs", ".json", ".md"]);
const IGNORED_SEGMENTS = new Set(["node_modules", "dist", "coverage"]);

/**
 * Whether a change to `relativePath` (relative to the project root) should
 * restart the host: module, JSON and Markdown files, outside dot
 * directories (`.promin`, `.git`), `node_modules`, `dist` and every prefix
 * in `ignore` (e.g. a data directory configured outside a dot directory).
 */
export function isWatchedPath(params: {
  readonly relativePath: string;
  readonly ignore?: ReadonlyArray<string>;
}): boolean {
  const normalized = params.relativePath.split(path.sep).join("/");
  if (normalized === "" || normalized.startsWith("../")) return false;
  const segments = normalized.split("/");
  if (segments.some((s) => s.startsWith(".") || IGNORED_SEGMENTS.has(s) || s.endsWith("~"))) {
    return false;
  }
  for (const prefix of params.ignore ?? []) {
    const p = prefix.split(path.sep).join("/").replace(/\/+$/, "");
    if (p !== "" && (normalized === p || normalized.startsWith(`${p}/`))) return false;
  }
  return MODULE_EXTENSIONS.has(path.extname(normalized));
}

const fsWatcher: ProjectWatcher = ({ dir, onChange, onError }) => {
  const watcher = watchFs(dir, { recursive: true }, (_event, filename) => {
    if (typeof filename === "string" && filename.length > 0) onChange(filename);
  });
  watcher.on("error", onError);
  return { close: () => watcher.close() };
};

/** Start the host and restart it on every (debounced) project change. */
export function startDevSupervisor(config: DevSupervisorConfig): DevSupervisor {
  const clock = config.clock ?? SystemWallClock;
  const debounceMs = config.debounceMs ?? 150;
  const stopTimeoutMs = config.stopTimeoutMs ?? 15_000;
  const logger = config.logger ?? {
    info: (m: string) => console.log(`[promin] ${m}`),
    warn: (m: string) => console.warn(`[promin] ${m}`),
  };
  const shouldRestart =
    config.shouldRestart ?? ((relativePath: string) => isWatchedPath({ relativePath }));

  let generation = 0;
  let restarts = 0;
  let child: HostProcess | null = null;
  let stopping: Promise<void> | null = null;
  let restarting: Promise<void> | null = null;
  let pendingRestart = false;
  let debounce: TimerHandle | null = null;
  const changed = new Set<string>();

  function spawn(): void {
    const proc = config.spawnHost({ generation });
    generation += 1;
    child = proc;
    void proc.exited.then((code) => {
      if (child !== proc) return;
      child = null;
      if (stopping || restarting) return;
      logger.warn(
        `host exited${code === null ? "" : ` with code ${code}`}; ` +
          `fix the error and save a file to restart`,
      );
    });
  }

  /** Stop `proc`: SIGTERM, then SIGKILL after `stopTimeoutMs`. */
  async function terminate(proc: HostProcess): Promise<void> {
    proc.kill("SIGTERM");
    let timer: TimerHandle | undefined;
    const killed = new Promise<"timeout">((resolve) => {
      timer = clock.setTimeout(() => resolve("timeout"), stopTimeoutMs);
    });
    const outcome = await Promise.race([proc.exited.then(() => "exited" as const), killed]);
    timer?.clear();
    if (outcome === "timeout") {
      logger.warn(`host did not stop within ${stopTimeoutMs}ms; killing it`);
      proc.kill("SIGKILL");
      await proc.exited;
    }
  }

  async function restart(): Promise<void> {
    const files = [...changed].sort();
    changed.clear();
    const shown = files.slice(0, 3).join(", ") + (files.length > 3 ? `, +${files.length - 3}` : "");
    logger.info(`changed: ${shown} — restarting`);
    const current = child;
    if (current) await terminate(current);
    if (stopping) return;
    restarts += 1;
    spawn();
  }

  function requestRestart(): void {
    if (stopping) return;
    if (restarting) {
      pendingRestart = true;
      return;
    }
    restarting = restart().finally(() => {
      restarting = null;
      if (pendingRestart && !stopping) {
        pendingRestart = false;
        requestRestart();
      }
    });
  }

  const watching = (config.watcher ?? fsWatcher)({
    dir: config.root,
    onChange: (relativePath) => {
      if (stopping || !shouldRestart(relativePath)) return;
      changed.add(relativePath.split(path.sep).join("/"));
      debounce?.clear();
      debounce = clock.setTimeout(() => {
        debounce = null;
        requestRestart();
      }, debounceMs);
    },
    onError: (err) =>
      logger.warn(`watch error: ${err instanceof Error ? err.message : String(err)}`),
  });

  spawn();

  return {
    get restarts() {
      return restarts;
    },
    stop() {
      stopping ??= (async () => {
        watching.close();
        debounce?.clear();
        debounce = null;
        await restarting;
        const current = child;
        if (current) await terminate(current);
      })();
      return stopping;
    },
  };
}
