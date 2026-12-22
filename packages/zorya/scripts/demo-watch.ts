import { watch as fsWatch, type FSWatcher, existsSync } from "node:fs";
import path from "node:path";
import { SystemWallClock, type TimerHandle, type WallClock } from "@promin/workflow";

const workspaceRoot = path.resolve(import.meta.dir, "../../..");
const sourceRoots = [
  "packages/zorya/src",
  "packages/zorya/examples",
  "examples",
  "packages/agent/src",
  "packages/evals/src",
  "packages/workflow/src",
  "packages/workflow-remote/src",
  "packages/data/src",
  "packages/data-agent-tools/src",
  "packages/postgres/src",
  "packages/sqlite/src",
  "packages/zorya-client/src",
];
const ignoredSegments = new Set([
  ".git",
  "node_modules",
  "dist",
  "dist-spec",
  "dist-examples",
  "target",
]);

export interface WatchDemoSourcesOptions {
  onChange: (filename: string) => void;
  /** Roots to watch, relative to workspaceRoot by default or absolute. */
  roots?: string[];
  /** Coalesces bursts of filesystem events into one callback. */
  debounceMs?: number;
  /** Base for relative roots; useful for isolated tests. */
  workspaceRoot?: string;
  /** Time source of the debounce. Default: `SystemWallClock`. */
  clock?: WallClock;
}

/** Watch server/demo source trees and report changed file paths. */
export function watchDemoSources(options: WatchDemoSourcesOptions): () => void {
  const { onChange, clock = SystemWallClock } = options;
  const base = path.resolve(options.workspaceRoot ?? workspaceRoot);
  const roots = (options.roots ?? sourceRoots).map((root) => path.resolve(base, root));
  const debounceMs = options.debounceMs ?? 80;
  const watchers: FSWatcher[] = [];
  let timer: TimerHandle | undefined;
  let stopped = false;
  let pendingFilename: string | undefined;

  const flush = () => {
    timer = undefined;
    if (!stopped && pendingFilename) onChange(pendingFilename);
    pendingFilename = undefined;
  };

  for (const root of roots) {
    if (!existsSync(root)) continue;
    try {
      const watcher = fsWatch(root, { recursive: true }, (_event, filename) => {
        if (!filename || stopped) return;
        const relative = path.relative(root, path.resolve(root, String(filename)));
        if (relative.startsWith("..") || path.isAbsolute(relative)) return;
        if (relative.split(path.sep).some((segment) => ignoredSegments.has(segment))) return;
        if (!/\.[cm]?[jt]sx?$/.test(relative)) return;
        const file = path.join(path.relative(base, root), relative);
        if (file.startsWith(path.join("packages", "zorya", "src", "ui") + path.sep)) return;
        pendingFilename = file;
        timer?.clear();
        timer = clock.setTimeout(flush, debounceMs);
      });
      // Watch roots can disappear during a rebuild or exceed OS watcher limits.
      watcher.on("error", (error) => {
        console.warn("[zorya] watcher failed", root, error);
        watcher.close();
      });
      watchers.push(watcher);
    } catch (error) {
      console.warn("[zorya] cannot watch", root, error);
    }
  }

  return () => {
    stopped = true;
    timer?.clear();
    for (const watcher of watchers) watcher.close();
  };
}
