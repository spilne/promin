// ---------------------------------------------------------------------------
// `createFileModelCatalog` — load `ModelCatalogItem`s from a directory of
// .ts/.js files and (optionally) hot-reload them. Mirrors
// `createFileToolRegistry` in `lib/tool-registry.ts` so operators get a
// single mental model: "drop a file in, the platform sees it."
//
// Each file default-exports one ModelCatalogItem. Subdirectories are
// scanned recursively (configurable). The catalog follows the directory
// through a file watcher and a poll that share one reconcile path
// (`startModuleDirSync`): a changed file is re-imported under its content
// hash so the next `get(provider, id)` returns the new shape, and a removed
// file's item is dropped. Dot files, `*.tmp` and `*~` files are ignored.
// ---------------------------------------------------------------------------

import { SystemWallClock, type WallClock } from "@promin/workflow";
import {
  resolvePollIntervalMs,
  startModuleDirSync,
  type FileReconcileResult,
} from "../discovery/module-dir-sync.ts";
import {
  type ModelCatalog,
  type ModelCatalogItem,
  type SerializedModelCatalogItem,
} from "./model-catalog.ts";

export interface FileModelCatalogConfig {
  /** Directory to scan and watch for model files. */
  dir: string;
  /**
   * Set to false to disable file watching after initial load. Default: true.
   * With `false` and no `pollIntervalMs`, the models are loaded once and
   * never reloaded.
   */
  watch?: boolean;
  /**
   * How often, in ms, the directory is listed and reconciled with the
   * loaded models: new files are loaded, files whose content changed are
   * reloaded, removed files are unloaded. This — not the file watcher — is
   * what picks up a file written through another host on a shared network
   * filesystem. Default: `5_000` while `watch` is on. `0` or `false`
   * disables polling.
   */
  pollIntervalMs?: number | false;
  /** Source of the poll timer. Default: `SystemWallClock`. Tests pass a `FakeWallClock`. */
  clock?: WallClock;
  /** Scan subdirectories recursively. Default: true. */
  recursive?: boolean;
  onLoad?: (provider: string, id: string) => void;
  onUnload?: (provider: string, id: string) => void;
  onError?: (file: string, error: unknown) => void;
  /**
   * Called after every pass over the directory (the initial load, each
   * poll, each file-watcher event) with the files it loaded, unloaded and
   * left `pending` — read for the first time with this content, applied
   * once read again unchanged.
   */
  onReconcile?: (result: FileReconcileResult) => void;
}

const MODEL_EXTENSIONS = new Set([".ts", ".js"]);

function keyOf(provider: string, id: string): string {
  return `${provider}::${id}`;
}

/**
 * Load `ModelCatalogItem`s from a directory and watch for changes.
 *
 * File contract:
 * ```ts
 * // models/anthropic-sonnet.ts
 * import { anthropic } from "@promin/agent";
 * import type { ModelCatalogItem } from "@promin/agent";
 *
 * const item: ModelCatalogItem = {
 *   provider: "anthropic",
 *   id: "claude-sonnet-4-6",
 *   displayName: "Claude Sonnet 4.6",
 *   contextLimit: 200_000,
 *   capabilities: ["chat", "tools", "vision", "thinking"],
 *   costTier: "mid",
 *   llm: anthropic("claude-sonnet-4-6"),
 * };
 * export default item;
 * ```
 *
 * Hot-reload: `watch: true` (the default) re-imports a file when its content
 * changed — after a file-watcher event on this host, and on the next polls
 * (`pollIntervalMs`) for a file written through another host on a shared
 * filesystem. A file is imported only after its content was read twice
 * unchanged (the initial load reads everything at once) and unloaded only
 * after two reads in a row found it gone.
 * The catalog's `get` always returns the latest snapshot, so an in-flight
 * agent that's already resolved its LLM keeps the OLD instance until its
 * next resolve — same staleness window as the tool registry.
 */
export async function createFileModelCatalog(
  config: FileModelCatalogConfig,
): Promise<ModelCatalog & { close: () => void }> {
  const items = new Map<string, ModelCatalogItem>();
  const fileToKey = new Map<string, string>();

  function loadModule(params: {
    readonly filePath: string;
    readonly module: Readonly<Record<string, unknown>>;
  }): void {
    const { filePath } = params;
    const item = params.module["default"] as ModelCatalogItem | undefined;
    if (!item || typeof item.provider !== "string" || typeof item.id !== "string" || !item.llm) {
      config.onError?.(
        filePath,
        new Error("Model file must default-export a ModelCatalogItem with provider, id, and llm"),
      );
      return;
    }
    const key = keyOf(item.provider, item.id);
    const prev = fileToKey.get(filePath);
    // File renamed / file's exported (provider,id) changed: drop the old
    // key first so we don't leave a stale entry in the catalog.
    if (prev && prev !== key) {
      const old = items.get(prev);
      items.delete(prev);
      if (old) config.onUnload?.(old.provider, old.id);
    }
    items.set(key, item);
    fileToKey.set(filePath, key);
    config.onLoad?.(item.provider, item.id);
  }

  function unloadFile(filePath: string): void {
    const key = fileToKey.get(filePath);
    if (!key) return;
    const item = items.get(key);
    items.delete(key);
    fileToKey.delete(filePath);
    if (item) config.onUnload?.(item.provider, item.id);
  }

  // Resolves once every model file in the directory is loaded.
  const sync = await startModuleDirSync({
    dir: config.dir,
    recursive: config.recursive !== false,
    extensions: MODEL_EXTENSIONS,
    watch: config.watch !== false,
    pollIntervalMs: resolvePollIntervalMs(config),
    clock: config.clock ?? SystemWallClock,
    onModule: loadModule,
    onRemoved: ({ filePath }) => unloadFile(filePath),
    onError: (file, error) => config.onError?.(file, error),
    ...(config.onReconcile !== undefined && { onReconcile: config.onReconcile }),
  });

  return {
    get(provider: string, id: string): ModelCatalogItem | undefined {
      return items.get(keyOf(provider, id));
    },
    list(): ModelCatalogItem[] {
      return Array.from(items.values());
    },
    serialize(): SerializedModelCatalogItem[] {
      return Array.from(items.values()).map((item) => {
        const { llm: _llm, ...rest } = item;
        void _llm;
        return rest;
      });
    },
    close(): void {
      sync.close();
      items.clear();
      fileToKey.clear();
    },
  };
}
