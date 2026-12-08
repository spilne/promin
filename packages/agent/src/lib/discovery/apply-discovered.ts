// ---------------------------------------------------------------------------
// `applyDiscovered` — reconcile what a folder scan found into a
// `VersionedRegistry`, the same way for every kind. Several scanners (one
// per replica) and operators write to the same registry, so every decision
// is made on what the registry holds now and written compare-and-set:
//
//   - A file whose text is the active version is left alone: an unchanged
//     file costs one read, no write.
//   - A file whose text is stored but not active is made active again when
//     the active version is another file-written one — a scanner with an
//     older view of the folder put its own text back. When an operator's
//     version is active, or `canAutoPromote` refuses, it keeps waiting as a
//     draft: no write, no warning, pass after pass.
//   - New text is registered as a version with `source: "file"`. It becomes
//     active when the active version is file-written (or there is none);
//     when an operator's version is active, or `canAutoPromote` refuses, it
//     waits as a draft and the pass says so once.
//   - Every write names the active version the pass read (`expectedActive`).
//     When someone else changed it in between, the entry is skipped with a
//     warning and decided again on the next pass.
//   - The id's kill switch is never written. An id an operator disabled
//     stays disabled through every edit of its file.
//   - Whether an entry is file-managed is stored, not tracked per process:
//     its active version's `source` is `"file"` (`list({ source: "file" })`).
//   - `sync` removes entries whose file is gone — but only versions the
//     scanner wrote (`source: "file"`). Operator-authored versions are never
//     deleted, and nothing is deleted at all when the scan could not read
//     every file (`complete: false`): a file that failed to import is not a
//     file that was removed. With `syncMisses`, an id is removed only after
//     it was missing from several complete scans in a row, so one stale or
//     half-replaced directory listing removes nothing. A disabled entry whose
//     every version is file-written is kept: removing its last version would
//     drop the kill switch, and the file coming back would re-enable it.
//
// A version an operator promoted and a version a scanner promoted look the
// same in the registry. Rolling back to an earlier *file-written* version is
// therefore undone by the next pass while the file still holds the newer
// text; to pin a version, publish it as an operator version or guard the id
// with `canAutoPromote`.
// ---------------------------------------------------------------------------

import { bodyOf, contentHash, prepareRegister } from "../versioned-registry/store-helpers.ts";
import {
  isRegistryConflict,
  isRegistryInputError,
  isRegistryNotFound,
  listAllVersioned,
  type RegisterVersionInput,
  type Versioned,
  type VersionedRegistry,
  type VersionTrust,
} from "../versioned-registry/types.ts";

/** `source` of every version a scanner writes. */
export const FILE_SOURCE = "file";

/** Sync removals a scan loop makes by default only after this many misses in a row. */
export const DEFAULT_SYNC_AFTER_MISSES = 3;

/**
 * State a scan loop keeps between passes so `sync` can tell a removed file
 * from one stale directory listing. A plain object: create it once per loop
 * (`{ counts: new Map(), threshold: 3 }`) and pass the same one to every
 * pass.
 */
export interface SyncMissTracking {
  /** Complete scans in a row each id has been missing from. Updated by `applyDiscovered`. */
  readonly counts: Map<string, number>;
  /** Complete scans in a row an id must be missing from before it is removed. */
  readonly threshold: number;
}

export interface ApplyDiscoveredParams<TBody, TFilter, TInput> {
  readonly registry: VersionedRegistry<TBody, TFilter, TInput>;
  readonly discovered: ReadonlyArray<RegisterVersionInput<TInput>>;
  /** Remove entries whose file is gone (scanner-written versions only). Default `false`. */
  readonly sync?: boolean;
  /**
   * Whether the scan read every file. `false` skips `sync` deletes for this
   * pass. Default `true`.
   */
  readonly complete?: boolean;
  /**
   * Miss counts kept across passes: `sync` then removes an id only once it
   * was missing from `threshold` complete scans in a row. Omitted (a
   * one-shot call): an id missing from this scan is removed at once.
   */
  readonly syncMisses?: SyncMissTracking;
  /** Only touch ids with this prefix. */
  readonly idPrefix?: string;
  /**
   * `source` this pass writes and owns. Default `FILE_SOURCE`. Code-defined
   * entries (`"code"`) reconcile the same way, and `sync` only ever removes
   * versions with this source.
   */
  readonly source?: string;
  /** Review state of versions this pass creates. Default `"trusted"`. */
  readonly trust?: VersionTrust;
  /** Called before a changed entry is registered (e.g. to warn about missing env). */
  readonly beforeRegister?: (input: RegisterVersionInput<TInput>) => void;
  /** Called with the stored version that already holds the scanned body. */
  readonly onUnchanged?: (entry: Versioned<TBody>) => Promise<void>;
  /**
   * Whether the file's version of `id` may replace another file-written
   * active version, e.g. `false` while the id has a promotion gate. A
   * refused version waits as a draft (with a warning when it is first
   * stored) and becomes active on the first pass that is allowed to.
   * Default: always.
   */
  readonly canAutoPromote?: (params: { readonly id: string }) => boolean | Promise<boolean>;
}

export interface ApplyDiscoveredResult {
  /** Every id the scan found (changed or not) — the file-managed set. */
  readonly upserted: string[];
  /** Ids that did not exist before this pass. */
  readonly added: string[];
  /** Ids this pass wrote: a new file version was stored, or the file's version was made active. */
  readonly changed: string[];
  /** Ids removed by `sync`. */
  readonly deleted: string[];
  /** Entries that could not be applied (e.g. a pinned version whose body changed). */
  readonly warnings: string[];
}

export async function applyDiscovered<TBody, TFilter, TInput>(
  params: ApplyDiscoveredParams<TBody, TFilter, TInput>,
): Promise<ApplyDiscoveredResult> {
  const { registry, idPrefix } = params;
  const kindName = registry.kind.name;
  const source = params.source ?? FILE_SOURCE;
  const inScope = (id: string): boolean => idPrefix === undefined || id.startsWith(idPrefix);
  const mayPromote = async (id: string): Promise<boolean> =>
    params.canAutoPromote === undefined || (await params.canAutoPromote({ id }));
  const upserted: string[] = [];
  const added: string[] = [];
  const changed: string[] = [];
  const deleted: string[] = [];
  const warnings: string[] = [];

  for (const input of params.discovered) {
    if (!inScope(input.id)) continue;
    upserted.push(input.id);
    const versions = await registry.versions({ id: input.id });
    const active = versions.find((v) => v.active) ?? null;
    try {
      const stored = findStored({ registry, versions, active, input, source });
      if (stored) {
        // The text is stored but another file-written version is active: a
        // scanner that read older text put its own version back. The folder
        // holds this text now, so its version is the one to be active.
        if (
          !stored.active &&
          active !== null &&
          active.source === source &&
          (await mayPromote(input.id))
        ) {
          await registry.promote({
            id: input.id,
            version: stored.version,
            expectedActive: active.version,
          });
          changed.push(input.id);
        }
        await params.onUnchanged?.(stored);
        continue;
      }
      params.beforeRegister?.(input);
      // A file edit replaces what a file published. A version an operator
      // authored stays active; the file's new text waits as a draft.
      const fileOwnsActive = active === null || active.source === source;
      const gated = active !== null && fileOwnsActive && !(await mayPromote(input.id));
      const promote = fileOwnsActive && !gated;
      const written = await registry.register({
        ...input,
        // Registry state is the scanner's to set, never the file's. The
        // write applies only while the active version is the one read above.
        expectedActive: active?.version ?? null,
        enabled: undefined,
        source,
        trust: params.trust ?? "trusted",
        promote,
      });
      if (gated) {
        warnings.push(
          `${kindName} "${input.id}": the file changed; ${written.version} waits as a ` +
            `draft because a promotion gate guards "${input.id}" (${active.version} stays active)`,
        );
      } else if (!promote && active !== null) {
        warnings.push(
          `${kindName} "${input.id}": the file changed; ${written.version} waits as a ` +
            `draft because an operator made ${active.version} active`,
        );
      }
    } catch (err) {
      if (isRegistryConflict(err) && err.code === "active_mismatch") {
        // Someone promoted, registered or removed a version between the
        // read and the write. Nothing was written; the next pass decides
        // again on what is active then.
        warnings.push(
          `${kindName} "${input.id}": the active version changed during the scan ` +
            `(read ${String(err.version)}, found ${String(err.actual)}); skipped, decided again on the next scan`,
        );
        continue;
      }
      if (isRegistryNotFound(err)) {
        warnings.push(
          `${kindName} "${input.id}": ${err.message} (removed during the scan); skipped, decided again on the next scan`,
        );
        continue;
      }
      // One bad file (a changed body under a pinned version, an invalid
      // version label) is reported; it does not stop the pass.
      if (!isRegistryConflict(err) && !isRegistryInputError(err)) throw err;
      warnings.push(`${kindName} "${input.id}": ${err.message}`);
      continue;
    }
    changed.push(input.id);
    if (!active) added.push(input.id);
  }

  if (params.sync) {
    const discovered = new Set(params.discovered.map((d) => d.id));
    const misses = params.syncMisses;
    // An id the scan found is not missing, whatever else the scan could not read.
    if (misses) for (const id of discovered) misses.counts.delete(id);
    if (params.complete !== false) {
      const missing = new Set<string>();
      for (const entry of await listAllVersioned({ registry })) {
        if (!inScope(entry.id) || discovered.has(entry.id)) continue;
        const all = await registry.versions({ id: entry.id });
        const fileVersions = all.filter((v) => v.source === source);
        if (fileVersions.length === 0) continue;
        missing.add(entry.id);
        if (misses) {
          const count = (misses.counts.get(entry.id) ?? 0) + 1;
          if (count < misses.threshold) {
            misses.counts.set(entry.id, count);
            continue;
          }
        }
        for (const version of fileVersions) {
          await registry.unregister({ id: entry.id, version: version.version });
        }
        misses?.counts.delete(entry.id);
        deleted.push(entry.id);
      }
      if (misses) {
        for (const id of misses.counts.keys()) {
          if (inScope(id) && !missing.has(id)) misses.counts.delete(id);
        }
      }
    }
  }

  return { upserted, added, changed, deleted, warnings };
}

/**
 * The live version that already holds the scanned body, if any: the version
 * the file pins when it pins one, else the active version, else the latest
 * one with that body (the one `register` would reuse).
 */
function findStored<TBody, TFilter, TInput>(params: {
  readonly registry: VersionedRegistry<TBody, TFilter, TInput>;
  readonly versions: ReadonlyArray<Versioned<TBody>>;
  readonly active: Versioned<TBody> | null;
  readonly input: RegisterVersionInput<TInput>;
  readonly source: string;
}): Versioned<TBody> | undefined {
  const { versions, active, input, source } = params;
  const hash = prepareRegister({ kind: params.registry.kind, input }).hash;
  const matching = versions.filter((v) => contentHash(bodyOf(v)) === hash);
  const activeMatch = active !== null && matching.includes(active) ? active : undefined;
  if (input.version === undefined) return activeMatch ?? matching.at(-1);
  // A pinned label names its own version. Text that is already active, or
  // what the scanner last wrote, under another label is not stored again.
  const lastFile = versions.findLast((v) => v.source === source);
  return (
    matching.find((v) => v.version === input.version) ??
    activeMatch ??
    (lastFile !== undefined && matching.includes(lastFile) ? lastFile : undefined)
  );
}
