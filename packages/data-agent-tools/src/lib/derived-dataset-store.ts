import type { QuerySpec } from "./query-spec.ts";

/**
 * How a derived dataset is rebuilt: the recorded plan, never its rows.
 *
 * - `query` — `spec` applied to the dataset named in `spec.dataset` (and
 *   `spec.join.dataset`), as `query_dataset` ran it.
 * - `sql` — a validated read-only SQL query over registered datasets, as
 *   `sql_query` ran it.
 */
export type DerivedDatasetRecipe =
  | { readonly kind: "query"; readonly spec: QuerySpec }
  | { readonly kind: "sql"; readonly sql: string };

/** A dataset a tool call derived, recorded so later calls can chain on it. */
export interface DerivedDatasetRecord {
  /** Handle id the model refers to, e.g. `r_3f9a2c1b7e04`. */
  readonly id: string;
  /** One-line summary of how it was derived, shown in `list_datasets`. */
  readonly description: string;
  /** Output columns, in order. */
  readonly columns: ReadonlyArray<string>;
  readonly recipe: DerivedDatasetRecipe;
}

/**
 * Where derived dataset recipes live, partitioned by `scope` (the agent
 * thread the calls ran in). Recipes are small JSON values, so any
 * key-value store fits. Pass a durable implementation when a turn can
 * resume in another process: the turn's journal replays the tool results
 * that name a handle, and the handle must still resolve there.
 */
export interface DerivedDatasetStore {
  get(params: { scope: string; id: string }): Promise<DerivedDatasetRecord | undefined>;
  /** Insert, or replace the record with the same id. */
  put(params: { scope: string; record: DerivedDatasetRecord }): Promise<void>;
  /** Records of `scope`, newest first, at most `limit`. */
  list(params: { scope: string; limit: number }): Promise<DerivedDatasetRecord[]>;
}

export interface InMemoryDerivedDatasetStoreConfig {
  /** Records kept per scope; the oldest is dropped past it. Default: 200. */
  readonly maxPerScope?: number;
}

/** Process-local `DerivedDatasetStore`. Handles do not survive a restart. */
export class InMemoryDerivedDatasetStore implements DerivedDatasetStore {
  private readonly scopes = new Map<string, Map<string, DerivedDatasetRecord>>();
  private readonly maxPerScope: number;

  constructor(config: InMemoryDerivedDatasetStoreConfig = {}) {
    this.maxPerScope = config.maxPerScope ?? 200;
  }

  async get(params: { scope: string; id: string }): Promise<DerivedDatasetRecord | undefined> {
    return this.scopes.get(params.scope)?.get(params.id);
  }

  async put(params: { scope: string; record: DerivedDatasetRecord }): Promise<void> {
    let records = this.scopes.get(params.scope);
    if (!records) {
      records = new Map();
      this.scopes.set(params.scope, records);
    }
    records.delete(params.record.id);
    records.set(params.record.id, params.record);
    while (records.size > this.maxPerScope) {
      const oldest = records.keys().next().value;
      if (oldest === undefined) break;
      records.delete(oldest);
    }
  }

  async list(params: { scope: string; limit: number }): Promise<DerivedDatasetRecord[]> {
    return [...(this.scopes.get(params.scope)?.values() ?? [])].reverse().slice(0, params.limit);
  }
}
