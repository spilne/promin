// ---------------------------------------------------------------------------
// LayeredSecretsStorage — platform-managed secrets on top of a writable store.
//
// `managed` (usually `MountedSecretsStorage`) answers for the global scope
// first; everything else, and every write, goes to `store`. A managed key
// cannot be overwritten: the write would look successful and change nothing.
// ---------------------------------------------------------------------------

import { SecretReadOnlyError } from "./mounted-secrets-storage.ts";
import { SecretScope, type ResolvedSecret, type SecretsStorage } from "./types.ts";

export interface LayeredSecretsStorageConfig {
  /** Read-only host-wide secrets. Wins over `store` at the global scope. */
  readonly managed: SecretsStorage;
  /** Namespace and resource secrets, and global ones that are not managed. */
  readonly store: SecretsStorage;
}

export class LayeredSecretsStorage implements SecretsStorage {
  private readonly managed: SecretsStorage;
  private readonly store: SecretsStorage;

  constructor(config: LayeredSecretsStorageConfig) {
    this.managed = config.managed;
    this.store = config.store;
  }

  async get(params: { scope: SecretScope; key: string }): Promise<string | null> {
    if (params.scope.kind === "global") {
      const managed = await this.managed.get(params);
      if (managed !== null) return managed;
    }
    return this.store.get(params);
  }

  async resolve(params: {
    namespaceId?: string;
    resourceId?: string;
    key: string;
  }): Promise<ResolvedSecret | null> {
    const stored = await this.store.resolve(params);
    if (stored !== null && stored.scope.kind !== "global") return stored;
    const scope = SecretScope.global();
    const managed = await this.managed.get({ scope, key: params.key });
    return managed === null ? stored : { value: managed, scope };
  }

  async set(params: { scope: SecretScope; key: string; value: string }): Promise<void> {
    await this.refuseManaged(params);
    await this.store.set(params);
  }

  async delete(params: { scope: SecretScope; key: string }): Promise<void> {
    await this.refuseManaged(params);
    await this.store.delete(params);
  }

  async list(params: { scope: SecretScope }): Promise<string[]> {
    const stored = await this.store.list(params);
    if (params.scope.kind !== "global") return stored;
    return [...new Set([...(await this.managed.list(params)), ...stored])].sort();
  }

  private async refuseManaged(params: { scope: SecretScope; key: string }): Promise<void> {
    if (params.scope.kind !== "global") return;
    if ((await this.managed.get(params)) !== null) throw new SecretReadOnlyError(params.key);
  }
}
