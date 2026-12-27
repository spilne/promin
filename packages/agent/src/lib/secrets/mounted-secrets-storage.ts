// ---------------------------------------------------------------------------
// MountedSecretsStorage — secrets the platform mounts as files, one file per
// key: a Kubernetes Secret volume, Docker secrets, a CSI driver.
//
// A process sees only what is mounted into it, so it needs no permission to
// read secrets from the cluster API. Files are read on every lookup, so a
// rotated secret is picked up as soon as the platform updates the file. (With
// Kubernetes, mount the whole volume: a `subPath` mount is never updated.)
//
// Files hold host-wide secrets, so only the global scope has values, and the
// owner of the files is the only one who can change them. Put
// `LayeredSecretsStorage` in front of a writable store for the other scopes.
// ---------------------------------------------------------------------------

import { readdir, readFile, stat } from "node:fs/promises";
import { join } from "node:path";
import { SecretScope, type ResolvedSecret, type SecretsStorage } from "./types.ts";

/** A write to a secret that is managed outside this process. */
export class SecretReadOnlyError extends Error {
  override readonly name = "SecretReadOnlyError";
  constructor(readonly key: string) {
    super(`Secret "${key}" is managed outside this process and cannot be changed here.`);
  }
}

export interface MountedSecretsStorageConfig {
  /** Directory with one file per secret; the file name is the key. */
  readonly directory: string;
}

export class MountedSecretsStorage implements SecretsStorage {
  private readonly directory: string;

  constructor(config: MountedSecretsStorageConfig) {
    this.directory = config.directory;
  }

  async get(params: { scope: SecretScope; key: string }): Promise<string | null> {
    if (params.scope.kind !== "global" || !isFileName(params.key)) return null;
    try {
      const value = await readFile(join(this.directory, params.key), "utf8");
      // Files written by hand usually end in a newline that is not part of the value.
      return value.replace(/\r?\n$/, "");
    } catch (error) {
      if (isMissing(error)) return null;
      throw error;
    }
  }

  async resolve(params: { key: string }): Promise<ResolvedSecret | null> {
    const scope = SecretScope.global();
    const value = await this.get({ scope, key: params.key });
    return value === null ? null : { value, scope };
  }

  async set(params: { scope: SecretScope; key: string; value: string }): Promise<void> {
    throw new SecretReadOnlyError(params.key);
  }

  async delete(params: { scope: SecretScope; key: string }): Promise<void> {
    throw new SecretReadOnlyError(params.key);
  }

  async list(params: { scope: SecretScope }): Promise<string[]> {
    if (params.scope.kind !== "global") return [];
    let names: string[];
    try {
      names = await readdir(this.directory);
    } catch (error) {
      if (isMissing(error)) return [];
      throw error;
    }
    const files = await Promise.all(
      names.filter(isFileName).map(async (name) => {
        const info = await stat(join(this.directory, name)).catch(() => undefined);
        return info?.isFile() ? [name] : [];
      }),
    );
    return files.flat().sort();
  }
}

/** Never a path, and never the `..data` entries Kubernetes keeps next to the files. */
function isFileName(key: string): boolean {
  return /^[A-Za-z0-9._-]+$/.test(key) && !key.startsWith("..") && key !== ".";
}

function isMissing(error: unknown): boolean {
  const code = (error as NodeJS.ErrnoException | undefined)?.code;
  return code === "ENOENT" || code === "EISDIR" || code === "ENOTDIR";
}
