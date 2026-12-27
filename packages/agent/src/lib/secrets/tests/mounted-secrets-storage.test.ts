import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import { mkdir, mkdtemp, rename, rm, symlink, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { InMemorySecretsStorage } from "../in-memory-secrets-storage.ts";
import { LayeredSecretsStorage } from "../layered-secrets-storage.ts";
import { MountedSecretsStorage, SecretReadOnlyError } from "../mounted-secrets-storage.ts";
import { secretsStorageTestSuite } from "../secrets-storage-test-suite.ts";
import { SecretScope } from "../types.ts";

const GLOBAL = SecretScope.global();
let directory: string;

/** The layout of a Kubernetes Secret volume: files are links through `..data`. */
async function publish(params: { version: string; files: Record<string, string> }) {
  const target = join(directory, `..${params.version}`);
  await mkdir(target);
  for (const [name, value] of Object.entries(params.files)) {
    await writeFile(join(target, name), value);
    await symlink(join("..data", name), join(directory, name)).catch(() => {});
  }
  await symlink(`..${params.version}`, join(directory, "..data_tmp"));
  await rename(join(directory, "..data_tmp"), join(directory, "..data"));
}

beforeEach(async () => {
  directory = await mkdtemp(join(tmpdir(), "mounted-secrets-"));
});
afterEach(() => rm(directory, { recursive: true, force: true }));

describe("MountedSecretsStorage", () => {
  it("reads and lists the files of a Kubernetes volume", async () => {
    await publish({ version: "v1", files: { API_KEY: "one\n", "tls.key": "a\nb\n" } });
    const secrets = new MountedSecretsStorage({ directory });
    expect(await secrets.get({ scope: GLOBAL, key: "API_KEY" })).toBe("one");
    expect(await secrets.get({ scope: GLOBAL, key: "tls.key" })).toBe("a\nb");
    expect(await secrets.list({ scope: GLOBAL })).toEqual(["API_KEY", "tls.key"]);
    expect(await secrets.resolve({ key: "API_KEY" })).toEqual({ value: "one", scope: GLOBAL });
  });

  it("sees a rotated value without a restart", async () => {
    await publish({ version: "v1", files: { API_KEY: "one" } });
    const secrets = new MountedSecretsStorage({ directory });
    expect(await secrets.get({ scope: GLOBAL, key: "API_KEY" })).toBe("one");
    await publish({ version: "v2", files: { API_KEY: "two" } });
    expect(await secrets.get({ scope: GLOBAL, key: "API_KEY" })).toBe("two");
  });

  it("never leaves the directory", async () => {
    await writeFile(join(directory, "outside"), "secret");
    await mkdir(join(directory, "mount"));
    const secrets = new MountedSecretsStorage({ directory: join(directory, "mount") });
    for (const key of ["../outside", "..", ".", "/etc/hosts", "a/b", ""]) {
      expect(await secrets.get({ scope: GLOBAL, key })).toBeNull();
    }
  });

  it("has nothing outside the global scope or without a directory", async () => {
    await publish({ version: "v1", files: { API_KEY: "one" } });
    const secrets = new MountedSecretsStorage({ directory });
    expect(await secrets.get({ scope: SecretScope.namespace("a"), key: "API_KEY" })).toBeNull();
    expect(await secrets.list({ scope: SecretScope.namespace("a") })).toEqual([]);
    const absent = new MountedSecretsStorage({ directory: join(directory, "absent") });
    expect(await absent.get({ scope: GLOBAL, key: "API_KEY" })).toBeNull();
    expect(await absent.list({ scope: GLOBAL })).toEqual([]);
  });

  it("refuses writes", async () => {
    const secrets = new MountedSecretsStorage({ directory });
    const write = secrets.set({ scope: GLOBAL, key: "A", value: "b" });
    await expect(write).rejects.toBeInstanceOf(SecretReadOnlyError);
    const removal = secrets.delete({ scope: GLOBAL, key: "A" });
    await expect(removal).rejects.toBeInstanceOf(SecretReadOnlyError);
  });
});

describe("LayeredSecretsStorage", () => {
  const layered = () => {
    const store = new InMemorySecretsStorage();
    const managed = new MountedSecretsStorage({ directory });
    return { store, secrets: new LayeredSecretsStorage({ managed, store }) };
  };

  secretsStorageTestSuite(() => layered().secrets);

  it("prefers the user's and the team's value, then the managed one", async () => {
    await publish({ version: "v1", files: { KEY: "managed" } });
    const { store, secrets } = layered();
    await store.set({ scope: GLOBAL, key: "KEY", value: "stored" });
    await store.set({ scope: SecretScope.namespace("team"), key: "KEY", value: "team" });
    await store.set({ scope: SecretScope.resource("team", "ann"), key: "KEY", value: "ann" });
    const value = async (scope: { namespaceId?: string; resourceId?: string }) =>
      (await secrets.resolve({ ...scope, key: "KEY" }))?.value;
    expect(await value({ namespaceId: "team", resourceId: "ann" })).toBe("ann");
    expect(await value({ namespaceId: "team", resourceId: "bob" })).toBe("team");
    expect(await value({ namespaceId: "other" })).toBe("managed");
    expect(await secrets.get({ scope: GLOBAL, key: "KEY" })).toBe("managed");
  });

  it("refuses to change a managed key and keeps other keys writable", async () => {
    await publish({ version: "v1", files: { KEY: "managed" } });
    const { secrets } = layered();
    const write = secrets.set({ scope: GLOBAL, key: "KEY", value: "x" });
    await expect(write).rejects.toBeInstanceOf(SecretReadOnlyError);
    await secrets.set({ scope: SecretScope.namespace("team"), key: "KEY", value: "team" });
    await secrets.set({ scope: GLOBAL, key: "OTHER", value: "x" });
    expect(await secrets.list({ scope: GLOBAL })).toEqual(["KEY", "OTHER"]);
  });
});
