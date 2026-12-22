import { afterEach, describe, expect, test } from "bun:test";
import { mkdtempSync, realpathSync, rmSync, symlinkSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { basename, dirname, join } from "node:path";
import { acquireDemoLease } from "../../examples/demo-lease.ts";

const tempDirs: string[] = [];

function makeTempDir(): string {
  const dir = mkdtempSync(join(tmpdir(), "zorya-demo-lease-"));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of tempDirs.splice(0)) rmSync(dir, { recursive: true, force: true });
});

describe("acquireDemoLease", () => {
  test("rejects a second owner with the canonical database path", () => {
    const dbPath = join(makeTempDir(), "demo.sqlite");
    const lease = acquireDemoLease(dbPath);
    try {
      expect(() => acquireDemoLease(dbPath)).toThrow(
        `already running: ${join(realpathSync.native(dirname(dbPath)), basename(dbPath))}`,
      );
    } finally {
      lease.release();
    }
  });

  test("releases the lease for another owner", () => {
    const dbPath = join(makeTempDir(), "demo.sqlite");
    const first = acquireDemoLease(dbPath);
    first.release();
    first.release();
    const second = acquireDemoLease(dbPath);
    second.release();
  });

  test("uses one lease for symlinked database paths", () => {
    const dir = makeTempDir();
    const canonical = join(dir, "canonical.sqlite");
    writeFileSync(canonical, "");
    const canonicalRealPath = realpathSync(canonical);
    const alias = join(dir, "alias.sqlite");
    symlinkSync(canonical, alias);

    const lease = acquireDemoLease(canonical);
    try {
      expect(() => acquireDemoLease(alias)).toThrow(`already running: ${canonicalRealPath}`);
    } finally {
      lease.release();
    }
  });

  test("does not block leases for different databases", () => {
    const dir = makeTempDir();
    const first = acquireDemoLease(join(dir, "one.sqlite"));
    const second = acquireDemoLease(join(dir, "two.sqlite"));
    first.release();
    second.release();
  });

  test("allows independent in-memory databases", () => {
    const first = acquireDemoLease(":memory:");
    acquireDemoLease(":memory:").release();
    first.release();
  });
});
