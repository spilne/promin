import { Database } from "bun:sqlite";
import { mkdirSync, realpathSync } from "node:fs";
import { basename, dirname, join, resolve } from "node:path";

function canonicalDatabasePath(dbPath: string): string {
  const absolutePath = resolve(dbPath);
  mkdirSync(dirname(absolutePath), { recursive: true });
  try {
    return realpathSync.native(absolutePath);
  } catch (error) {
    if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
    return join(realpathSync.native(dirname(absolutePath)), basename(absolutePath));
  }
}

/**
 * Acquire an exclusive, process-lifetime lease for a demo database.
 *
 * The SQLite write transaction lives on a separate sidecar file, leaving the
 * application's database transaction state untouched. SQLite releases the
 * lock automatically if the owning process exits or crashes.
 */
export function acquireDemoLease(dbPath: string): { release(): void } {
  if (dbPath === ":memory:") {
    return { release() {} };
  }

  const canonicalPath = canonicalDatabasePath(dbPath);
  const lockPath = `${canonicalPath}.demo-lease.sqlite`;
  const db = new Database(lockPath, { create: true });
  try {
    db.exec("PRAGMA busy_timeout = 0");
    db.exec("BEGIN IMMEDIATE");
  } catch (error) {
    db.close();
    if ((error as NodeJS.ErrnoException).code === "SQLITE_BUSY") {
      throw new Error(
        `Demo database is already running: ${canonicalPath}. Stop the other demo or set ZORYA_DB and PORT.`,
      );
    }
    throw error;
  }

  let released = false;
  return {
    release() {
      if (released) return;
      released = true;
      try {
        db.exec("ROLLBACK");
      } finally {
        db.close();
      }
    },
  };
}
