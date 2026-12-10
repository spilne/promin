import { createHash, randomBytes } from "node:crypto";
import { constants } from "node:fs";
import {
  lstat,
  mkdir,
  open,
  readdir,
  realpath,
  rename,
  rm,
  stat,
  type FileHandle,
} from "node:fs/promises";
import { basename, dirname, join, resolve, sep } from "node:path";
import { z } from "zod";
import { tool } from "../tool.ts";

export interface FilesystemToolsConfig {
  /**
   * Root directory the agent is allowed to read and write.
   * All paths are resolved relative to this root and confined within it.
   */
  rootDir: string;
  /** Max bytes returned by readFile before truncation. Default: 100 000. */
  maxReadBytes?: number;
}

// ---- shared path guard ----

/** How often `safePath` looks again at an entry that appeared mid-resolve. */
const MAX_APPEARED_RETRIES = 3;

/**
 * Resolve `userPath` against `rootDir` and return its real location, or
 * throw when that location is outside the root.
 *
 * Symlinks are resolved before the check, so a link inside the root that
 * points outside it is refused. For a path that doesn't exist yet the
 * nearest existing ancestor is resolved and the missing tail appended, so a
 * write through a symlinked directory is caught too. A dangling symlink on
 * the way is refused outright: writing through it would create its
 * unchecked target.
 */
export async function safePath(params: { rootDir: string; userPath: string }): Promise<string> {
  const root = await realpath(params.rootDir);
  const missing: string[] = [];
  let existing = resolve(root, params.userPath);
  let real: string;
  // Times an entry missing for realpath was found by lstat right after: a
  // concurrent writer created it (or a link's target) in between.
  let appeared = 0;
  for (;;) {
    try {
      real = await realpath(existing);
      break;
    } catch (err) {
      if (!isMissing(err)) throw err;
      const entry = await lstat(existing).catch(() => undefined);
      if (entry) {
        // Created since realpath looked, or a link whose target is
        // missing: look again, and call it dangling if it still is.
        if (appeared++ < MAX_APPEARED_RETRIES) continue;
        throw new Error(`Path "${params.userPath}" goes through a dangling symlink.`);
      }
      const parent = dirname(existing);
      if (parent === existing) throw err;
      missing.unshift(basename(existing));
      existing = parent;
    }
  }
  const abs = missing.length > 0 ? join(real, ...missing) : real;
  const prefix = root.endsWith(sep) ? root : root + sep;
  if (abs !== root && !abs.startsWith(prefix)) {
    throw new Error(`Path "${params.userPath}" escapes the allowed root directory.`);
  }
  return abs;
}

function isMissing(err: unknown): boolean {
  const code = (err as NodeJS.ErrnoException | undefined)?.code;
  return code === "ENOENT" || code === "ENOTDIR";
}

// ---- atomic replace ----

export type WriteFileAtomicResult =
  /** `target` now holds the content; `sha256` is its hash. */
  | { readonly status: "written"; readonly sha256: string }
  /**
   * `expectedSha256` did not match; nothing was written. `actual` is the
   * hash of what `target` holds (`null`: it does not exist).
   */
  | { readonly status: "conflict"; readonly actual: string | null };

/**
 * Replace `target` with `content` in one step: the content is written to a
 * new file beside it (`.<name>.<random>.tmp`, created exclusively) and that
 * file is renamed over `target`. A reader — another process, another host on
 * a shared filesystem — sees the old file or the new one in full, never an
 * empty or half-written one, and of several simultaneous writers exactly one
 * wins whole. The temp file is removed when the write fails; one orphaned by
 * a killed process stays behind under its dot name, which folder scanners
 * and the file tool registry skip.
 *
 * `target` is replaced, not written through: a symlink at `target` is
 * replaced by a regular file, hard links to the old file keep the old
 * content, and the new file belongs to the writing process. The permission
 * bits of a replaced regular file are kept; a new file gets `0o644`.
 *
 * With `expectedSha256` the write applies only while `target` holds content
 * with that hash. The comparison and the rename are two steps: a writer on
 * another host that replaces the file between them is still overwritten.
 * The check turns the read-to-write span in which that can happen (as long
 * as the caller took to produce its edit) into the moment between two
 * system calls; closing it needs a lock every writer honours.
 */
export async function writeFileAtomic(params: {
  readonly target: string;
  readonly content: string | Uint8Array;
  /** Hash the current content of `target` must have, or nothing is written. */
  readonly expectedSha256?: string;
}): Promise<WriteFileAtomicResult> {
  const { target, content } = params;
  const expected = params.expectedSha256?.toLowerCase();
  if (expected !== undefined) {
    // Refuse before creating anything when the file already differs.
    const actual = await fileSha256(target);
    if (actual !== expected) return { status: "conflict", actual };
  }
  const replaced = await lstat(target).catch(() => null);
  const keepMode = replaced?.isFile() ? replaced.mode & 0o777 : null;
  const temp = join(
    dirname(target),
    `.${basename(target).slice(0, 64)}.${randomBytes(8).toString("hex")}.tmp`,
  );
  // O_EXCL: the name is new, so nobody else writes to this file. O_NOFOLLOW:
  // a symlink planted under that name is not followed.
  const handle = await open(
    temp,
    constants.O_WRONLY | constants.O_CREAT | constants.O_EXCL | constants.O_NOFOLLOW,
    keepMode ?? 0o644,
  );
  try {
    try {
      await handle.writeFile(content);
      // Past the umask, which `open` applied to the mode above.
      if (keepMode !== null) await handle.chmod(keepMode);
      // On the server before the name points at it.
      await handle.sync();
    } finally {
      await handle.close();
    }
    if (expected !== undefined) {
      const actual = await fileSha256(target);
      if (actual !== expected) {
        await rm(temp, { force: true });
        return { status: "conflict", actual };
      }
    }
    await rename(temp, target);
  } catch (err) {
    await rm(temp, { force: true }).catch(() => {});
    throw err;
  }
  return { status: "written", sha256: createHash("sha256").update(content).digest("hex") };
}

/** sha256 of the regular file at `path`; `null` when there is none. Never follows a symlink. */
async function fileSha256(path: string): Promise<string | null> {
  let handle: FileHandle;
  try {
    handle = await open(path, constants.O_RDONLY | constants.O_NOFOLLOW);
  } catch (err) {
    if (isMissing(err)) return null;
    throw err;
  }
  try {
    return await handleSha256(handle);
  } finally {
    await handle.close();
  }
}

/** sha256 of everything `handle` can read, from the start. */
async function handleSha256(handle: FileHandle): Promise<string> {
  const hash = createHash("sha256");
  const chunk = Buffer.alloc(64 * 1024);
  let position = 0;
  for (;;) {
    const { bytesRead } = await handle.read({ buffer: chunk, position });
    if (bytesRead === 0) break;
    hash.update(chunk.subarray(0, bytesRead));
    position += bytesRead;
  }
  return hash.digest("hex");
}

const SHA256_PATTERN = /^[0-9a-fA-F]{64}$/;

// ---- individual tool factories ----

export function createReadFileTool(config: FilesystemToolsConfig) {
  const maxBytes = config.maxReadBytes ?? 100_000;

  return tool({
    name: "readFile",
    description:
      `Read the contents of a file. Paths are relative to ${config.rootDir}. ` +
      "Before editing a file others may change, read it with withSha256: true and pass " +
      "the returned hash to writeFile as expectedSha256.",
    parameters: z.object({
      path: z.string().describe("File path relative to the root directory"),
      withSha256: z
        .boolean()
        .optional()
        .describe(
          "Start the result with a line `[sha256: <hex>]`: the hash of the whole file's " +
            "content, for writeFile's expectedSha256. Default: false.",
        ),
    }),
    execute: async ({ path, withSha256 }) => {
      const abs = await safePath({ rootDir: config.rootDir, userPath: path });
      // O_NOFOLLOW: a symlink swapped in after the check is not followed.
      const handle = await open(abs, constants.O_RDONLY | constants.O_NOFOLLOW);
      try {
        const { size } = await handle.stat();
        const buf = Buffer.alloc(Math.min(size, maxBytes));
        const { bytesRead } = await handle.read({ buffer: buf, position: 0 });
        const text = buf.subarray(0, bytesRead).toString("utf8");
        // The hash is taken from the same open file as the text.
        const header = withSha256 ? `[sha256: ${await handleSha256(handle)}]\n` : "";
        if (size > maxBytes) {
          return `${header}[truncated — file is ${size} bytes, showing first ${maxBytes}]\n${text}`;
        }
        return header + text;
      } finally {
        await handle.close();
      }
    },
  });
}

export function createWriteFileTool(config: FilesystemToolsConfig) {
  return tool({
    name: "writeFile",
    description:
      `Write or overwrite a file. Creates parent directories if needed. Paths are relative to ${config.rootDir}. ` +
      "The file is replaced in one step: readers see the old content or the new, never a mix. " +
      "The result ends with the sha256 of the written content. " +
      "To change an existing file without overwriting someone else's edit, pass expectedSha256 " +
      "(from readFile with withSha256: true, or from your previous writeFile): the write is refused " +
      "with a result starting with CONFLICT: when the file no longer has that content. " +
      "This narrows the chance of a lost update, it does not remove it: another writer that " +
      "replaces the file in the instant between the check and the write is still overwritten.",
    parameters: z.object({
      path: z.string().describe("File path relative to the root directory"),
      content: z.string().describe("Full file content to write"),
      expectedSha256: z
        .string()
        .regex(SHA256_PATTERN, "a sha256 as 64 hex characters")
        .optional()
        .describe(
          "Only write if the file's current content has this sha256. A missing file never matches. " +
            "Omit to write unconditionally (also the way to create a new file).",
        ),
    }),
    requireApproval: true,
    execute: async ({ path, content, expectedSha256 }) => {
      const abs = await safePath({ rootDir: config.rootDir, userPath: path });
      // A conditional write needs an existing file, so it creates no directories.
      if (expectedSha256 === undefined) await mkdir(dirname(abs), { recursive: true });
      const result = await writeFileAtomic({
        target: abs,
        content,
        ...(expectedSha256 !== undefined && { expectedSha256 }),
      });
      if (result.status === "conflict") {
        const found =
          result.actual === null
            ? "the file does not exist"
            : `its content now has sha256 ${result.actual}`;
        return (
          `CONFLICT: ${path} was not written: expected content with sha256 ${expectedSha256?.toLowerCase()}, ` +
          `but ${found}. Read the file again, apply your change to what it holds now, ` +
          "and write with the new sha256."
        );
      }
      return `Wrote ${content.length} chars to ${path} (sha256: ${result.sha256})`;
    },
  });
}

// Directories that are nearly always enormous and never useful to list.
const IGNORED_DIR_SEGMENTS = new Set([
  "node_modules",
  ".git",
  "dist",
  "build",
  ".turbo",
  ".nx",
  "coverage",
  ".cache",
  ".vite",
  "__pycache__",
  ".pytest_cache",
  "vendor",
  "target",
  ".gradle",
]);

const MAX_LIST_LINES = 2_000;

export function createListDirTool(config: FilesystemToolsConfig) {
  return tool({
    name: "listDir",
    description: [
      `List files in a directory. Paths are relative to ${config.rootDir}.`,
      `Ignores: ${[...IGNORED_DIR_SEGMENTS].join(", ")}.`,
      "Non-recursive by default — prefer that unless you need a deep tree.",
      `Results are capped at ${MAX_LIST_LINES} entries.`,
    ].join(" "),
    parameters: z.object({
      path: z.string().optional().describe("Directory path relative to the root (default: '.')"),
      recursive: z.boolean().default(false).describe("Descend into subdirectories"),
    }),
    execute: async ({ path, recursive }) => {
      const abs = await safePath({ rootDir: config.rootDir, userPath: path ?? "." });
      const lines: string[] = [];
      let omitted = 0;
      // Walk by hand rather than `readdir({ recursive })`, which follows
      // symlinked directories out of the root. A symlink is listed as
      // itself and never descended into.
      const walk = async (dir: string, prefix: string): Promise<void> => {
        const entries = await readdir(dir, { withFileTypes: true });
        entries.sort((a, b) => a.name.localeCompare(b.name));
        for (const entry of entries) {
          if (IGNORED_DIR_SEGMENTS.has(entry.name)) continue;
          const name = prefix + entry.name;
          if (lines.length < MAX_LIST_LINES) lines.push(entry.isDirectory() ? `${name}/` : name);
          else omitted += 1;
          if (recursive && entry.isDirectory()) await walk(join(dir, entry.name), `${name}/`);
        }
      };
      await walk(abs, "");
      if (lines.length === 0) return "(empty)";

      const suffix =
        omitted > 0
          ? `\n\n[…${omitted} more entries omitted — narrow your path or use a more specific query]`
          : "";
      return lines.join("\n") + suffix;
    },
  });
}

export function createStatTool(config: FilesystemToolsConfig) {
  return tool({
    name: "statFile",
    description: `Get metadata for a file or directory (size, type, modified time).`,
    parameters: z.object({
      path: z.string().describe("Path relative to the root directory"),
    }),
    execute: async ({ path }) => {
      const abs = await safePath({ rootDir: config.rootDir, userPath: path });
      const s = await stat(abs);
      return JSON.stringify({
        type: s.isDirectory() ? "directory" : s.isFile() ? "file" : "other",
        size: s.size,
        modified: s.mtime.toISOString(),
      });
    },
  });
}

// ---- bundle ----

export interface FilesystemTools {
  readFile: ReturnType<typeof createReadFileTool>;
  writeFile: ReturnType<typeof createWriteFileTool>;
  listDir: ReturnType<typeof createListDirTool>;
  statFile: ReturnType<typeof createStatTool>;
}

/**
 * Creates a set of file system tools confined to rootDir.
 *
 * Every path is resolved through symlinks and checked against the real
 * rootDir (see `safePath`). writeFile requires user approval and replaces
 * files atomically (see `writeFileAtomic`).
 *
 * Usage:
 *   const fs = createFilesystemTools({ rootDir: "/workspace/my-project" });
 *   agentAction({ tools: { ...fs }, ... });
 */
export function createFilesystemTools(config: FilesystemToolsConfig): FilesystemTools {
  return {
    readFile: createReadFileTool(config),
    writeFile: createWriteFileTool(config),
    listDir: createListDirTool(config),
    statFile: createStatTool(config),
  };
}
