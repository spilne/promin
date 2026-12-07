import { describe, it, expect, afterEach } from "bun:test";
import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import {
  chmod,
  mkdir,
  open,
  readdir,
  readFile,
  writeFile,
  rm,
  stat,
  symlink,
} from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import {
  createReadFileTool,
  createWriteFileTool,
  createListDirTool,
  createStatTool,
  createFilesystemTools,
} from "../filesystem-tools.ts";

async function tempDir(): Promise<string> {
  const dir = join(tmpdir(), `promin-fs-test-${Math.random().toString(36).slice(2)}`);
  await mkdir(dir, { recursive: true });
  return dir;
}

const dirs: string[] = [];
afterEach(async () => {
  for (const d of dirs.splice(0)) await rm(d, { recursive: true, force: true });
});

// ---- readFile ----

describe("createReadFileTool", () => {
  it("reads file contents", async () => {
    const root = await tempDir();
    dirs.push(root);
    await writeFile(join(root, "hello.txt"), "hello world");
    const t = createReadFileTool({ rootDir: root });
    expect(await t.execute({ path: "hello.txt" })).toBe("hello world");
  });

  it("truncates large files", async () => {
    const root = await tempDir();
    dirs.push(root);
    await writeFile(join(root, "big.txt"), "x".repeat(200));
    const t = createReadFileTool({ rootDir: root, maxReadBytes: 100 });
    const result = await t.execute({ path: "big.txt" });
    expect(result).toContain("[truncated");
    expect(result).toContain("x".repeat(100));
  });

  it("rejects path traversal outside root", async () => {
    const root = await tempDir();
    dirs.push(root);
    const t = createReadFileTool({ rootDir: root });
    await expect(t.execute({ path: "../etc/passwd" })).rejects.toThrow("escapes");
  });

  it("rejects double-dot traversal two levels up", async () => {
    const root = await tempDir();
    dirs.push(root);
    const t = createReadFileTool({ rootDir: root });
    await expect(t.execute({ path: "../../etc/hosts" })).rejects.toThrow("escapes");
  });
});

// ---- writeFile ----

describe("createWriteFileTool", () => {
  it("writes file and returns confirmation", async () => {
    const root = await tempDir();
    dirs.push(root);
    const t = createWriteFileTool({ rootDir: root });
    const result = await t.execute({ path: "out.txt", content: "hello" });
    expect(result).toContain("out.txt");
    const buf = await Bun.file(join(root, "out.txt")).text();
    expect(buf).toBe("hello");
  });

  it("creates parent directories as needed", async () => {
    const root = await tempDir();
    dirs.push(root);
    const t = createWriteFileTool({ rootDir: root });
    await t.execute({ path: "a/b/c.ts", content: "// hi" });
    const buf = await Bun.file(join(root, "a/b/c.ts")).text();
    expect(buf).toBe("// hi");
  });

  it("rejects path traversal", async () => {
    const root = await tempDir();
    dirs.push(root);
    const t = createWriteFileTool({ rootDir: root });
    await expect(t.execute({ path: "../../evil.txt", content: "x" })).rejects.toThrow("escapes");
  });

  it("has requireApproval set", () => {
    const root = "/tmp";
    const t = createWriteFileTool({ rootDir: root });
    expect(t.requireApproval).toBe(true);
  });
});

// ---- writeFile: replacing a file other processes read ----

const sha256 = (text: string): string => createHash("sha256").update(text).digest("hex");

describe("createWriteFileTool — atomic replace", () => {
  it("a reader that opened the file before the write keeps reading the old content", async () => {
    const root = await tempDir();
    dirs.push(root);
    const before = "old ".repeat(2_000);
    await writeFile(join(root, "doc.txt"), before);
    const reader = await open(join(root, "doc.txt"), "r");
    try {
      await createWriteFileTool({ rootDir: root }).execute({ path: "doc.txt", content: "new" });
      // The old file was never truncated or rewritten: the name now points
      // at a new file, and the open one still holds every old byte.
      expect(await reader.readFile("utf8")).toBe(before);
      expect(await readFile(join(root, "doc.txt"), "utf8")).toBe("new");
    } finally {
      await reader.close();
    }
  });

  it("leaves no temp file behind after a write", async () => {
    const root = await tempDir();
    dirs.push(root);
    const t = createWriteFileTool({ rootDir: root });
    await t.execute({ path: "a.txt", content: "one" });
    await t.execute({ path: "a.txt", content: "two" });
    await t.execute({ path: "sub/b.txt", content: "three" });
    expect((await readdir(root)).sort()).toEqual(["a.txt", "sub"]);
    expect(await readdir(join(root, "sub"))).toEqual(["b.txt"]);
  });

  it("removes its temp file when the write fails", async () => {
    const root = await tempDir();
    dirs.push(root);
    // The target is a non-empty directory: nothing can be renamed over it.
    await mkdir(join(root, "taken"));
    await writeFile(join(root, "taken", "keep.txt"), "keep");
    const t = createWriteFileTool({ rootDir: root });
    await expect(t.execute({ path: "taken", content: "x" })).rejects.toThrow();
    expect(await readdir(root)).toEqual(["taken"]);
    expect(await readdir(join(root, "taken"))).toEqual(["keep.txt"]);
  });

  it("simultaneous writers leave exactly one writer's content", async () => {
    const root = await tempDir();
    dirs.push(root);
    const t = createWriteFileTool({ rootDir: root });
    const contents = Array.from({ length: 12 }, (_, i) =>
      String.fromCharCode(97 + i).repeat(i % 2 === 0 ? 200_000 : 7),
    );
    await Promise.all(contents.map((content) => t.execute({ path: "shared.txt", content })));
    expect(contents).toContain(await readFile(join(root, "shared.txt"), "utf8"));
    expect(await readdir(root)).toEqual(["shared.txt"]);
  });

  it("keeps the permissions of the file it replaces", async () => {
    const root = await tempDir();
    dirs.push(root);
    await writeFile(join(root, "run.sh"), "#!/bin/sh\n");
    await chmod(join(root, "run.sh"), 0o750);
    await createWriteFileTool({ rootDir: root }).execute({
      path: "run.sh",
      content: "#!/bin/sh\necho hi\n",
    });
    expect((await stat(join(root, "run.sh"))).mode & 0o777).toBe(0o750);
  });

  it("writes to the real file behind an in-root symlink, and nowhere else", async () => {
    const root = await tempDir();
    const outside = await tempDir();
    dirs.push(root, outside);
    await writeFile(join(outside, "victim.txt"), "untouched");
    await mkdir(join(root, "d"));
    const t = createWriteFileTool({ rootDir: root });
    // In-root link to an in-root file: the write goes to the real file.
    await writeFile(join(root, "d", "real.txt"), "v1");
    await symlink(join(root, "d", "real.txt"), join(root, "alias.txt"));
    await t.execute({ path: "alias.txt", content: "v2" });
    expect(await readFile(join(root, "d", "real.txt"), "utf8")).toBe("v2");
    expect(await readFile(join(outside, "victim.txt"), "utf8")).toBe("untouched");
  });
});

describe("createWriteFileTool — expectedSha256", () => {
  it("returns the sha256 of what it wrote", async () => {
    const root = await tempDir();
    dirs.push(root);
    const result = await createWriteFileTool({ rootDir: root }).execute({
      path: "out.txt",
      content: "héllo",
    });
    expect(result).toContain("Wrote 5 chars to out.txt");
    expect(result).toContain(`sha256: ${sha256("héllo")}`);
  });

  it("readFile returns the content's sha256 on request, and only then", async () => {
    const root = await tempDir();
    dirs.push(root);
    await writeFile(join(root, "a.txt"), "hello world");
    const read = createReadFileTool({ rootDir: root, maxReadBytes: 5 });
    expect(await read.execute({ path: "a.txt" })).toBe(
      "[truncated — file is 11 bytes, showing first 5]\nhello",
    );
    // The hash covers the whole file, also when the text is cut short.
    expect(await read.execute({ path: "a.txt", withSha256: true })).toBe(
      `[sha256: ${sha256("hello world")}]\n[truncated — file is 11 bytes, showing first 5]\nhello`,
    );
    const whole = createReadFileTool({ rootDir: root });
    expect(await whole.execute({ path: "a.txt", withSha256: true })).toBe(
      `[sha256: ${sha256("hello world")}]\nhello world`,
    );
  });

  it("read, modify, conditional write: applies while the file is what was read", async () => {
    const root = await tempDir();
    dirs.push(root);
    await writeFile(join(root, "notes.md"), "v1");
    const read = createReadFileTool({ rootDir: root });
    const write = createWriteFileTool({ rootDir: root });
    const seen = await read.execute({ path: "notes.md", withSha256: true });
    const hash = /^\[sha256: ([0-9a-f]{64})\]/.exec(seen)?.[1];
    expect(hash).toBe(sha256("v1"));
    const first = await write.execute({ path: "notes.md", content: "v2", expectedSha256: hash });
    expect(first).toContain(`sha256: ${sha256("v2")}`);
    expect(await readFile(join(root, "notes.md"), "utf8")).toBe("v2");
    // Chained on the hash the write returned (upper case is accepted).
    await write.execute({
      path: "notes.md",
      content: "v3",
      expectedSha256: sha256("v2").toUpperCase(),
    });
    expect(await readFile(join(root, "notes.md"), "utf8")).toBe("v3");
  });

  it("refuses with a conflict when the file changed since it was read", async () => {
    const root = await tempDir();
    dirs.push(root);
    await writeFile(join(root, "notes.md"), "v1");
    const write = createWriteFileTool({ rootDir: root });
    await writeFile(join(root, "notes.md"), "someone else's edit");
    const result = await write.execute({
      path: "notes.md",
      content: "mine",
      expectedSha256: sha256("v1"),
    });
    expect(result).toStartWith("CONFLICT:");
    expect(result).toContain("notes.md");
    expect(result).toContain(sha256("someone else's edit"));
    expect(await readFile(join(root, "notes.md"), "utf8")).toBe("someone else's edit");
    expect(await readdir(root)).toEqual(["notes.md"]);
  });

  it("refuses with a conflict when the file is gone, creating nothing", async () => {
    const root = await tempDir();
    dirs.push(root);
    const result = await createWriteFileTool({ rootDir: root }).execute({
      path: "gone/notes.md",
      content: "mine",
      expectedSha256: sha256("v1"),
    });
    expect(result).toStartWith("CONFLICT:");
    expect(result).toContain("does not exist");
    expect(await readdir(root)).toEqual([]);
  });

  it("rejects a malformed expectedSha256 at the schema", () => {
    const t = createWriteFileTool({ rootDir: "/tmp" });
    expect(() => t.parameters.parse({ path: "a", content: "b", expectedSha256: "abc" })).toThrow();
    expect(
      t.parameters.parse({ path: "a", content: "b", expectedSha256: sha256("x") }),
    ).toMatchObject({ path: "a" });
  });
});

// ---- listDir ----

describe("createListDirTool", () => {
  it("lists files in the root", async () => {
    const root = await tempDir();
    dirs.push(root);
    await writeFile(join(root, "a.ts"), "");
    await writeFile(join(root, "b.ts"), "");
    const t = createListDirTool({ rootDir: root });
    const result = await t.execute({ path: ".", recursive: false });
    expect(result).toContain("a.ts");
    expect(result).toContain("b.ts");
  });

  it("returns (empty) for empty directory", async () => {
    const root = await tempDir();
    dirs.push(root);
    const t = createListDirTool({ rootDir: root });
    const result = await t.execute({ path: ".", recursive: false });
    expect(result).toBe("(empty)");
  });

  it("includes subdirectory files when recursive:true", async () => {
    const root = await tempDir();
    dirs.push(root);
    await mkdir(join(root, "sub"));
    await writeFile(join(root, "top.ts"), "");
    await writeFile(join(root, "sub", "nested.ts"), "");
    const t = createListDirTool({ rootDir: root });
    const result = await t.execute({ path: ".", recursive: true });
    expect(result).toContain("nested.ts");
    expect(result).toContain("top.ts");
  });

  it("rejects traversal outside root", async () => {
    const root = await tempDir();
    dirs.push(root);
    const t = createListDirTool({ rootDir: root });
    await expect(t.execute({ path: "..", recursive: false })).rejects.toThrow("escapes");
  });
});

// ---- statFile ----

describe("createStatTool", () => {
  it("returns file metadata", async () => {
    const root = await tempDir();
    dirs.push(root);
    await writeFile(join(root, "x.txt"), "hello");
    const t = createStatTool({ rootDir: root });
    const result = JSON.parse(await t.execute({ path: "x.txt" }));
    expect(result.type).toBe("file");
    expect(result.size).toBe(5);
    expect(result.modified).toBeTruthy();
  });

  it("identifies directories", async () => {
    const root = await tempDir();
    dirs.push(root);
    await mkdir(join(root, "sub"));
    const t = createStatTool({ rootDir: root });
    const result = JSON.parse(await t.execute({ path: "sub" }));
    expect(result.type).toBe("directory");
  });
});

// ---- bundle ----

describe("createFilesystemTools", () => {
  it("returns all four tools", () => {
    const tools = createFilesystemTools({ rootDir: "/tmp" });
    expect(tools.readFile.name).toBe("readFile");
    expect(tools.writeFile.name).toBe("writeFile");
    expect(tools.listDir.name).toBe("listDir");
    expect(tools.statFile.name).toBe("statFile");
  });
});

// ---- symlink containment ----

describe("symlink containment", () => {
  /** A root holding `link` → a directory outside it that has `secret.txt`. */
  async function rootWithEscapeLink(): Promise<{ root: string; outside: string }> {
    const root = await tempDir();
    const outside = await tempDir();
    dirs.push(root, outside);
    await writeFile(join(outside, "secret.txt"), "top secret");
    await symlink(outside, join(root, "link"));
    return { root, outside };
  }

  it("refuses to read through a symlinked directory that leaves the root", async () => {
    const { root } = await rootWithEscapeLink();
    const t = createReadFileTool({ rootDir: root });
    await expect(t.execute({ path: "link/secret.txt" })).rejects.toThrow("escapes");
  });

  it("refuses to read a file symlink that points outside the root", async () => {
    const { root, outside } = await rootWithEscapeLink();
    await symlink(join(outside, "secret.txt"), join(root, "secret-link"));
    const t = createReadFileTool({ rootDir: root });
    await expect(t.execute({ path: "secret-link" })).rejects.toThrow("escapes");
  });

  it("refuses to create a new file under a symlinked directory outside the root", async () => {
    const { root, outside } = await rootWithEscapeLink();
    const t = createWriteFileTool({ rootDir: root });
    await expect(t.execute({ path: "link/new/dir/planted.txt", content: "x" })).rejects.toThrow(
      "escapes",
    );
    expect(existsSync(join(outside, "new"))).toBe(false);
  });

  it("refuses to write through a dangling symlink", async () => {
    const { root, outside } = await rootWithEscapeLink();
    await symlink(join(outside, "not-yet.txt"), join(root, "dangling"));
    const t = createWriteFileTool({ rootDir: root });
    await expect(t.execute({ path: "dangling", content: "x" })).rejects.toThrow("dangling");
    expect(existsSync(join(outside, "not-yet.txt"))).toBe(false);
  });

  it("refuses to list or stat through an escaping symlink", async () => {
    const { root } = await rootWithEscapeLink();
    await expect(
      createListDirTool({ rootDir: root }).execute({ path: "link", recursive: false }),
    ).rejects.toThrow("escapes");
    await expect(
      createStatTool({ rootDir: root }).execute({ path: "link/secret.txt" }),
    ).rejects.toThrow("escapes");
  });

  it("does not descend into an escaping symlink when listing recursively", async () => {
    const { root } = await rootWithEscapeLink();
    const result = await createListDirTool({ rootDir: root }).execute({
      path: ".",
      recursive: true,
    });
    expect(result).not.toContain("secret.txt");
  });

  it("allows symlinks that stay inside the root and a root that is itself a symlink", async () => {
    const real = await tempDir();
    const parent = await tempDir();
    dirs.push(real, parent);
    await mkdir(join(real, "data"));
    await writeFile(join(real, "data", "a.txt"), "inside");
    await symlink(join(real, "data"), join(real, "alias"));
    const rootLink = join(parent, "root-link");
    await symlink(real, rootLink);
    const t = createReadFileTool({ rootDir: rootLink });
    expect(await t.execute({ path: "alias/a.txt" })).toBe("inside");
    const w = createWriteFileTool({ rootDir: rootLink });
    await w.execute({ path: "fresh/b.txt", content: "new" });
    expect(await Bun.file(join(real, "fresh", "b.txt")).text()).toBe("new");
  });

  it("accepts names that merely start with two dots", async () => {
    const root = await tempDir();
    dirs.push(root);
    await writeFile(join(root, "..notes"), "ok");
    expect(await createReadFileTool({ rootDir: root }).execute({ path: "..notes" })).toBe("ok");
  });
});
