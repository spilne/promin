import { afterEach, describe, expect, it } from "bun:test";
import { mkdir, mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { isEvalSuiteSeed, scanEvalSuites } from "../eval-suite-scanner.ts";

const suite = (id: string) =>
  `{ id: ${JSON.stringify(id)}, dataset: { kind: "inline", id: "d", cases: [] }, scorers: [] }`;

describe("scanEvalSuites", () => {
  let dir: string | undefined;
  afterEach(async () => {
    if (dir) await rm(dir, { recursive: true, force: true });
    dir = undefined;
  });

  it("collects single and array exports, skipping tests, dot entries and other exports", async () => {
    dir = await mkdtemp(path.join(tmpdir(), "promin-evals-"));
    await mkdir(path.join(dir, "nested"));
    await mkdir(path.join(dir, "tests"));
    await mkdir(path.join(dir, ".hidden"));
    await writeFile(
      path.join(dir, "a.ts"),
      `export const a = ${suite("a")};\nexport const n = 1;\n`,
    );
    await writeFile(
      path.join(dir, "nested", "b.ts"),
      `export const many = [${suite("b")}, ${suite("c")}];\n`,
    );
    await writeFile(path.join(dir, "a.test.ts"), `export const t = ${suite("test-file")};\n`);
    await writeFile(path.join(dir, "tests", "x.ts"), `export const t = ${suite("tests-dir")};\n`);
    await writeFile(path.join(dir, ".hidden", "x.ts"), `export const t = ${suite("hidden")};\n`);

    const result = await scanEvalSuites({ root: dir });
    expect(result.suites.map((s) => s.id).sort()).toEqual(["a", "b", "c"]);
    expect(result.sources["b"]).toBe(path.join(dir, "nested", "b.ts"));
    expect(result.warnings).toEqual([]);
    expect(result.errors).toEqual([]);
  });

  it("warns on a duplicate id and reports a module that fails to import", async () => {
    dir = await mkdtemp(path.join(tmpdir(), "promin-evals-"));
    await writeFile(path.join(dir, "one.ts"), `export const s = ${suite("dup")};\n`);
    await writeFile(path.join(dir, "two.ts"), `export const s = ${suite("dup")};\n`);
    await writeFile(path.join(dir, "zz-broken.ts"), 'throw new Error("broken");\n');
    const result = await scanEvalSuites({ root: dir });
    expect(result.suites.map((s) => s.id)).toEqual(["dup"]);
    expect(result.warnings[0]).toContain('duplicate eval suite "dup"');
    expect(result.errors[0]).toContain("broken");
  });

  it("recognises suites structurally", () => {
    expect(isEvalSuiteSeed({ id: "x", dataset: {}, scorers: [] })).toBe(true);
    expect(isEvalSuiteSeed({ id: "", dataset: {}, scorers: [] })).toBe(false);
    expect(isEvalSuiteSeed({ id: "x", dataset: null, scorers: [] })).toBe(false);
    expect(isEvalSuiteSeed({ id: "x", dataset: {} })).toBe(false);
    expect(isEvalSuiteSeed("x")).toBe(false);
  });
});
