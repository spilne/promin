import { expect, it } from "bun:test";
import { mkdtempSync, rmSync, writeFileSync } from "fs";
import { tmpdir } from "os";
import { join, resolve } from "path";

it("reports actionable guidance when the DuckDB native binary is unavailable", async () => {
  const repoRoot = resolve(import.meta.dir, "../../../../..");
  const tempDirectory = mkdtempSync(join(tmpdir(), "duckdb-native-error-"));
  const childTest = join(tempDirectory, "missing-native-binary.test.ts");
  const executorPath = resolve(import.meta.dir, "../duckdb-executor.ts");
  const dataPath = resolve(repoRoot, "packages/data/src/index.ts");

  writeFileSync(
    childTest,
    `import { expect, it, mock } from "bun:test";
mock.module("duckdb-async", () => {
  throw new Error("Cannot find module duckdb.node");
});
it("reports the native install hint", async () => {
  const { DuckDBExecutor } = await import(${JSON.stringify(executorPath)});
  const { DataFrame } = await import(${JSON.stringify(dataPath)});
  await expect(
    DataFrame.fromArray([{ x: 1 }]).withExecutor(new DuckDBExecutor()).collect(),
  ).rejects.toThrow(/native binary could not be loaded.*bun install --force/s);
});\n`,
  );

  try {
    const child = Bun.spawn([process.execPath, "--conditions=@promin/source", "test", childTest], {
      cwd: repoRoot,
      stdout: "pipe",
      stderr: "pipe",
    });
    const [exitCode, stdout, stderr] = await Promise.all([
      child.exited,
      new Response(child.stdout).text(),
      new Response(child.stderr).text(),
    ]);

    expect(exitCode, `${stdout}\n${stderr}`).toBe(0);
  } finally {
    rmSync(tempDirectory, { recursive: true, force: true });
  }
});
