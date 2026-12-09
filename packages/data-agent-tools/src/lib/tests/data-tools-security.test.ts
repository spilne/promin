import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { mkdir, readdir, symlink } from "node:fs/promises";
import { join } from "node:path";
import { DataFrame } from "@promin/data";
import type { AgentTool, ToolExecuteContext } from "@promin/agent";
import { FakeWallClock } from "@promin/workflow";
import { createDataTools, type DataTools } from "../data-tools.ts";
import { createDataWorkspace, type DataWorkspace } from "../data-workspace.ts";
import { DataToolTimeoutError, DuckDbSandbox } from "../duckdb-sandbox.ts";
import { SqlRejectedError } from "../sql-guard.ts";
import { customerRows, salesRows, tempDir, toCsv, writeText } from "./fixtures.ts";

const ctx: ToolExecuteContext = {
  toolCallId: "sec-1",
  scope: { namespaceId: "acme", resourceId: "analyst", threadId: "t-sec" },
};

async function call<I, O>(t: AgentTool<I, O> | undefined, input: unknown): Promise<O> {
  if (!t) throw new Error("tool not offered");
  return t.execute(t.parameters.parse(input), ctx);
}

async function waitForTimer(clock: FakeWallClock): Promise<void> {
  for (let i = 0; i < 10_000 && clock.pendingCount() === 0; i++) {
    await new Promise((r) => setTimeout(r, 0));
  }
  expect(clock.pendingCount()).toBeGreaterThan(0);
}

describe("data tools security", () => {
  let root: { path: string; cleanup: () => Promise<void> };
  let outside: { path: string; cleanup: () => Promise<void> };
  let workspace: DataWorkspace;
  let tools: DataTools;

  beforeAll(async () => {
    root = await tempDir("data-sec-root-");
    outside = await tempDir("data-sec-outside-");
    await writeText({ path: join(root.path, "customers.csv"), text: toCsv(customerRows()) });
    await writeText({ path: join(root.path, "unregistered.csv"), text: "secret\nhidden\n" });
    await writeText({ path: join(outside.path, "secret.csv"), text: "password\nhunter2\n" });
    await symlink(join(outside.path, "secret.csv"), join(root.path, "link.csv"));
    workspace = createDataWorkspace({
      dataRoot: root.path,
      outputRoot: join(root.path, "out"),
      datasets: [
        { kind: "frame", name: "sales", frame: DataFrame.fromArray(salesRows(100)) },
        { kind: "file", name: "customers", path: "customers.csv" },
      ],
    });
    tools = createDataTools({ workspace });
  });

  afterAll(async () => {
    await workspace.close();
    await root.cleanup();
    await outside.cleanup();
  });

  describe("path confinement", () => {
    for (const [label, path] of [
      ["a parent-relative path", "../secret.csv"],
      ["an absolute path", "/etc/hosts"],
      ["a symlink pointing outside the root", "link.csv"],
    ] as const) {
      it(`refuses a file source given ${label}`, async () => {
        const ws = createDataWorkspace({
          dataRoot: root.path,
          datasets: [{ kind: "file", name: "leak", path }],
        });
        await expect(ws.open()).rejects.toThrow(/escapes the allowed root|not a file/);
      });
    }

    it("refuses a DuckDB database outside the root", async () => {
      const ws = createDataWorkspace({
        dataRoot: root.path,
        datasets: [{ kind: "duckdb", name: "db", database: "../x.duckdb", table: "t" }],
      });
      await expect(ws.open()).rejects.toThrow(/escapes the allowed root/);
    });

    it("refuses file sources without a data root and bad dataset names", async () => {
      await expect(
        createDataWorkspace({ datasets: [{ kind: "file", name: "f", path: "a.csv" }] }).open(),
      ).rejects.toThrow(/configure `dataRoot`/);
      for (const name of ["r_1", "__x", "has space", "a;drop"]) {
        await expect(
          createDataWorkspace({
            datasets: [{ kind: "frame", name, frame: DataFrame.fromArray([]) }],
          }).open(),
        ).rejects.toThrow(/Dataset name/);
      }
    });

    for (const path of ["../escape.csv", "/tmp/escape.csv", "out/../../escape.csv"]) {
      it(`export_dataset refuses ${path}`, async () => {
        await expect(call(tools.export_dataset, { dataset: "customers", path })).rejects.toThrow(
          /escapes the allowed root/,
        );
      });
    }

    it("export_dataset refuses to write through a symlinked directory", async () => {
      await mkdir(join(root.path, "out"), { recursive: true });
      await symlink(outside.path, join(root.path, "out", "linked"));
      await expect(
        call(tools.export_dataset, { dataset: "customers", path: "linked/x.csv" }),
      ).rejects.toThrow(/escapes the allowed root/);
      expect(await readdir(outside.path)).toEqual(["secret.csv"]);
    });
  });

  describe("sql_query read-only enforcement", () => {
    const rejected: Array<[string, RegExp]> = [
      ["DROP VIEW customers", /Only read-only SELECT/],
      ["CREATE TABLE x AS SELECT 1", /Only read-only SELECT/],
      ["INSERT INTO sales VALUES (1)", /Only read-only SELECT/],
      ["UPDATE sales SET amount = 0", /Only read-only SELECT/],
      ["DELETE FROM sales", /Only read-only SELECT/],
      ["COPY sales TO '/tmp/x.csv'", /Only read-only SELECT/],
      ["ATTACH '/tmp/x.duckdb' AS x", /Only read-only SELECT/],
      ["SET enable_external_access = true", /Only read-only SELECT/],
      ["PRAGMA database_list", /Only read-only SELECT/],
      ["INSTALL httpfs", /Only read-only SELECT/],
      ["SELECT 1; DROP VIEW customers", /Only read-only SELECT/],
      ["SELECT 1; SELECT 2", /exactly one SELECT/],
      ["SELECT * FROM read_csv('/etc/passwd')", /Table function read_csv\(\) is not allowed/],
      [`SELECT * FROM read_csv_auto('${"unregistered.csv"}')`, /read_csv_auto\(\) is not allowed/],
      ["SELECT * FROM glob('/*')", /glob\(\) is not allowed/],
      ["SELECT * FROM query('SELECT 1')", /query\(\) is not allowed/],
      ["SELECT * FROM duckdb_settings()", /duckdb_settings\(\) is not allowed/],
      ["SELECT * FROM 'unregistered.csv'", /Unknown dataset "unregistered.csv"/],
      ["SELECT * FROM '/etc/passwd'", /Unknown dataset/],
      ["SELECT * FROM information_schema.tables", /Qualified table names/],
      ["SELECT * FROM memory.main.customers", /Qualified table names/],
      ["SELECT * FROM nope", /Unknown dataset "nope"/],
      [
        "SELECT * FROM customers WHERE customer_id IN (SELECT * FROM read_parquet('x.parquet'))",
        /read_parquet\(\) is not allowed/,
      ],
      ["SELEC 1", /does not parse/],
    ];
    for (const [sql, message] of rejected) {
      it(`rejects: ${sql}`, async () => {
        const error = await call(tools.sql_query, { sql }).then(
          () => null,
          (err: unknown) => err,
        );
        expect(error).toBeInstanceOf(SqlRejectedError);
        expect(String(error)).toMatch(message);
      });
    }

    it("still answers allowed queries after rejections", async () => {
      const result = await call(tools.sql_query, {
        sql: "WITH c AS (SELECT * FROM customers) SELECT COUNT(*) AS n FROM c, range(2)",
      });
      expect(result.preview).toEqual([{ n: 100 }]);
    });

    it("locks DuckDB down even for SQL that skipped the guard", async () => {
      const clock = FakeWallClock.create(0);
      const sandbox = new DuckDbSandbox({
        files: [{ name: "customers", path: join(root.path, "customers.csv"), format: "csv" }],
        tables: [],
        clock,
      });
      const run = (sql: string) =>
        sandbox.run({ timeoutMs: 60_000, work: (executor) => executor.query({ sql }) });
      expect(await run("SELECT COUNT(*) AS n FROM customers")).toEqual([{ n: 50 }]);
      await expect(
        run(`SELECT * FROM read_csv_auto('${join(root.path, "unregistered.csv")}')`),
      ).rejects.toThrow(/disabled by configuration/);
      await expect(
        run(`SELECT * FROM read_csv_auto('${join(root.path, "link.csv")}')`),
      ).rejects.toThrow(/disabled by configuration/);
      await expect(run(`COPY (SELECT 1) TO '${join(outside.path, "x.csv")}'`)).rejects.toThrow(
        /disabled by configuration/,
      );
      await expect(run("SET enable_external_access = true")).rejects.toThrow(/locked/);
      await expect(run(`ATTACH '${join(outside.path, "y.duckdb")}' AS y`)).rejects.toThrow();
      expect(await readdir(outside.path)).toEqual(["secret.csv"]);
      await sandbox.close();
    });
  });

  describe("time limits", () => {
    it("stops a slow DuckDB query and answers the next one from a fresh database", async () => {
      const clock = FakeWallClock.create(0);
      const ws = createDataWorkspace({
        clock,
        limits: { queryTimeoutMs: 1_000 },
        datasets: [{ kind: "frame", name: "sales", frame: DataFrame.fromArray(salesRows(10)) }],
      });
      const slow = createDataTools({ workspace: ws });
      const pending = call(slow.sql_query, {
        sql: "SELECT COUNT(*) AS n FROM range(20000000000) a",
      }).then(
        () => null,
        (err: unknown) => err,
      );
      await waitForTimer(clock);
      clock.advance(1_000);
      expect(await pending).toBeInstanceOf(DataToolTimeoutError);

      const next = call(slow.sql_query, { sql: "SELECT COUNT(*) AS n FROM sales" });
      await waitForTimer(clock);
      expect((await next).preview).toEqual([{ n: 10 }]);
      await ws.close();
    });

    it("stops waiting on the in-memory engine past the time limit", async () => {
      const clock = FakeWallClock.create(0);
      const never = DataFrame.fromFile<Record<string, unknown>>({
        load: () => new Promise<unknown[]>(() => {}),
      });
      const ws = createDataWorkspace({
        engine: "memory",
        clock,
        limits: { queryTimeoutMs: 500 },
        datasets: [{ kind: "frame", name: "stuck", frame: never }],
      });
      const memTools = createDataTools({ workspace: ws });
      const pending = call(memTools.describe_dataset, { dataset: "stuck" }).then(
        () => null,
        (err: unknown) => err,
      );
      await waitForTimer(clock);
      clock.advance(500);
      expect(await pending).toBeInstanceOf(DataToolTimeoutError);
    });

    it("stops when the turn's signal aborts", async () => {
      const controller = new AbortController();
      const ws = createDataWorkspace({
        datasets: [{ kind: "frame", name: "sales", frame: DataFrame.fromArray(salesRows(10)) }],
      });
      const pending = ws
        .sqlQuery({
          scope: "s",
          sql: "SELECT COUNT(*) FROM range(20000000000) a",
          signal: controller.signal,
        })
        .then(
          () => null,
          (err: unknown) => err,
        );
      await new Promise((r) => setTimeout(r, 50));
      controller.abort(new Error("turn cancelled"));
      expect(String(await pending)).toContain("turn cancelled");
      await ws.close();
    });

    it("stops when the signal aborts while the database is still opening", async () => {
      const controller = new AbortController();
      const ws = createDataWorkspace({
        datasets: [{ kind: "frame", name: "sales", frame: DataFrame.fromArray(salesRows(10)) }],
      });
      const pending = ws
        .sqlQuery({
          scope: "s",
          sql: "SELECT COUNT(*) FROM range(20000000000) a",
          signal: controller.signal,
        })
        .then(
          () => null,
          (err: unknown) => err,
        );
      // Before the first query has opened its database.
      await new Promise((r) => setTimeout(r, 0));
      controller.abort(new Error("turn cancelled"));
      expect(String(await pending)).toContain("turn cancelled");
      await ws.close();
    });
  });
});
