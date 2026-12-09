import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { DataFrame } from "@promin/data";
import type { AgentTool, ToolExecuteContext } from "@promin/agent";
import { createDataTools, type DataTools } from "../data-tools.ts";
import { createDataWorkspace, type DataWorkspace, type DatasetResult } from "../data-workspace.ts";
import { InMemoryDerivedDatasetStore } from "../derived-dataset-store.ts";
import type { QualityReport } from "../quality-checks.ts";
import {
  customerRows,
  revenueByRegion,
  salesRows,
  tempDir,
  toCsv,
  writeText,
  type SaleRow,
} from "./fixtures.ts";

const ctx = (callId: string): ToolExecuteContext => ({
  toolCallId: callId,
  scope: { namespaceId: "acme", resourceId: "analyst", threadId: "t-1" },
});

/** Parse `raw` like the agent engine does, then run the tool. */
async function call<I, O>(params: {
  tool: AgentTool<I, O> | undefined;
  input: unknown;
  callId?: string;
}): Promise<O> {
  const t = params.tool;
  if (!t) throw new Error("tool not offered");
  return t.execute(t.parameters.parse(params.input), ctx(params.callId ?? "c-0"));
}

const SALES = salesRows(2_000);

for (const engine of ["memory", "duckdb"] as const) {
  describe(`data tools (${engine} engine)`, () => {
    let dir: { path: string; cleanup: () => Promise<void> };
    let out: { path: string; cleanup: () => Promise<void> };
    let workspace: DataWorkspace;
    let tools: DataTools;

    beforeAll(async () => {
      dir = await tempDir("data-tools-");
      out = await tempDir("data-tools-out-");
      await writeText({ path: join(dir.path, "customers.csv"), text: toCsv(customerRows()) });
      workspace = createDataWorkspace({
        engine,
        dataRoot: dir.path,
        outputRoot: out.path,
        limits: { previewRows: 5 },
        datasets: [
          {
            kind: "frame",
            name: "sales",
            description: "One row per sale",
            frame: DataFrame.fromArray(SALES),
          },
          { kind: "file", name: "customers", path: "customers.csv", description: "Customers" },
        ],
      });
      tools = createDataTools({ workspace });
    });

    afterAll(async () => {
      await workspace.close();
      await dir.cleanup();
      await out.cleanup();
    });

    it("offers sql_query only with the duckdb engine", () => {
      expect("sql_query" in tools).toBe(engine === "duckdb");
      expect(tools.export_dataset?.requireApproval).toBe(true);
    });

    it("list_datasets names the registered datasets", async () => {
      const listing = await call({ tool: tools.list_datasets, input: {} });
      expect(listing.datasets).toEqual([
        { name: "sales", kind: "frame", description: "One row per sale" },
        { name: "customers", kind: "file", description: "Customers" },
      ]);
    });

    it("describe_dataset returns schema, row count, profile and a bounded preview", async () => {
      const described = await call({ tool: tools.describe_dataset, input: { dataset: "sales" } });
      expect(described.rowCount).toBe(SALES.length);
      expect(described.columns.map((c) => c.name)).toEqual([
        "id",
        "region",
        "product",
        "year",
        "amount",
        "customer_id",
      ]);
      expect(described.columns.find((c) => c.name === "region")?.type).toBe("string");
      expect(described.columns.find((c) => c.name === "amount")?.type).toBe("number");
      expect(described.preview).toHaveLength(5);
      expect(described.profile.rowsProfiled).toBe(SALES.length);
      expect(described.profile.columns["region"]?.type).toBe("string");
      const amount = described.profile.columns["amount"];
      expect(amount?.type).toBe("numeric");
    });

    it("describe_dataset reads a confined CSV file", async () => {
      const described = await call({
        tool: tools.describe_dataset,
        input: { dataset: "customers", previewRows: 2 },
      });
      expect(described.rowCount).toBe(50);
      expect(described.preview).toEqual([
        { customer_id: 1, segment: "retail" },
        { customer_id: 2, segment: "enterprise" },
      ]);
    });

    it("query_dataset filters, groups, aggregates and sorts into a new handle", async () => {
      const result = await call({
        tool: tools.query_dataset,
        callId: "q-agg",
        input: {
          dataset: "sales",
          filter: [{ column: "year", op: "eq", value: 2024 }],
          groupBy: ["region"],
          aggregate: [
            { name: "revenue", fn: "sum", column: "amount" },
            { name: "orders", fn: "count" },
          ],
          sort: [{ column: "revenue", order: "desc" }],
        },
      });
      const expected = revenueByRegion(SALES.filter((r) => r.year === 2024));
      expect(result.dataset).toMatch(/^r_[0-9a-f]{12}$/);
      expect(result.rowCount).toBe(5);
      expect(result.columns.map((c) => c.name)).toEqual(["region", "revenue", "orders"]);
      expect(result.preview.map((r) => [r["region"], r["revenue"]])).toEqual(
        expected.map((e) => [e.region, e.revenue]),
      );

      // The handle chains into a later call and shows up in list_datasets.
      const top = await call({
        tool: tools.query_dataset,
        callId: "q-top",
        input: {
          dataset: result.dataset,
          filter: [{ column: "orders", op: "gt", value: 0 }],
          limit: 2,
        },
      });
      expect(top.rowCount).toBe(2);
      expect(top.preview[0]?.["region"]).toBe(expected[0]!.region);
      const listing = await call({ tool: tools.list_datasets, input: {} });
      expect(listing.derived.map((d) => d.dataset)).toEqual([top.dataset, result.dataset]);
      expect(listing.derived[1]?.description).toContain("group by region");
    });

    it("query_dataset joins, computes and selects", async () => {
      const result = await call({
        tool: tools.query_dataset,
        callId: "q-join",
        input: {
          dataset: "sales",
          join: { dataset: "customers", on: ["customer_id"] },
          filter: [
            { column: "segment", op: "eq", value: "enterprise" },
            { column: "id", op: "lte", value: 4 },
          ],
          compute: [{ name: "doubled", op: "multiply", left: "amount", right: 2 }],
          select: ["id", "segment", "doubled"],
          sort: [{ column: "id" }],
        },
      });
      const expected = SALES.filter((r) => r.customer_id % 2 === 0 && r.id <= 4).map((r) => ({
        id: r.id,
        segment: "enterprise",
        doubled: r.amount * 2,
      }));
      expect(result.preview).toEqual(expected);
    });

    it("query_dataset supports any-of filters, in, between and text matching", async () => {
      const result = await call({
        tool: tools.query_dataset,
        callId: "q-any",
        input: {
          dataset: "sales",
          match: "any",
          filter: [
            { column: "id", op: "in", values: [1, 2] },
            { column: "id", op: "between", min: 10, max: 11 },
          ],
          select: ["id"],
          sort: [{ column: "id" }],
        },
      });
      expect(result.preview.map((r) => r["id"])).toEqual([1, 2, 10, 11]);
      const text = await call({
        tool: tools.query_dataset,
        callId: "q-text",
        input: {
          dataset: "sales",
          filter: [
            { column: "product", op: "starts_with", value: "p1" },
            { column: "region", op: "contains", value: "or" },
          ],
          groupBy: ["product"],
          aggregate: [{ name: "n", fn: "count" }],
          sort: [{ column: "product" }],
        },
      });
      expect(text.preview.every((r) => String(r["product"]).startsWith("p1"))).toBe(true);
    });

    it("query_dataset refuses unknown columns with a message naming them", async () => {
      await expect(
        call({
          tool: tools.query_dataset,
          input: { dataset: "sales", filter: [{ column: "price", op: "gt", value: 1 }] },
        }),
      ).rejects.toThrow(/unknown column "price"/);
      await expect(call({ tool: tools.query_dataset, input: { dataset: "nope" } })).rejects.toThrow(
        /Unknown dataset "nope"/,
      );
      await expect(
        call({ tool: tools.query_dataset, input: { dataset: "sales", groupBy: ["region"] } }),
      ).rejects.toThrow(/at least one aggregate/);
    });

    it("bounds previews by row count and by characters", async () => {
      expect(() =>
        tools.describe_dataset.parameters.parse({ dataset: "sales", previewRows: 51 }),
      ).toThrow();
      const tight = createDataTools({
        workspace: createDataWorkspace({
          engine,
          limits: { maxPreviewChars: 300 },
          datasets: [{ kind: "frame", name: "sales", frame: DataFrame.fromArray(SALES) }],
        }),
      });
      const described: DatasetResult = await call({
        tool: tight.describe_dataset,
        input: { dataset: "sales", previewRows: 50 },
      });
      expect(described.previewTruncated).toBe(true);
      expect(JSON.stringify(described.preview).length).toBeLessThanOrEqual(300);
    });

    it("data_quality_check runs the data-quality module's checks", async () => {
      const report: QualityReport = await call({
        tool: tools.data_quality_check,
        input: {
          dataset: "sales",
          checks: [
            { check: "not_null", column: "region" },
            { check: "unique", column: "id" },
            { check: "unique", column: "region", severity: "warning" },
            { check: "between", column: "amount", min: 0, max: 500 },
            { check: "in_set", column: "year", values: [2023, 2024] },
            { check: "matches", column: "product", pattern: "^p\\d+$" },
            { check: "row_count", min: 1, max: 10 },
            {
              check: "references",
              column: "customer_id",
              dataset: "customers",
              referenceColumn: "customer_id",
            },
          ],
        },
      });
      expect(report.rowsChecked).toBe(SALES.length);
      expect(report.results.map((r) => r.passed)).toEqual([
        true,
        true,
        false,
        false,
        true,
        true,
        false,
        true,
      ]);
      expect(report.passed).toBe(false);
      expect(report.summary).toEqual({ passed: 5, failed: 2, warnings: 1 });
      const between = report.results[3]!;
      expect(between.failingRows).toBeGreaterThan(0);
      expect(between.sampleFailures?.length).toBeLessThanOrEqual(3);
    });

    it("diff_datasets compares two datasets on a key", async () => {
      const smaller = await call({
        tool: tools.query_dataset,
        callId: "q-small",
        input: { dataset: "sales", filter: [{ column: "id", op: "gt", value: 10 }] },
      });
      const diff = await call({
        tool: tools.diff_datasets,
        input: { before: "sales", after: smaller.dataset, key: "id" },
      });
      expect(diff.summary.removed).toBe(10);
      expect(diff.summary.added).toBe(0);
      expect(diff.summary.unchanged).toBe(SALES.length - 10);
      expect(diff.removedSample.length).toBeLessThanOrEqual(5);
      await expect(
        call({
          tool: tools.diff_datasets,
          input: { before: "sales", after: "customers", key: "id" },
        }),
      ).rejects.toThrow(/key "id" is not a column of customers/);
    });

    it("export_dataset writes a confined file", async () => {
      const top = await call({
        tool: tools.query_dataset,
        callId: "q-export",
        input: {
          dataset: "sales",
          groupBy: ["region"],
          aggregate: [{ name: "revenue", fn: "sum", column: "amount" }],
          sort: [{ column: "region" }],
        },
      });
      const report = await call({
        tool: tools.export_dataset,
        input: { dataset: top.dataset, path: "reports/revenue.csv" },
      });
      expect(report).toMatchObject({ path: "reports/revenue.csv", format: "csv", rows: 5 });
      const text = await readFile(join(out.path, "reports/revenue.csv"), "utf8");
      const expected = revenueByRegion(SALES).sort((a, b) => a.region.localeCompare(b.region));
      expect(text).toBe(
        ["region,revenue", ...expected.map((e) => `${e.region},${e.revenue}`)].join("\n") + "\n",
      );

      const json = await call({
        tool: tools.export_dataset,
        input: { dataset: "customers", path: "customers.jsonl" },
      });
      expect(json.rows).toBe(50);
      const first = (await readFile(join(out.path, "customers.jsonl"), "utf8")).split("\n")[0];
      expect(JSON.parse(first ?? "")).toEqual({ customer_id: 1, segment: "retail" });
    });
  });
}

describe("data tools (duckdb engine): SQL and parquet", () => {
  let dir: { path: string; cleanup: () => Promise<void> };
  let workspace: DataWorkspace;
  let tools: DataTools;
  const rows: SaleRow[] = salesRows(1_000);

  beforeAll(async () => {
    dir = await tempDir("data-tools-sql-");
    await writeText({ path: join(dir.path, "customers.csv"), text: toCsv(customerRows()) });
    workspace = createDataWorkspace({
      dataRoot: dir.path,
      outputRoot: join(dir.path, "out"),
      datasets: [
        { kind: "frame", name: "sales", frame: DataFrame.fromArray(rows) },
        { kind: "file", name: "customers", path: "customers.csv" },
      ],
    });
    tools = createDataTools({ workspace });
  });

  afterAll(async () => {
    await workspace.close();
    await dir.cleanup();
  });

  it("sql_query runs a read-only aggregate and returns a handle", async () => {
    const result = await call({
      tool: tools.sql_query,
      callId: "s-1",
      input: {
        sql: `SELECT c.segment, SUM(s.amount) AS revenue, COUNT(*) AS orders
              FROM sales s JOIN customers c USING (customer_id)
              GROUP BY c.segment ORDER BY c.segment;`,
      },
    });
    const enterprise = rows.filter((r) => r.customer_id % 2 === 0);
    expect(result.rowCount).toBe(2);
    expect(result.columns.map((c) => c.name)).toEqual(["segment", "revenue", "orders"]);
    expect(result.preview[0]).toEqual({
      segment: "enterprise",
      revenue: enterprise.reduce((sum, r) => sum + r.amount, 0),
      orders: enterprise.length,
    });

    // A SQL handle chains into query_dataset ...
    const filtered = await call({
      tool: tools.query_dataset,
      callId: "s-2",
      input: {
        dataset: result.dataset,
        filter: [{ column: "segment", op: "eq", value: "retail" }],
      },
    });
    expect(filtered.rowCount).toBe(1);
    // ... and a query handle into SQL.
    const fromQuery = await call({
      tool: tools.sql_query,
      callId: "s-3",
      input: { sql: `SELECT orders * 2 AS twice FROM ${filtered.dataset}` },
    });
    expect(fromQuery.preview).toEqual([{ twice: (rows.length - enterprise.length) * 2 }]);
    // SQL over a SQL handle, with a window function.
    const ranked = await call({
      tool: tools.sql_query,
      callId: "s-4",
      input: {
        sql: `WITH r AS (SELECT segment, RANK() OVER (ORDER BY revenue DESC) AS rk FROM ${result.dataset})
              SELECT * FROM r WHERE rk = 1`,
      },
    });
    expect(ranked.rowCount).toBe(1);
  });

  it("reports the full row count but previews only a few rows", async () => {
    const result = await call({
      tool: tools.sql_query,
      callId: "s-5",
      input: { sql: "SELECT * FROM sales", previewRows: 3 },
    });
    expect(result.rowCount).toBe(rows.length);
    expect(result.preview).toHaveLength(3);
  });

  it("exports parquet that DuckDB can read back", async () => {
    const report = await call({
      tool: tools.export_dataset,
      input: { dataset: "customers", path: "customers.parquet" },
    });
    expect(report.format).toBe("parquet");
    const reread = createDataWorkspace({
      dataRoot: join(dir.path, "out"),
      datasets: [{ kind: "file", name: "exported", path: "customers.parquet" }],
    });
    const described = await reread.describeDataset({ scope: "s", dataset: "exported" });
    expect(described.rowCount).toBe(50);
    await reread.close();
  });

  it("reads tables of a DuckDB database file, attached read-only", async () => {
    const { DuckDBExecutor } = await import("@promin/duckdb");
    const writer = new DuckDBExecutor();
    const dbPath = join(dir.path, "warehouse.duckdb");
    await writer.exec(`ATTACH '${dbPath}' AS w`);
    await writer.exec(
      "CREATE TABLE w.orders AS SELECT range AS id, range % 4 AS shop FROM range(100)",
    );
    await writer.exec("CREATE TABLE w.secrets AS SELECT 'hunter2' AS password");
    await writer.exec("DETACH w");
    await writer.close();

    const store = new InMemoryDerivedDatasetStore();
    const warehouse = createDataWorkspace({
      dataRoot: dir.path,
      store,
      datasets: [{ kind: "duckdb", name: "orders", database: "warehouse.duckdb", table: "orders" }],
    });
    const whTools = createDataTools({ workspace: warehouse });
    const result = await call({
      tool: whTools.query_dataset,
      input: {
        dataset: "orders",
        groupBy: ["shop"],
        aggregate: [{ name: "n", fn: "count" }],
        sort: [{ column: "shop" }],
      },
    });
    expect(result.preview).toEqual([
      { shop: 0, n: 25 },
      { shop: 1, n: 25 },
      { shop: 2, n: 25 },
      { shop: 3, n: 25 },
    ]);
    // Other tables of the attached database stay out of reach.
    await expect(
      call({ tool: whTools.sql_query, input: { sql: "SELECT * FROM secrets" } }),
    ).rejects.toThrow(/Unknown dataset "secrets"/);
    await expect(
      call({ tool: whTools.sql_query, input: { sql: "SELECT * FROM __source_db_0.main.secrets" } }),
    ).rejects.toThrow(/Qualified table names are not allowed/);
    await warehouse.close();
  });
});
