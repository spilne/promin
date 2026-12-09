import { afterAll, describe, expect, it } from "bun:test";
import { DataFrame, col, exprAgg, lit } from "@promin/data";
import { DuckDBExecutor } from "../duckdb-executor.ts";

const duckdb = new DuckDBExecutor();
afterAll(() => duckdb.close());

type Row = Record<string, unknown>;

function df(data: Row[]): DataFrame<Row> {
  return DataFrame.fromArray(data).withExecutor(duckdb);
}

describe("DuckDBExecutor tables and raw statements", () => {
  it("table() reads a view created with exec() in place", async () => {
    await duckdb.exec(
      "CREATE OR REPLACE VIEW numbers AS SELECT range AS n, range % 3 AS bucket FROM range(10)",
    );
    const rows = await duckdb.table("numbers").filter(col("n").gte(7)).sort("n").collect();
    expect(rows.map((r) => r["n"])).toEqual([7, 8, 9]);
  });

  it("registerTable() loads rows into a temp table query() can read", async () => {
    await duckdb.registerTable({
      name: "people",
      rows: [
        { name: "Ann", age: 30 },
        { name: "Bob", age: 40 },
      ],
    });
    const rows = await duckdb.query<{ total: number }>({
      sql: "SELECT SUM(age) AS total FROM people WHERE name <> ?",
      params: ["Bob"],
    });
    expect(rows).toEqual([{ total: 30 }]);
    // Registering again replaces the table.
    await duckdb.registerTable({ name: "people", rows: [{ name: "Cy", age: 5 }] });
    expect(await duckdb.query({ sql: "SELECT COUNT(*) AS n FROM people" })).toEqual([{ n: 1 }]);
  });

  it("exposes the temp directory it writes intermediate files to", () => {
    expect(duckdb.tempDirectory.length).toBeGreaterThan(0);
  });
});

describe("DuckDBExecutor plan compilation", () => {
  const data: Row[] = [
    { region: "eu", country: "de", amount: 10 },
    { region: "eu", country: "fr", amount: 30 },
    { region: "us", country: "us", amount: 20 },
    { region: "eu", country: "de", amount: 5 },
  ];

  it("sorts by several columns", async () => {
    const rows = await df(data)
      .sort([
        { column: "region", order: "asc" },
        { column: "amount", order: "desc" },
      ])
      .collect();
    expect(rows.map((r) => r["amount"])).toEqual([30, 10, 5, 20]);
  });

  it("aggregates the whole input when there are no group columns", async () => {
    const rows = await df(data)
      .groupBy()
      .agg({ total: exprAgg({ expr: col("amount"), agg: "sum" }) })
      .collect();
    expect(rows).toEqual([{ total: 65 }]);
  });

  it("compiles expression aggregates with aliases and filters", async () => {
    const rows = await df(data)
      .groupBy("region")
      .agg({
        rows: exprAgg({ expr: lit(1), agg: "count" }),
        total: exprAgg({ expr: col("amount"), agg: "sum" }),
        big: exprAgg({ expr: col("amount"), agg: "sum", filter: col("amount").gt(9) }),
      })
      .sort("region")
      .collect();
    expect(rows).toEqual([
      { region: "eu", rows: 3, total: 45, big: 40 },
      { region: "us", rows: 1, total: 20, big: 20 },
    ]);
  });

  it("joins on several columns and runs semi / anti joins", async () => {
    const left = df([
      { a: 1, b: "x", v: 1 },
      { a: 1, b: "y", v: 2 },
      { a: 2, b: "x", v: 3 },
    ]);
    const right = df([
      { a: 1, b: "x", w: 10 },
      { a: 2, b: "x", w: 30 },
    ]);
    const inner = await left
      .join(right, { on: ["a", "b"] })
      .sort("v")
      .collect();
    expect(inner.map((r) => [r["v"], r["w"]])).toEqual([
      [1, 10],
      [3, 30],
    ]);
    const semi = await left
      .join(right, { on: ["a", "b"], type: "semi" })
      .sort("v")
      .collect();
    expect(semi.map((r) => r["v"])).toEqual([1, 3]);
    const anti = await left.join(right, { on: ["a", "b"], type: "anti" }).collect();
    expect(anti.map((r) => r["v"])).toEqual([2]);
  });

  it("keeps quotes in filter literals and column names inert", async () => {
    const rows = await df([
      { 'we"ird': "O'Brien", n: 1 },
      { 'we"ird': "x' OR 1=1 --", n: 2 },
      { 'we"ird': "other", n: 3 },
    ])
      .filter(col('we"ird').eq("O'Brien"))
      .collect();
    expect(rows.map((r) => r["n"])).toEqual([1]);
  });
});
