import { describe, expect, it } from "bun:test";
import { DataFrame } from "@promin/data";
import { createDataWorkspace } from "../data-workspace.ts";
import { InMemoryDerivedDatasetStore } from "../derived-dataset-store.ts";
import type { QuerySpec } from "../query-spec.ts";
import { salesRows } from "./fixtures.ts";

const SALES = salesRows(500);
const SPEC: QuerySpec = {
  dataset: "sales",
  match: "all",
  groupBy: ["region"],
  aggregate: [{ name: "revenue", fn: "sum", column: "amount" }],
  sort: [{ column: "region", order: "asc" }],
};

function workspace(params: { store: InMemoryDerivedDatasetStore; engine: "memory" | "duckdb" }) {
  return createDataWorkspace({
    engine: params.engine,
    store: params.store,
    datasets: [{ kind: "frame", name: "sales", frame: DataFrame.fromArray(SALES) }],
  });
}

for (const engine of ["memory", "duckdb"] as const) {
  describe(`derived dataset handles (${engine} engine)`, () => {
    it("derive the id from the tool call id, so a re-run call records the same handle", async () => {
      const store = new InMemoryDerivedDatasetStore();
      const ws = workspace({ store, engine });
      const first = await ws.queryDataset({ scope: "ns/u/t", callId: "call-7", spec: SPEC });
      const again = await ws.queryDataset({ scope: "ns/u/t", callId: "call-7", spec: SPEC });
      const other = await ws.queryDataset({ scope: "ns/u/t", callId: "call-8", spec: SPEC });
      const otherThread = await ws.queryDataset({ scope: "ns/u/t2", callId: "call-7", spec: SPEC });
      expect(again.dataset).toBe(first.dataset);
      expect(other.dataset).not.toBe(first.dataset);
      expect(otherThread.dataset).not.toBe(first.dataset);
      expect(await store.list({ scope: "ns/u/t", limit: 10 })).toHaveLength(2);
      await ws.close();
    });

    it("rebuild a handle from its recorded recipe in a new process", async () => {
      const store = new InMemoryDerivedDatasetStore();
      const before = workspace({ store, engine });
      const grouped = await before.queryDataset({ scope: "s", callId: "c1", spec: SPEC });
      const top = await before.queryDataset({
        scope: "s",
        callId: "c2",
        spec: {
          dataset: grouped.dataset,
          match: "all",
          sort: [{ column: "revenue", order: "desc" }],
          limit: 1,
        },
      });
      await before.close();

      // A replayed turn resumes elsewhere: same store, fresh workspace.
      const after = workspace({ store, engine });
      const described = await after.describeDataset({ scope: "s", dataset: top.dataset });
      expect(described.preview).toEqual(top.preview);
      expect(described.rowCount).toBe(1);
      await expect(after.describeDataset({ scope: "other", dataset: top.dataset })).rejects.toThrow(
        /Unknown dataset/,
      );
      await after.close();
    });
  });
}

describe("derived dataset handles from SQL", () => {
  it("rebuild a SQL handle and the query handles it reads in a new process", async () => {
    const store = new InMemoryDerivedDatasetStore();
    const before = workspace({ store, engine: "duckdb" });
    const big = await before.queryDataset({
      scope: "s",
      callId: "c1",
      spec: {
        dataset: "sales",
        match: "all",
        filter: [{ column: "amount", op: "gte", value: 500 }],
      },
    });
    const sql = await before.sqlQuery({
      scope: "s",
      callId: "c2",
      sql: `SELECT region, COUNT(*) AS n FROM ${big.dataset} GROUP BY region ORDER BY region`,
    });
    await before.close();

    const after = workspace({ store, engine: "duckdb" });
    const again = await after.queryDataset({
      scope: "s",
      callId: "c3",
      spec: { dataset: sql.dataset, match: "all", sort: [{ column: "region", order: "asc" }] },
    });
    expect(again.preview).toEqual(sql.preview);
    expect(again.rowCount).toBe(5);
    await after.close();
  });
});

describe("InMemoryDerivedDatasetStore", () => {
  it("keeps the newest records per scope", async () => {
    const store = new InMemoryDerivedDatasetStore({ maxPerScope: 2 });
    for (const id of ["a", "b", "c"]) {
      await store.put({
        scope: "s",
        record: { id, description: id, columns: [], recipe: { kind: "sql", sql: "SELECT 1" } },
      });
    }
    expect((await store.list({ scope: "s", limit: 10 })).map((r) => r.id)).toEqual(["c", "b"]);
    expect(await store.get({ scope: "s", id: "a" })).toBeUndefined();
  });
});
