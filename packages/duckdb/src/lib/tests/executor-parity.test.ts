import { afterAll, describe, it, expect } from "bun:test";
import { ArrayExecutor, DataFrame, col, exprAgg } from "@promin/data";
import { DuckDBExecutor } from "../duckdb-executor.ts";
import { AutoExecutor } from "../auto-executor.ts";

describe("executor parity", () => {
  const duck = new DuckDBExecutor({ arrow: false });
  const auto = new AutoExecutor({ threshold: 0 });
  afterAll(async () => {
    await duck.close();
    await auto.close();
  });

  for (const executor of [new ArrayExecutor(), duck, auto]) {
    describe(executor.constructor.name, () => {
      it("ignores nulls and absent values in counts and averages", async () => {
        const data = [
          { group: "a" },
          { group: "a", value: 2 },
          { group: "a", value: null },
          { group: "b", value: null },
          { group: "b", value: 8 },
        ];
        // More than 1,000 rows exercise AutoExecutor's analytical SQL path.
        const rows = Array.from({ length: 220 }, () => data).flat();
        const result = await DataFrame.fromArray(rows)
          .withExecutor(executor)
          .groupBy("group")
          .agg({
            value: "count",
            mean: exprAgg({ expr: col("value"), agg: "avg" }),
            none: exprAgg({ expr: col("value"), agg: "sum", filter: col("value").gt(100) }),
          })
          .sort("group")
          .collect();
        expect(result).toEqual([
          { group: "a", value: 220, mean: 2, none: 0 },
          { group: "b", value: 220, mean: 8, none: 0 },
        ]);
      });

      it("lets callbacks distinguish absent keys from explicit nulls", async () => {
        const rows = [{ id: 1, value: 1 }, { id: 2, value: null }, { id: 3 }];
        const result = await DataFrame.fromArray(rows)
          .withExecutor(executor)
          .filter((row) => row.value == null)
          .withColumn("label", (row) => (Object.hasOwn(row, "value") ? "null" : "missing"))
          .sort("id")
          .collect();
        expect(result).toEqual([
          { id: 2, value: null, label: "null" },
          { id: 3, label: "missing" },
        ]);
      });

      it("returns a global aggregate for empty sources and empty query results", async () => {
        for (const rows of [[], [{ value: 1 }]]) {
          const result = await DataFrame.fromArray<{ value: number }>(rows)
            .withExecutor(executor)
            .filter(col("value").gt(1))
            .groupBy()
            .agg({
              total: exprAgg({ expr: col("value"), agg: "sum" }),
              count: exprAgg({ expr: col("value"), agg: "count" }),
            })
            .collect();
          expect(result).toEqual([{ total: 0, count: 0 }]);
        }
      });

      it("honors a secondary key when scores tie", async () => {
        const rows = [
          { id: "b", score: 1 },
          { id: "a", score: 1 },
          { id: "c", score: 0 },
        ];
        const sorted = await DataFrame.fromArray(rows)
          .withExecutor(executor)
          .sort([
            { column: "score", order: "desc" },
            { column: "id", order: "asc" },
          ])
          .collect();
        expect(sorted.map((row) => row.id)).toEqual(["a", "b", "c"]);
      });
    });
  }
});
