import { describe, expect, it } from "bun:test";
import { QuerySpecSchema, conditionExpr, plannedColumns, type QuerySpec } from "../query-spec.ts";

const spec = (input: unknown): QuerySpec => QuerySpecSchema.parse(input);

describe("plannedColumns", () => {
  const input = ["id", "region", "amount"];

  it("tracks columns through join, compute, aggregate and select", () => {
    expect(
      plannedColumns({
        spec: spec({ dataset: "s", join: { dataset: "c", on: ["id"] } }),
        input,
        joinInput: ["id", "segment"],
      }),
    ).toEqual(["id", "region", "amount", "segment"]);
    expect(
      plannedColumns({
        spec: spec({ dataset: "s", join: { dataset: "c", on: ["id"], type: "semi" } }),
        input,
        joinInput: ["id", "segment"],
      }),
    ).toEqual(input);
    expect(
      plannedColumns({
        spec: spec({
          dataset: "s",
          compute: [{ name: "twice", op: "multiply", left: "amount", right: 2 }],
          groupBy: ["region"],
          aggregate: [{ name: "total", fn: "sum", column: "twice" }],
        }),
        input,
      }),
    ).toEqual(["region", "total"]);
    expect(
      plannedColumns({ spec: spec({ dataset: "s", select: ["amount", "id"] }), input }),
    ).toEqual(["amount", "id"]);
  });

  it("names the problem when a spec does not fit the columns", () => {
    const cases: Array<[unknown, RegExp, string[]?]> = [
      [{ dataset: "s", sort: [{ column: "nope" }] }, /sort: unknown column "nope"/],
      [
        { dataset: "s", join: { dataset: "c", on: ["id"] } },
        /both datasets have column\(s\) region/,
        ["id", "region"],
      ],
      [{ dataset: "s", join: { dataset: "c", on: ["k"] } }, /join: unknown column "k"/, ["k"]],
      [
        { dataset: "s", compute: [{ name: "amount", op: "add", left: "id", right: 1 }] },
        /already exists/,
      ],
      [{ dataset: "s", aggregate: [{ name: "x", fn: "sum" }] }, /sum needs a column/],
      [
        {
          dataset: "s",
          aggregate: [
            { name: "x", fn: "count" },
            { name: "x", fn: "max", column: "id" },
          ],
        },
        /used twice/,
      ],
      [
        { dataset: "s", groupBy: ["region"], aggregate: [{ name: "region", fn: "count" }] },
        /used twice/,
      ],
      [{ dataset: "s", filter: [{ column: "id", op: "in" }] }, /non-empty `values`/],
      [{ dataset: "s", filter: [{ column: "id", op: "between", min: 1 }] }, /`min` and `max`/],
      [{ dataset: "s", filter: [{ column: "id", op: "contains", value: 3 }] }, /must be a string/],
      [{ dataset: "s", filter: [{ column: "id", op: "gt", value: true }] }, /number or a string/],
    ];
    for (const [raw, message, joinInput] of cases) {
      expect(() =>
        plannedColumns({ spec: spec(raw), input, ...(joinInput && { joinInput }) }),
      ).toThrow(message);
    }
  });
});

describe("conditionExpr", () => {
  it("maps eq null to IS NULL and builds SQL-compilable expressions", () => {
    expect(conditionExpr({ column: "x", op: "eq", value: null }).ast).toEqual({
      type: "unary",
      op: "IS NULL",
      operand: { type: "col", name: "x" },
    });
    const notIn = conditionExpr({ column: "x", op: "not_in", values: ["a", 1] });
    expect(notIn.fn({ x: "b" })).toBe(true);
    expect(notIn.fn({ x: 1 })).toBe(false);
  });
});
