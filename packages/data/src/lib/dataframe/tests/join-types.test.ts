import { describe, expect, it } from "bun:test";
import { DataFrame } from "../dataframe.ts";

describe("join result types", () => {
  it("makes nullable-side fields optional and limits semi/anti results to the left", () => {
    const left = DataFrame.fromArray([{ id: 1, name: "left" }]);
    const right = DataFrame.fromArray([{ id: 1, value: "right" }]);
    const leftJoin = left.join(right, { on: "id", type: "left" });
    const leftRow = leftJoin.collectSync()[0]!;
    expect(leftRow.value).toBe("right");
    // @ts-expect-error unmatched rows may omit/null the right-side value
    leftRow.value.toUpperCase();

    const fullJoin = left.join(right, { on: "id", type: "full" });
    const fullRow = fullJoin.collectSync()[0]!;
    expect(fullRow.name).toBe("left");
    // @ts-expect-error either side may be missing on a full join
    fullRow.name.toUpperCase();

    const semiJoin = left.join(right, { on: "id", type: "semi" });
    const semiRow = semiJoin.collectSync()[0]!;
    expect(semiRow.name.toUpperCase()).toBe("LEFT");
    // @ts-expect-error semi joins only return left rows
    expect(semiRow.value).toBeUndefined();
  });
});
