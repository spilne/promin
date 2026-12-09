import { describe, expect, it } from "bun:test";
import { LIVE_SCORER_KINDS } from "../../live/from-recipe.ts";
import { SCORER_SPEC_KINDS } from "../../suite/types.ts";
import { SCORER_CATALOG } from "../catalog.ts";

describe("SCORER_CATALOG", () => {
  it("has exactly one entry per scorer spec kind", () => {
    const kinds = SCORER_CATALOG.map((e) => e.kind);
    expect(new Set(kinds).size).toBe(kinds.length);
    expect([...kinds].sort()).toEqual([...SCORER_SPEC_KINDS].sort());
  });

  it("marks exactly the live-scoring kinds as live", () => {
    const live = SCORER_CATALOG.filter((e) => e.live).map((e) => e.kind);
    expect([...live].sort()).toEqual([...LIVE_SCORER_KINDS].sort());
  });

  it("never offers a kind that needs an expected answer for live scoring", () => {
    for (const entry of SCORER_CATALOG) {
      if (entry.live) expect(entry.needsExpected).toBe(false);
    }
  });

  it("lists a judge field on every judge kind and none on the others", () => {
    for (const entry of SCORER_CATALOG) {
      const hasJudge = entry.fields.some((f) => f.type === "judge");
      expect(hasJudge).toBe(entry.category === "judge");
      expect(entry.defaultThreshold).toBeGreaterThanOrEqual(0);
      expect(entry.defaultThreshold).toBeLessThanOrEqual(1);
    }
  });
});
