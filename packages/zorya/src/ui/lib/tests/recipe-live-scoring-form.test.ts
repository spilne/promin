import { describe, expect, it } from "bun:test";
import {
  buildLiveScoring,
  initLiveScoringForm,
  toggleLiveScorer,
} from "../recipe-live-scoring-form.ts";

describe("recipe live-scoring form", () => {
  it("round-trips a recipe's live scoring", () => {
    const recipe = {
      scorerRefs: ["toxicity", "latency"],
      sampling: { rate: 0.25 },
      maxConcurrent: 2,
    };
    const form = initLiveScoringForm(recipe);
    expect(form).toEqual({
      scorerRefs: ["toxicity", "latency"],
      ratePercent: "25",
      maxConcurrent: "2",
    });
    expect(buildLiveScoring(form)).toEqual({ liveScoring: recipe });
  });

  it("omits the field when no scorer is picked and blank fields when unset", () => {
    expect(buildLiveScoring(initLiveScoringForm(undefined))).toEqual({ liveScoring: undefined });
    const picked = toggleLiveScorer({ form: initLiveScoringForm(undefined), ref: "bias" });
    expect(buildLiveScoring(picked)).toEqual({ liveScoring: { scorerRefs: ["bias"] } });
    expect(toggleLiveScorer({ form: picked, ref: "bias" }).scorerRefs).toEqual([]);
  });

  it("names a bad rate or concurrency", () => {
    const base = { scorerRefs: ["bias"], ratePercent: "", maxConcurrent: "" };
    expect(buildLiveScoring({ ...base, ratePercent: "150" })).toEqual({
      error: expect.stringContaining("sample rate"),
    });
    expect(buildLiveScoring({ ...base, maxConcurrent: "0" })).toEqual({
      error: expect.stringContaining("max scored at once"),
    });
  });
});
