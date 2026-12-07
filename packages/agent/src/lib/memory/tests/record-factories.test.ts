import { describe, expect, it } from "bun:test";
import { newEpisode, newFact, normalizeFactText } from "../record-factories.ts";
import type { Fact, FactInput } from "../types.ts";

describe("record factories", () => {
  it("build active facts and episodes with defaults, clamping salience and confidence", () => {
    const append = newFact({ input: { text: "likes tea", source: "model" }, now: 5, current: [] });
    expect(append).toMatchObject({ insert: true, retire: [], retiredAt: 5 });
    const fact = append.fact;
    expect(fact).toMatchObject({
      text: "likes tea",
      createdAt: 5,
      updatedAt: 5,
      retiredAt: null,
      supersededBy: null,
      confidence: 0.6,
    });
    expect(
      newFact({ input: { text: "x", source: "model" }, now: 5, current: [] }).fact.id,
    ).not.toBe(fact.id);

    const at = (salience?: number) =>
      newEpisode({ input: { summary: "s", ...(salience !== undefined && { salience }) }, now: 9 });
    expect(at().salience).toBe(0.5);
    expect(at(Number.NaN).salience).toBe(0.5);
    expect(at(7).salience).toBe(1);
    expect(at(-1).salience).toBe(0);
    expect(at()).toMatchObject({ occurredAt: 9, createdAt: 9, outcome: null, metadata: {} });
  });
});

describe("normalizeFactText", () => {
  it("ignores case, possessives, apostrophes, trailing punctuation and spacing, and nothing else", () => {
    const same = ["User's name is Anton", "user’s name is anton.", "  USER'S  NAME IS ANTON!? "];
    expect(new Set(same.map(normalizeFactText))).toEqual(new Set(["user name is anton"]));
    expect(normalizeFactText("Users name is Anton")).toBe("users name is anton");
    expect(normalizeFactText("lives in Berlin, Germany")).toBe("lives in berlin, germany");
    expect(normalizeFactText(" ?! ")).toBe("");
  });
});

describe("newFact: what an append writes", () => {
  const stored = (params: Partial<Fact> & Pick<Fact, "id" | "text">): Fact => ({
    source: "model",
    createdAt: 1,
    updatedAt: 1,
    retiredAt: null,
    supersededBy: null,
    confidence: 0.6,
    ...params,
  });
  const berlin = stored({ id: "berlin", text: "lives in Berlin" });
  const dog = stored({ id: "dog", text: "has a dog", source: "user", confidence: 1 });
  const append = (input: FactInput, current: Fact[] = [berlin, dog]) =>
    newFact({ input, now: 9, current });

  it("returns the current fact with the same text and inserts nothing", () => {
    expect(append({ text: "Lives in Berlin.", source: "model" })).toEqual({
      fact: berlin,
      insert: false,
      retire: [],
      retiredAt: 9,
    });
    expect(append({ text: "HAS A DOG", source: "model" }).fact).toBe(dog);
    expect(append({ text: "has a dog!", source: "operator" }).fact).toBe(dog);
  });

  it("lets a person's fact replace the model's same text", () => {
    const out = append({ text: "Lives in Berlin.", source: "user" });
    expect(out).toMatchObject({ insert: true, retire: ["berlin"], retiredAt: 9 });
    expect(out.fact).toMatchObject({ text: "Lives in Berlin.", source: "user", createdAt: 9 });
  });

  it("retires the superseded fact, which never counts as the duplicate", () => {
    const reworded = append({ text: "Lives in Berlin!", source: "model", supersedes: "berlin" });
    expect(reworded).toMatchObject({ insert: true, retire: ["berlin"] });
    expect(reworded.fact.id).not.toBe("berlin");

    const merged = append({ text: "has a dog", source: "model", supersedes: "berlin" });
    expect(merged).toEqual({ fact: dog, insert: false, retire: ["berlin"], retiredAt: 9 });

    const both = append({ text: "lives in berlin", source: "user", supersedes: "dog" });
    expect(both).toMatchObject({ insert: true, retire: ["dog", "berlin"] });
  });

  it("ignores retired facts and unknown ids, and always appends a text with no words", () => {
    const retired = stored({ id: "old", text: "lives in Lisbon", retiredAt: 3, supersededBy: "x" });
    const out = append({ text: "lives in Lisbon", source: "model", supersedes: "old" }, [retired]);
    expect(out).toMatchObject({ insert: true, retire: [] });
    expect(append({ text: "new", source: "model", supersedes: "nope" })).toMatchObject({
      insert: true,
      retire: [],
    });
    const blank = stored({ id: "blank", text: "?!" });
    expect(append({ text: "...", source: "model" }, [blank])).toMatchObject({ insert: true });
  });
});
