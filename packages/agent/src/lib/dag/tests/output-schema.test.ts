import { describe, expect, it } from "bun:test";

import {
  compileOutputSchema,
  extractJson,
  OutputSchemaError,
  schemaInstruction,
} from "../output-schema.ts";

const schema = {
  type: "object",
  properties: {
    questions: { type: "array", items: { type: "string" } },
  },
  required: ["questions"],
};

describe("output schema", () => {
  it("validates a matching value", () => {
    expect(compileOutputSchema(schema).safeParse({ questions: ["a"] }).success).toBe(true);
    expect(compileOutputSchema(schema).safeParse({ questions: "a" }).success).toBe(false);
  });

  it.each([
    ["a misspelt type", { type: "objct" }],
    ["a nested misspelt type", { type: "object", properties: { a: { type: "strng" } } }],
    ["a non-object top level", { type: "array", items: { type: "string" } }],
    ["not an object at all", "string"],
    ["over 16 KB", { type: "object", description: "x".repeat(17_000) }],
  ])("rejects %s", (_name, bad) => {
    expect(() => compileOutputSchema(bad)).toThrow(OutputSchemaError);
  });

  it("extracts JSON from a fenced reply", () => {
    expect(extractJson('```json\n{"a":1}\n```')).toEqual({ a: 1 });
    expect(extractJson('{"a":1}')).toEqual({ a: 1 });
    expect(() => extractJson("not json")).toThrow(OutputSchemaError);
  });

  it("builds the exact fallback instruction", () => {
    expect(schemaInstruction(schema)).toBe(
      "Reply with one JSON object and nothing else. It must match this JSON Schema:\n" +
        JSON.stringify(schema, null, 2),
    );
  });
});

describe("compileOutputSchema — keyword positions", () => {
  it("accepts a property named type and data that looks like a type keyword", () => {
    const validator = compileOutputSchema({
      type: "object",
      properties: {
        type: { type: "string", enum: ["bug", "feature"] },
        shape: { type: "object", default: { type: "circle" } },
      },
      required: ["type"],
    });

    expect(validator.safeParse({ type: "bug" }).success).toBe(true);
    expect(validator.safeParse({ type: "other" }).success).toBe(false);
  });

  it("still checks type keywords inside nested schemas", () => {
    expect(() =>
      compileOutputSchema({
        type: "object",
        properties: { items: { type: "array", items: { type: "date" } } },
      }),
    ).toThrow("$.properties.items.items.type contains an unknown JSON Schema type");
  });

  it("refuses regex-backed keywords, which could stall validation of model output", () => {
    expect(() =>
      compileOutputSchema({
        type: "object",
        properties: { s: { type: "string", pattern: "^(a+)+$" } },
      }),
    ).toThrow("$.properties.s.pattern is not supported");
    expect(() =>
      compileOutputSchema({ type: "object", patternProperties: { "^x": { type: "string" } } }),
    ).toThrow("$.patternProperties is not supported");
  });

  it("refuses a required list that is not property names", () => {
    expect(() => compileOutputSchema({ type: "object", required: "a" })).toThrow(
      "$.required must be an array of property names",
    );
  });
});
