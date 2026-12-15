import { describe, expect, test } from "bun:test";
import { z } from "zod";
import { tool } from "../tool.ts";

describe("fluent tool builder", () => {
  test("builds a tool that validates with its schema and returns sync output", async () => {
    const search = tool("search")
      .description("Search records.")
      .input(z.object({ query: z.string() }))
      .execute(({ query }) => `results for ${query}`);

    expect(search.name).toBe("search");
    expect(search.description).toBe("Search records.");
    expect(search.parameters.parse({ query: "birds" })).toEqual({ query: "birds" });
    await expect(search.execute({ query: "birds" })).resolves.toBe("results for birds");
  });

  test("keeps immutable branches independent", () => {
    const named = tool("lookup");
    const described = named.description("Look up a value.");
    const schema = z.object({ id: z.number() });
    const withInput = described.input(schema);
    const a = withInput.execute(({ id }) => id);
    const b = withInput.execute(async ({ id }) => ({ id }));

    expect(a.name).toBe("lookup");
    expect(b.name).toBe("lookup");
    expect(a.parameters).toBe(schema);
    expect(b.parameters).toBe(schema);
  });
});
