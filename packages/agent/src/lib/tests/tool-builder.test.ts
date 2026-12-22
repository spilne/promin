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

  test("configures options immutably after input", () => {
    const input = z.object({ id: z.number() });
    const base = tool("lookup").description("Look up.").input(input);
    const configured = base.configure({ requireApproval: true, idempotent: true, timeoutMs: 250 });
    const a = configured.execute(({ id }) => id);
    const b = base.execute(({ id }) => id);
    const c = configured.configure({ requireApproval: false }).execute(({ id }) => id);

    expect(a).toMatchObject({ requireApproval: true, idempotent: true, timeoutMs: 250 });
    expect(b).not.toHaveProperty("requireApproval");
    expect(b).not.toHaveProperty("idempotent");
    expect(b).not.toHaveProperty("timeoutMs");
    expect(c.requireApproval).toBe(false);
    expect(a.parameters).toBe(input);
    expect(a.name).toBe("lookup");
  });

  test("ignores extra runtime keys passed to configure", () => {
    // A wider object, as an untyped caller would pass: no literal excess-key check.
    const options = { name: "overridden", execute: "no", parameters: "no", timeoutMs: 5 };
    const built = tool("safe")
      .description("Safe.")
      .input(z.object({}))
      .configure(options)
      .execute(() => "ok");

    expect(built.name).toBe("safe");
    expect(typeof built.execute).toBe("function");
    expect(built.parameters.parse({})).toEqual({});
  });

  test("rejects blank fluent names", () => {
    expect(() => tool("  ")).toThrow(/name must not be blank/i);
  });

  test("supports zero argument tools and preserves async output", async () => {
    const ping = tool("ping")
      .description("Ping.")
      .execute(async () => "pong");

    const gated = tool("ping")
      .description("Ping.")
      .configure({ requireApproval: true })
      .execute(() => "pong");
    expect(gated.requireApproval).toBe(true);
    expect(ping.parameters.parse({})).toEqual({});
    await expect(ping.execute({})).resolves.toBe("pong");
  });
});
