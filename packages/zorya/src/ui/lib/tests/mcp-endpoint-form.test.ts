import { describe, expect, it } from "bun:test";
import { formatNamespaces, parseNamespaces } from "../mcp-endpoint-form.ts";

describe("MCP endpoint namespace editing", () => {
  it("preserves the saved access policy on unrelated edits", () => {
    for (const policy of [[], ["acme", "support"], null]) {
      expect(parseNamespaces(formatNamespaces(policy))).toEqual(policy);
    }
  });

  it("requires an explicit wildcard for unrestricted access", () => {
    expect(parseNamespaces(" , ")).toEqual([]);
    expect(parseNamespaces(" * ")).toBeNull();
  });
});
