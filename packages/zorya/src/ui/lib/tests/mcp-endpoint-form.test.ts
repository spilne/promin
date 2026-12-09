import { describe, expect, it } from "bun:test";
import {
  bindingKey,
  exposedNames,
  formatNamespaces,
  parseNamespaces,
  patchBinding,
} from "../mcp-endpoint-form.ts";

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

describe("MCP endpoint binding editing", () => {
  it("keys bindings by kind, ownership and reference", () => {
    expect(bindingKey({ kind: "tool", tool: "add" })).toBe("tool:add");
    expect(bindingKey({ kind: "tool", tool: "add", private: true })).toBe("tool:own:add");
    expect(bindingKey({ kind: "agent", agent: "add" })).toBe("agent:add");
    expect(bindingKey({ kind: "workflow", workflow: "add", name: "x" })).toBe("workflow:add");
  });

  it("lists a workflow's start and status tools", () => {
    expect(exposedNames({ kind: "workflow", workflow: "refund" })).toEqual([
      "refund",
      "refund_status",
    ]);
    expect(exposedNames({ kind: "agent", agent: "support", name: "ask" })).toEqual(["ask"]);
  });

  it("applies overrides and drops blank ones", () => {
    const pinned = patchBinding({
      binding: { kind: "agent", agent: "support" },
      patch: { version: "v2", name: "ask" },
    });
    expect(pinned).toEqual({ kind: "agent", agent: "support", version: "v2", name: "ask" });
    expect(patchBinding({ binding: pinned, patch: { version: "", name: "" } })).toEqual({
      kind: "agent",
      agent: "support",
    });
    expect(
      patchBinding({
        binding: { kind: "tool", tool: "add", private: true },
        patch: { description: "Sum." },
      }),
    ).toEqual({ kind: "tool", tool: "add", private: true, description: "Sum." });
  });
});
