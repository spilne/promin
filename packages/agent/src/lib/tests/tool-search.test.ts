import { describe, expect, it } from "bun:test";
import { z } from "zod";
import { tool, type AgentTool } from "../tool.ts";
import { searchToolDefinition, searchTools } from "../tool-search.ts";

function make(name: string, description: string): AgentTool<any, any> {
  return tool({ name, description, parameters: z.object({}), execute: async () => "ok" });
}

const tools = Object.fromEntries(
  [
    make("find_jobs", "List jobs by status, priority or owner."),
    make("get_job_context", "Everything the job page shows for one job."),
    make("acknowledge_exception", "Mark an exception as seen."),
    make("list_exceptions", "Open exceptions across jobs and shipments."),
    make("updateShipmentEta", "Set a shipment's expected arrival."),
    make("list_trucks", "Fleet vehicles and their availability."),
  ].map((t) => [t.name, t]),
);

describe("searchTools", () => {
  it("ranks a name match above a description match", () => {
    expect(searchTools({ query: "exceptions", tools })).toEqual([
      "acknowledge_exception",
      "list_exceptions",
    ]);
    expect(searchTools({ query: "job", tools }).slice(0, 2)).toEqual([
      "find_jobs",
      "get_job_context",
    ]);
  });

  it("puts a tool named exactly first", () => {
    expect(searchTools({ query: "list_exceptions", tools })[0]).toBe("list_exceptions");
  });

  it("matches words inside camelCase names", () => {
    expect(searchTools({ query: "shipment eta", tools })[0]).toBe("updateShipmentEta");
  });

  it("finds a tool by what its description says", () => {
    expect(searchTools({ query: "vehicles", tools })).toEqual(["list_trucks"]);
  });

  it("returns nothing when no word matches", () => {
    expect(searchTools({ query: "invoice", tools })).toEqual([]);
  });

  it("caps the result and breaks ties by name", () => {
    const many = Object.fromEntries(
      ["c", "a", "b", "d"].map((s) => [`report_${s}`, make(`report_${s}`, "A report.")]),
    );
    expect(searchTools({ query: "report", tools: many, maxResults: 3 })).toEqual([
      "report_a",
      "report_b",
      "report_c",
    ]);
  });
});

describe("searchToolDefinition", () => {
  it("lists the tools not loaded yet by name", () => {
    const def = searchToolDefinition({ unloaded: ["list_trucks", "find_jobs"] });
    expect(def.description).toContain("Tools not loaded yet: find_jobs, list_trucks.");
  });

  it("cuts a long list off and says how many are left out", () => {
    const names = Array.from(
      { length: 1_000 },
      (_, i) => `tool_number_${String(i).padStart(4, "0")}`,
    );
    const def = searchToolDefinition({ unloaded: names });
    expect(def.description.length).toBeLessThan(5_000);
    expect(def.description).toMatch(/and \d+ more\./);
  });

  it("says so when nothing is left to load", () => {
    expect(searchToolDefinition({ unloaded: [] }).description).toContain(
      "Every tool is loaded already.",
    );
  });
});
