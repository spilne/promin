import { describe, expect, it } from "bun:test";

import { recipeIssues } from "../recipe-schema.ts";

const ok = {
  nodes: [
    {
      id: "n1",
      kind: "agent",
      agentId: "a",
      inputs: { task: { kind: "initial", path: "task" } },
    },
  ],
  edges: [],
  entry: ["n1"],
  terminals: ["n1"],
};

describe("DAG recipe schema", () => {
  it("accepts a minimal agent recipe", () => {
    expect(recipeIssues(ok)).toEqual([]);
  });

  it("names the path of each mistake in a near-miss recipe", () => {
    const issues = recipeIssues({
      ...ok,
      nodes: [
        { id: "n1", kind: "Agent", agentId: "a", inputs: {} },
        { id: "n.2", kind: "agent", agentId: "a", inputs: {}, foreach: {} },
      ],
    });
    expect(issues.some((issue) => issue.startsWith("nodes[0].kind"))).toBe(true);
    expect(issues.some((issue) => issue.startsWith("nodes[1].id"))).toBe(true);
    expect(issues.some((issue) => issue.startsWith("nodes[1]") && issue.includes("foreach"))).toBe(
      true,
    );
  });

  it("rejects a node without kind", () => {
    expect(
      recipeIssues({
        ...ok,
        nodes: [{ id: "n1", agentId: "a", inputs: {} }],
      })[0],
    ).toMatch(/^nodes\[0\]/);
  });

  it("rejects the removed outputPath", () => {
    expect(recipeIssues({ ...ok, nodes: [{ ...ok.nodes[0], outputPath: "text" }] }).length).toBe(1);
  });

  it("rejects a condition nested deeper than 8", () => {
    let condition: unknown = { kind: "exists", path: "x" };
    for (let i = 0; i < 8; i++) condition = { kind: "not", of: condition };
    const issues = recipeIssues({
      ...ok,
      nodes: [ok.nodes[0], { ...ok.nodes[0], id: "n2" }],
      edges: [{ from: "n1", to: "n2", condition }],
    });
    expect(issues.some((issue) => issue.startsWith("edges[0].condition"))).toBe(true);
  });

  it("rejects invalid transform sizes and join modes at the node", () => {
    const transform = {
      id: "t",
      kind: "transform",
      inputs: { x: { kind: "literal", value: [] } },
      from: "x",
    };
    for (const node of [
      {
        ...transform,
        ops: Array.from({ length: 17 }, () => ({ op: "count" })),
      },
      { ...transform, ops: [] },
      { ...ok.nodes[0], join: "some" },
    ]) {
      expect(
        recipeIssues({ ...ok, nodes: [node] }).some((issue) => issue.startsWith("nodes[0]")),
      ).toBe(true);
    }
  });

  it("refuses a recipe whose output schema is unusable", () => {
    for (const schema of [
      { type: "objct" },
      { type: "array" },
      "x",
      { type: "object", description: "x".repeat(17_000) },
    ]) {
      const issues = recipeIssues({
        ...ok,
        nodes: [{ ...ok.nodes[0], output: { schema } }],
      });
      expect(issues.some((issue) => issue.startsWith("nodes[0].output.schema"))).toBe(true);
    }
  });

  it("checks forEach bounds and required fields", () => {
    for (const forEach of [
      { items: { kind: "initial", path: "items" }, as: "item", maxItems: 0 },
      { items: { kind: "initial", path: "items" }, as: "item", maxItems: 101 },
      { items: { kind: "initial", path: "items" }, as: "item", maxItems: "8" },
      {
        items: { kind: "initial", path: "items" },
        as: "item",
        maxItems: 8,
        concurrency: 17,
      },
      { items: { kind: "initial", path: "items" }, maxItems: 8 },
    ]) {
      const issues = recipeIssues({
        ...ok,
        nodes: [{ ...ok.nodes[0], forEach }],
      });
      expect(issues.some((issue) => issue.startsWith("nodes[0].forEach"))).toBe(true);
    }
  });

  it("checks repeat bounds and its condition", () => {
    for (const repeat of [
      { until: { kind: "exists", path: "done" }, maxIterations: 1 },
      { until: { kind: "exists", path: "done" }, maxIterations: 21 },
      { until: { kind: "exists", path: "done" }, maxIterations: "2" },
      { maxIterations: 2 },
    ]) {
      const issues = recipeIssues({
        ...ok,
        nodes: [{ ...ok.nodes[0], repeat }],
      });
      expect(issues.some((issue) => issue.startsWith("nodes[0].repeat"))).toBe(true);
    }
  });

  it("checks decide question bounds and names", () => {
    const decide = {
      id: "triage",
      kind: "decide",
      model: { provider: "test", id: "m" },
      inputs: {},
      questions: {
        team: {
          type: "choice",
          instructions: "Which team?",
          options: [{ name: "billing" }, { name: "technical" }],
        },
        urgency: {
          type: "score",
          instructions: "How urgent?",
          levels: ["low", "high"],
        },
        refund: { type: "yesno", instructions: "Refund?" },
      },
    };
    expect(
      recipeIssues({ ...ok, nodes: [decide], entry: ["triage"], terminals: ["triage"] }),
    ).toEqual([]);

    for (const questions of [
      {},
      { "bad.name": { type: "yesno", instructions: "Bad name" } },
      {
        team: {
          type: "choice",
          instructions: "Duplicate options",
          options: [{ name: "same" }, { name: "same" }],
        },
      },
      {
        team: {
          type: "choice",
          instructions: "Too few options",
          options: [{ name: "one" }],
        },
      },
      {
        urgency: {
          type: "score",
          instructions: "Too few levels",
          levels: ["only"],
        },
      },
    ]) {
      const issues = recipeIssues({
        ...ok,
        nodes: [{ ...decide, questions }],
        entry: ["triage"],
        terminals: ["triage"],
      });
      expect(issues.some((issue) => issue.startsWith("nodes[0].questions"))).toBe(true);
    }
  });
});

describe("DAG recipe schema — limits and names", () => {
  it("rejects deep conditions quickly, before parsing them", () => {
    let condition: Record<string, unknown> = { kind: "exists", path: "x" };
    for (let depth = 0; depth < 5_000; depth++) condition = { kind: "not", of: condition };
    const started = performance.now();

    const issues = recipeIssues({
      ...ok,
      nodes: [...ok.nodes, { id: "n2", kind: "agent", agentId: "a", inputs: {} }],
      edges: [{ from: "n1", to: "n2", condition }],
      terminals: ["n2"],
    });

    expect(issues).toEqual(["edges[0].condition: condition nesting exceeds 8"]);
    expect(performance.now() - started).toBeLessThan(1_000);
  });

  it("rejects node ids an object inherits", () => {
    for (const id of ["__proto__", "constructor", "toString"]) {
      const issues = recipeIssues({
        ...ok,
        nodes: [{ ...ok.nodes[0], id }],
        entry: [id],
        terminals: [id],
      });
      expect(issues).toContain("nodes[0].id: is a reserved name");
    }
  });

  it("rejects empty names, an empty recipe and empty combinators", () => {
    expect(recipeIssues({ ...ok, nodes: [{ ...ok.nodes[0], agentId: "" }] })).toEqual([
      expect.stringContaining("nodes[0].agentId"),
    ]);
    expect(recipeIssues({ ...ok, nodes: [], entry: [], terminals: [] })).toEqual([
      expect.stringContaining("nodes"),
    ]);
    expect(
      recipeIssues({
        ...ok,
        nodes: [
          {
            ...ok.nodes[0],
            repeat: { until: { kind: "and", all: [] }, maxIterations: 2 },
          },
        ],
      }),
    ).toEqual([expect.stringContaining("nodes[0].repeat.until.all")]);
  });

  it("rejects an approval timeout policy without a timeout", () => {
    expect(
      recipeIssues({
        ...ok,
        nodes: [{ id: "n1", kind: "approval", inputs: {}, onTimeout: "fail" }],
      }),
    ).toEqual(["nodes[0].onTimeout: onTimeout needs timeoutMs"]);
  });

  it("rejects a literal fan-out that is not an array or is longer than maxItems", () => {
    const fan = (value: unknown) =>
      recipeIssues({
        ...ok,
        nodes: [
          {
            ...ok.nodes[0],
            forEach: { items: { kind: "literal", value }, as: "item", maxItems: 2 },
          },
        ],
      });

    expect(fan("one")).toEqual(["nodes[0].forEach.items: a literal must be an array"]);
    expect(fan([1, 2, 3])).toEqual([
      "nodes[0].forEach.items: a literal has 3 items, more than maxItems 2",
    ]);
    expect(fan([1, 2])).toEqual([]);
  });

  it("caps the number of nodes", () => {
    const nodes = Array.from({ length: 201 }, (_, index) => ({
      id: `n${index}`,
      kind: "agent",
      agentId: "a",
      inputs: {},
    }));
    expect(recipeIssues({ ...ok, nodes, entry: ["n0"], terminals: ["n0"] })).toEqual([
      expect.stringContaining("nodes"),
    ]);
  });
});
