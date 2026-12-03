import { z } from "zod";

import { MAX_CONDITION_DEPTH } from "./conditions.ts";
import { compileOutputSchema, OutputSchemaError } from "./output-schema.ts";
import type { DecisionQuestion } from "../decision/types.ts";
import type {
  AgenticDagRecipe,
  Condition,
  DagNode,
  DagRecipe,
  DecisionModelRef,
  ForEach,
  NodeInputSource,
  Repeat,
  Retry,
  TransformOp,
} from "./types.ts";

export const NODE_ID_PATTERN = /^[A-Za-z0-9_-]+$/;

/** Most nodes and edges one recipe may have. */
export const MAX_DAG_NODES = 200;
export const MAX_DAG_EDGES = 1_000;

/** Names an object inherits; a node id may not be one, so no lookup reads an inherited member. */
const RESERVED_NODE_IDS = new Set(["__proto__", ...Object.getOwnPropertyNames(Object.prototype)]);

const NodeIdSchema = z
  .string()
  .regex(NODE_ID_PATTERN)
  .refine((id) => !RESERVED_NODE_IDS.has(id), { message: "is a reserved name" });

/** A non-empty name: an agent, DAG, version or model id. */
const NameSchema = z.string().min(1);

const NodeInputSourceSchema: z.ZodType<NodeInputSource> = z.discriminatedUnion("kind", [
  z.object({ kind: z.literal("initial"), path: z.string() }).strict(),
  z.object({ kind: z.literal("node"), nodeId: z.string(), path: z.string() }).strict(),
  z.object({ kind: z.literal("literal"), value: z.unknown() }).strict(),
]);

const ConditionSchema: z.ZodType<Condition> = z.lazy(() =>
  z.discriminatedUnion("kind", [
    z
      .object({
        kind: z.literal("equals"),
        path: z.string(),
        value: z.union([z.string(), z.number(), z.boolean(), z.null()]),
      })
      .strict(),
    z
      .object({
        kind: z.literal("in"),
        path: z.string(),
        values: z.array(z.union([z.string(), z.number(), z.boolean(), z.null()])),
      })
      .strict(),
    z.object({ kind: z.literal("exists"), path: z.string() }).strict(),
    z
      .object({
        kind: z.literal("compare"),
        path: z.string(),
        op: z.enum(["gt", "gte", "lt", "lte"]),
        value: z.number(),
      })
      .strict(),
    z.object({ kind: z.literal("and"), all: z.array(ConditionSchema).min(1) }).strict(),
    z.object({ kind: z.literal("or"), any: z.array(ConditionSchema).min(1) }).strict(),
    z.object({ kind: z.literal("not"), of: ConditionSchema }).strict(),
  ]),
);

const ForEachSchema: z.ZodType<ForEach> = z
  .object({
    items: NodeInputSourceSchema,
    as: NameSchema,
    maxItems: z.number().int().min(1).max(100),
    concurrency: z.number().int().min(1).max(16).optional(),
    onItemError: z.enum(["null", "fail"]).optional(),
  })
  .strict()
  .superRefine((forEach, ctx) => {
    if (forEach.items.kind !== "literal") return;
    const items = forEach.items.value;
    if (!Array.isArray(items)) {
      ctx.addIssue({ code: "custom", path: ["items"], message: "a literal must be an array" });
    } else if (items.length > forEach.maxItems) {
      ctx.addIssue({
        code: "custom",
        path: ["items"],
        message: `a literal has ${items.length} items, more than maxItems ${forEach.maxItems}`,
      });
    }
  });

const RepeatSchema: z.ZodType<Repeat> = z
  .object({
    until: ConditionSchema,
    maxIterations: z.number().int().min(2).max(20),
    onExhausted: z.enum(["fail", "continue"]).optional(),
  })
  .strict();

const RetrySchema: z.ZodType<Retry> = z
  .object({
    maxAttempts: z.number().int().min(2).max(5),
    backoffMs: z.number().int().min(0).max(60_000).optional(),
  })
  .strict();

const AgentNodeSchema = z
  .object({
    id: NodeIdSchema,
    kind: z.literal("agent"),
    agentId: NameSchema,
    approvals: z.enum(["refuse", "wait"]).optional(),
    inputs: z.record(z.string(), NodeInputSourceSchema),
    output: z
      .object({ schema: z.record(z.string(), z.unknown()) })
      .strict()
      .optional(),
    forEach: ForEachSchema.optional(),
    repeat: RepeatSchema.optional(),
    timeoutMs: z.number().int().min(1_000).max(86_400_000).optional(),
    retry: RetrySchema.optional(),
    join: z.enum(["all", "any"]).optional(),
    onError: z.enum(["abort", "skip"]).optional(),
  })
  .strict();

const TransformOpSchema: z.ZodType<TransformOp> = z.discriminatedUnion("op", [
  z.object({ op: z.literal("collect"), fields: z.array(z.string()) }).strict(),
  z.object({ op: z.literal("pick"), path: z.string() }).strict(),
  z.object({ op: z.literal("flatten") }).strict(),
  z.object({ op: z.literal("compact") }).strict(),
  z.object({ op: z.literal("count") }).strict(),
  z.object({ op: z.literal("dedupe"), by: z.string().optional() }).strict(),
  z.object({ op: z.literal("filter"), where: ConditionSchema }).strict(),
  z
    .object({
      op: z.literal("sort"),
      by: z.string(),
      order: z.enum(["asc", "desc"]).optional(),
    })
    .strict(),
  z.object({ op: z.literal("take"), count: z.number().int().nonnegative() }).strict(),
]);

const TransformNodeSchema = z
  .object({
    id: NodeIdSchema,
    kind: z.literal("transform"),
    inputs: z.record(z.string(), NodeInputSourceSchema),
    join: z.enum(["all", "any"]).optional(),
    onError: z.enum(["abort", "skip"]).optional(),
    from: z.string().optional(),
    ops: z.array(TransformOpSchema).min(1).max(16),
  })
  .strict();

const SubDagNodeSchema = z
  .object({
    id: NodeIdSchema,
    kind: z.literal("dag"),
    dagId: NameSchema,
    version: NameSchema,
    inputs: z.record(z.string(), NodeInputSourceSchema),
    forEach: ForEachSchema.optional(),
    repeat: RepeatSchema.optional(),
    timeoutMs: z.number().int().min(1_000).max(86_400_000).optional(),
    retry: RetrySchema.optional(),
    join: z.enum(["all", "any"]).optional(),
    onError: z.enum(["abort", "skip"]).optional(),
  })
  .strict();

const DecisionModelRefSchema: z.ZodType<DecisionModelRef> = z
  .object({
    provider: NameSchema,
    id: NameSchema,
    credentialRef: NameSchema.optional(),
  })
  .strict();

const ChoiceQuestionSchema = z
  .object({
    type: z.literal("choice"),
    instructions: z.string(),
    options: z
      .array(
        z
          .object({
            name: z.string().regex(NODE_ID_PATTERN),
            description: z.string().optional(),
          })
          .strict(),
      )
      .min(2)
      .max(64),
  })
  .strict()
  .superRefine((question, ctx) => {
    const names = new Set<string>();
    for (const [index, option] of question.options.entries()) {
      if (names.has(option.name)) {
        ctx.addIssue({
          code: "custom",
          path: ["options", index, "name"],
          message: `duplicate option name "${option.name}"`,
        });
      }
      names.add(option.name);
    }
  });

const DecisionQuestionSchema: z.ZodType<DecisionQuestion> = z.discriminatedUnion("type", [
  ChoiceQuestionSchema,
  z
    .object({
      type: z.literal("score"),
      instructions: z.string(),
      levels: z.array(z.string()).min(2).max(10),
    })
    .strict(),
  z.object({ type: z.literal("yesno"), instructions: z.string() }).strict(),
]);

const DecisionQuestionsSchema = z
  .record(z.string().regex(NODE_ID_PATTERN), DecisionQuestionSchema)
  .superRefine((questions, ctx) => {
    const count = Object.keys(questions).length;
    if (count < 1 || count > 16) {
      ctx.addIssue({
        code: "custom",
        message: "questions must contain between 1 and 16 entries",
      });
    }
  });

const DecideNodeSchema = z
  .object({
    id: NodeIdSchema,
    kind: z.literal("decide"),
    model: DecisionModelRefSchema,
    questions: DecisionQuestionsSchema,
    timeoutMs: z.number().int().min(1_000).max(86_400_000).optional(),
    inputs: z.record(z.string(), NodeInputSourceSchema),
    join: z.enum(["all", "any"]).optional(),
    onError: z.enum(["abort", "skip"]).optional(),
  })
  .strict();

const ApprovalNodeSchema = z
  .object({
    id: NodeIdSchema,
    kind: z.literal("approval"),
    prompt: z.string().optional(),
    timeoutMs: z.number().int().min(60_000).max(2_592_000_000).optional(),
    onTimeout: z.enum(["reject", "fail"]).optional(),
    inputs: z.record(z.string(), NodeInputSourceSchema),
    join: z.enum(["all", "any"]).optional(),
    onError: z.enum(["abort", "skip"]).optional(),
  })
  .strict()
  .superRefine((node, ctx) => {
    if (node.onTimeout !== undefined && node.timeoutMs === undefined) {
      ctx.addIssue({
        code: "custom",
        path: ["onTimeout"],
        message: "onTimeout needs timeoutMs",
      });
    }
  });

const DagNodeSchema: z.ZodType<DagNode> = z.discriminatedUnion("kind", [
  AgentNodeSchema,
  TransformNodeSchema,
  SubDagNodeSchema,
  DecideNodeSchema,
  ApprovalNodeSchema,
]);

const DagEdgeSchema = z
  .object({
    from: z.string(),
    to: z.string(),
    condition: ConditionSchema.optional(),
  })
  .strict();

const RecipeShape = z
  .object({
    nodes: z.array(DagNodeSchema).min(1).max(MAX_DAG_NODES),
    edges: z.array(DagEdgeSchema).max(MAX_DAG_EDGES),
    entry: z.array(z.string()),
    terminals: z.array(z.string()),
    metadata: z
      .object({
        description: z.string().optional(),
        tags: z.array(z.string()).optional(),
      })
      .strict()
      .optional(),
  })
  .strict();

// Only used when reading stored versions. Registration still requires an explicit kind.
const LegacyNodesSchema = z.array(
  z
    .object({
      id: z.string(),
      agentId: z.string(),
      inputs: z.record(z.string(), NodeInputSourceSchema),
      outputPath: z.string().optional(),
      onError: z.enum(["abort", "skip"]).optional(),
    })
    .strict(),
);

export const DagRecipeSchema: z.ZodType<DagRecipe> = RecipeShape;
const LegacyRecipeSchema = RecipeShape.extend({ nodes: LegacyNodesSchema });

/** The recipe without the registry's timestamps. */
export function recipeOf(dag: AgenticDagRecipe): AgenticDagRecipe {
  return {
    id: dag.id,
    version: dag.version,
    nodes: dag.nodes,
    edges: dag.edges,
    entry: dag.entry,
    terminals: dag.terminals,
    ...(dag.metadata !== undefined && { metadata: dag.metadata }),
  };
}

export function readStoredRecipe(stored: AgenticDagRecipe): {
  dag: AgenticDagRecipe;
  legacyProjections?: Map<string, string>;
} {
  const { id, version, ...recipe } = recipeOf(stored);
  if (
    !Array.isArray(recipe.nodes) ||
    recipe.nodes.some((node) => !node || typeof node !== "object" || "kind" in node)
  ) {
    const issues = recipeIssues(recipe);
    if (issues.length > 0) throw new Error(`dag_invalid: ${issues.join("; ")}`);
    return { dag: stored };
  }
  const legacy = LegacyRecipeSchema.safeParse(recipe);
  if (!legacy.success) throw new Error(`dag_invalid: ${legacy.error.message}`);
  const legacyProjections = new Map<string, string>();
  const nodes = legacy.data.nodes.map(({ outputPath, ...node }) => {
    if (outputPath !== undefined) legacyProjections.set(node.id, outputPath);
    return { ...node, kind: "agent" as const };
  });
  return { dag: { ...legacy.data, id, version, nodes }, legacyProjections };
}

function issuePath(path: ReadonlyArray<PropertyKey>): string {
  let formatted = "";
  for (const segment of path) {
    if (typeof segment === "number") formatted += `[${segment}]`;
    else formatted += formatted.length === 0 ? String(segment) : `.${String(segment)}`;
  }
  return formatted || "<root>";
}

/**
 * Conditions nested deeper than `MAX_CONDITION_DEPTH`, found on the raw
 * input before it is parsed: a parse of an arbitrarily deep condition costs
 * far more than the walk, which stops one level past the limit.
 */
function conditionNestingIssues(input: unknown): string[] {
  const issues: string[] = [];
  const check = (condition: unknown, path: string): void => {
    if (exceedsDepth({ condition, budget: MAX_CONDITION_DEPTH })) {
      issues.push(`${path}: condition nesting exceeds ${MAX_CONDITION_DEPTH}`);
    }
  };
  const record = (value: unknown): Record<string, unknown> | undefined =>
    value !== null && typeof value === "object" && !Array.isArray(value)
      ? (value as Record<string, unknown>)
      : undefined;
  const list = (value: unknown): ReadonlyArray<unknown> => (Array.isArray(value) ? value : []);
  const recipe = record(input);
  if (recipe === undefined) return issues;
  list(recipe.edges).forEach((edge, index) => {
    const condition = record(edge)?.condition;
    if (condition !== undefined) check(condition, `edges[${index}].condition`);
  });
  list(recipe.nodes).forEach((raw, index) => {
    const node = record(raw);
    const until = record(node?.repeat)?.until;
    if (until !== undefined) check(until, `nodes[${index}].repeat.until`);
    list(node?.ops).forEach((op, opIndex) => {
      const where = record(op)?.where;
      if (where !== undefined) check(where, `nodes[${index}].ops[${opIndex}].where`);
    });
  });
  return issues;
}

/** Whether `condition` nests deeper than `budget` levels; stops at the first branch that does. */
function exceedsDepth(params: { readonly condition: unknown; readonly budget: number }): boolean {
  const stack: Array<{ readonly value: unknown; readonly depth: number }> = [
    { value: params.condition, depth: 1 },
  ];
  while (stack.length > 0) {
    const { value, depth } = stack.pop()!;
    if (value === null || typeof value !== "object") continue;
    if (depth > params.budget) return true;
    const node = value as Record<string, unknown>;
    const children =
      node.kind === "and"
        ? node.all
        : node.kind === "or"
          ? node.any
          : node.kind === "not"
            ? [node.of]
            : [];
    if (!Array.isArray(children)) continue;
    for (const child of children) stack.push({ value: child, depth: depth + 1 });
  }
  return false;
}

export function recipeIssues(input: unknown): string[] {
  const nesting = conditionNestingIssues(input);
  if (nesting.length > 0) return nesting;
  const parsed = DagRecipeSchema.safeParse(input);
  if (!parsed.success) {
    return parsed.error.issues.map((issue) => `${issuePath(issue.path)}: ${issue.message}`);
  }
  const issues: string[] = [];
  for (const [index, node] of parsed.data.nodes.entries()) {
    if (node.kind !== "agent" || node.output === undefined) continue;
    try {
      compileOutputSchema(node.output.schema);
    } catch (error) {
      if (!(error instanceof OutputSchemaError)) throw error;
      issues.push(`nodes[${index}].output.schema: ${error.message}`);
    }
  }
  return issues;
}
