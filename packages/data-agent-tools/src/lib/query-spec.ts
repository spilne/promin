import { z } from "zod";
import { col, exprAgg, lit, type DataFrame, type Expr, type ExprAgg } from "@promin/data";

type Row = Record<string, unknown>;

const ColumnName = z.string().min(1).max(128);
const Scalar = z.union([z.string().max(1_000), z.number(), z.boolean(), z.null()]);

export const ConditionSchema = z
  .object({
    column: ColumnName.describe("Column to test"),
    op: z
      .enum([
        "eq",
        "neq",
        "gt",
        "gte",
        "lt",
        "lte",
        "in",
        "not_in",
        "between",
        "is_null",
        "is_not_null",
        "contains",
        "starts_with",
        "ends_with",
      ])
      .describe(
        "eq/neq/gt/gte/lt/lte compare with `value`; in/not_in use `values`; between uses " +
          "`min` and `max` (inclusive); contains/starts_with/ends_with take a string `value`; " +
          "is_null/is_not_null take nothing",
      ),
    value: Scalar.optional(),
    values: z.array(Scalar).max(1_000).optional(),
    min: z.number().optional(),
    max: z.number().optional(),
  })
  .describe("One condition on a column");
export type Condition = z.infer<typeof ConditionSchema>;

const Operand = z.union([ColumnName, z.number()]).describe("A column name, or a number literal");

export const ComputeSchema = z.object({
  name: ColumnName.describe("New column name"),
  op: z.enum(["add", "subtract", "multiply", "divide"]),
  left: Operand,
  right: Operand,
});
export type Compute = z.infer<typeof ComputeSchema>;

export const AggregateSchema = z.object({
  name: ColumnName.describe("Output column name"),
  fn: z
    .enum(["count", "sum", "avg", "min", "max", "count_distinct", "median", "stddev"])
    .describe("count without `column` counts rows; with `column`, its non-null values"),
  column: ColumnName.optional().describe("Input column; required except for count"),
});
export type Aggregate = z.infer<typeof AggregateSchema>;

export const SortSchema = z.object({
  column: ColumnName,
  order: z.enum(["asc", "desc"]).default("asc"),
});

export const JoinSchema = z.object({
  dataset: z.string().min(1).describe("Dataset name or handle id to join with"),
  on: z.array(ColumnName).min(1).max(8).describe("Key columns present in both datasets"),
  type: z
    .enum(["inner", "left", "right", "full", "semi", "anti"])
    .default("inner")
    .describe(
      "semi keeps rows with a match, anti rows without one; both keep only this dataset's columns",
    ),
});

/**
 * Structured DataFrame operations, applied in this order: join → filter
 * → compute → groupBy/aggregate → select → sort → limit.
 */
export const QuerySpecSchema = z.object({
  dataset: z.string().min(1).describe("Dataset name or handle id to query"),
  join: JoinSchema.optional(),
  filter: z
    .array(ConditionSchema)
    .max(32)
    .optional()
    .describe("Row conditions, combined by `match`"),
  match: z
    .enum(["all", "any"])
    .default("all")
    .describe("all: rows must meet every filter condition (AND); any: at least one (OR)"),
  compute: z
    .array(ComputeSchema)
    .max(16)
    .optional()
    .describe("Derived columns, e.g. {name:'revenue', op:'multiply', left:'price', right:'qty'}"),
  groupBy: z.array(ColumnName).max(16).optional().describe("Group key columns"),
  aggregate: z
    .array(AggregateSchema)
    .max(32)
    .optional()
    .describe("Aggregates per group (or over all rows when groupBy is empty)"),
  select: z.array(ColumnName).max(256).optional().describe("Columns to keep, in order"),
  sort: z.array(SortSchema).max(8).optional(),
  limit: z.number().int().positive().optional().describe("Keep only the first N rows"),
});
export type QuerySpec = z.infer<typeof QuerySpecSchema>;

/** A query the model asked for that cannot run on the given columns. */
export class QuerySpecError extends Error {
  override readonly name = "QuerySpecError";
}

/**
 * Check `spec` against the input columns and return the output columns.
 * Every column a step references must exist at that step, so mistakes
 * come back as a message naming the column instead of a null-filled
 * result.
 */
export function plannedColumns(params: {
  spec: QuerySpec;
  input: ReadonlyArray<string>;
  /** Columns of `spec.join.dataset`; required when `spec.join` is set. */
  joinInput?: ReadonlyArray<string>;
}): string[] {
  const { spec } = params;
  let columns = [...params.input];
  const need = (column: string, step: string): void => {
    if (!columns.includes(column)) {
      throw new QuerySpecError(
        `${step}: unknown column "${column}". Available: ${columns.join(", ") || "(none)"}.`,
      );
    }
  };

  if (spec.join) {
    const right = params.joinInput ?? [];
    for (const key of spec.join.on) {
      need(key, "join");
      if (!right.includes(key)) {
        throw new QuerySpecError(
          `join: column "${key}" is missing from ${spec.join.dataset}. ` +
            `Available there: ${right.join(", ") || "(none)"}.`,
        );
      }
    }
    if (spec.join.type !== "semi" && spec.join.type !== "anti") {
      const clash = right.filter((c) => columns.includes(c) && !spec.join!.on.includes(c));
      if (clash.length > 0) {
        throw new QuerySpecError(
          `join: both datasets have column(s) ${clash.join(", ")} besides the join keys. ` +
            "Narrow one side first with a query_dataset `select`, then join on its handle.",
        );
      }
      columns = [...columns, ...right.filter((c) => !columns.includes(c))];
    }
  }

  for (const condition of spec.filter ?? []) {
    need(condition.column, "filter");
    conditionExpr(condition);
  }

  for (const step of spec.compute ?? []) {
    if (columns.includes(step.name)) {
      throw new QuerySpecError(`compute: column "${step.name}" already exists; pick a new name.`);
    }
    for (const operand of [step.left, step.right]) {
      if (typeof operand === "string") need(operand, "compute");
    }
    columns = [...columns, step.name];
  }

  if (spec.groupBy?.length || spec.aggregate?.length) {
    const keys = spec.groupBy ?? [];
    const aggregates = spec.aggregate ?? [];
    if (aggregates.length === 0) {
      throw new QuerySpecError(
        "groupBy needs at least one aggregate, e.g. {name: 'rows', fn: 'count'}.",
      );
    }
    for (const key of keys) need(key, "groupBy");
    const names = new Set<string>(keys);
    for (const aggregate of aggregates) {
      if (aggregate.column !== undefined) need(aggregate.column, "aggregate");
      else if (aggregate.fn !== "count") {
        throw new QuerySpecError(`aggregate "${aggregate.name}": ${aggregate.fn} needs a column.`);
      }
      if (names.has(aggregate.name)) {
        throw new QuerySpecError(`aggregate: output column "${aggregate.name}" is used twice.`);
      }
      names.add(aggregate.name);
    }
    columns = [...names];
  }

  if (spec.select?.length) {
    for (const column of spec.select) need(column, "select");
    columns = [...new Set(spec.select)];
  }

  for (const key of spec.sort ?? []) need(key.column, "sort");
  return columns;
}

/**
 * Apply `spec` to `input` (and `joinWith` for `spec.join`). Call
 * `plannedColumns` first: this assumes the spec was validated.
 */
export function applyQuerySpec(params: {
  spec: QuerySpec;
  input: DataFrame<Row>;
  joinWith?: DataFrame<Row>;
}): DataFrame<Row> {
  const { spec } = params;
  let frame = params.input;

  if (spec.join && params.joinWith) {
    frame = frame.join(params.joinWith, { on: spec.join.on, type: spec.join.type });
  }

  const conditions = (spec.filter ?? []).map(conditionExpr);
  if (conditions.length > 0) {
    const combined = conditions.reduce((acc, next) =>
      spec.match === "any" ? acc.or(next) : acc.and(next),
    );
    frame = frame.filter(combined);
  }

  for (const step of spec.compute ?? []) {
    frame = frame.withColumn(step.name, computeExpr(step));
  }

  if (spec.groupBy?.length || spec.aggregate?.length) {
    const aggs: Record<string, ExprAgg> = {};
    for (const aggregate of spec.aggregate ?? []) aggs[aggregate.name] = aggregateFn(aggregate);
    frame = frame.groupBy(...(spec.groupBy ?? [])).agg(aggs);
  }

  if (spec.select?.length) frame = frame.select(...new Set(spec.select));
  if (spec.sort?.length) {
    frame = frame.sort(spec.sort.map((key) => ({ column: key.column, order: key.order })));
  }
  if (spec.limit !== undefined) frame = frame.limit(spec.limit);
  return frame;
}

/** The expression for one filter condition; throws `QuerySpecError` when its arguments don't fit `op`. */
export function conditionExpr(condition: Condition): Expr {
  const target = col(condition.column);
  const where = `filter on "${condition.column}" (${condition.op})`;
  const value = (): string | number | boolean | null => {
    if (condition.value === undefined) throw new QuerySpecError(`${where}: needs \`value\`.`);
    return condition.value;
  };
  const ordered = (): string | number => {
    const v = value();
    if (typeof v !== "string" && typeof v !== "number") {
      throw new QuerySpecError(`${where}: \`value\` must be a number or a string.`);
    }
    return v;
  };
  const text = (): string => {
    const v = value();
    if (typeof v !== "string") throw new QuerySpecError(`${where}: \`value\` must be a string.`);
    return v;
  };
  const list = (): (string | number | boolean)[] => {
    const values = condition.values;
    if (!values || values.length === 0) {
      throw new QuerySpecError(`${where}: needs a non-empty \`values\` list.`);
    }
    const out: (string | number | boolean)[] = [];
    for (const v of values) {
      if (v === null) throw new QuerySpecError(`${where}: use is_null for nulls, not \`values\`.`);
      out.push(v);
    }
    return out;
  };

  switch (condition.op) {
    case "eq": {
      const v = value();
      return v === null ? target.isNull() : target.eq(v);
    }
    case "neq": {
      const v = value();
      return v === null ? target.isNotNull() : target.neq(v);
    }
    case "gt":
      return target.gt(ordered());
    case "gte":
      return target.gte(ordered());
    case "lt":
      return target.lt(ordered());
    case "lte":
      return target.lte(ordered());
    case "in":
      return target.isIn(list());
    case "not_in":
      return target.isIn(list()).not();
    case "between": {
      if (condition.min === undefined || condition.max === undefined) {
        throw new QuerySpecError(`${where}: needs \`min\` and \`max\`.`);
      }
      return target.between(condition.min, condition.max);
    }
    case "is_null":
      return target.isNull();
    case "is_not_null":
      return target.isNotNull();
    case "contains":
      return target.contains(text());
    case "starts_with":
      return target.startsWith(text());
    case "ends_with":
      return target.endsWith(text());
  }
}

function operandExpr(operand: string | number): Expr {
  return typeof operand === "number" ? lit(operand) : col(operand);
}

function computeExpr(step: Compute): Expr {
  const left = operandExpr(step.left);
  const right = operandExpr(step.right);
  switch (step.op) {
    case "add":
      return left.add(right);
    case "subtract":
      return left.sub(right);
    case "multiply":
      return left.mul(right);
    case "divide":
      return left.div(right);
  }
}

/**
 * Aggregates skip null inputs on every executor (SQL semantics), so the
 * in-memory and DuckDB engines agree.
 */
function aggregateFn(aggregate: Aggregate): ExprAgg {
  if (aggregate.column === undefined) return exprAgg({ expr: lit(1), agg: "count" });
  const value = col(aggregate.column);
  const filter = value.isNotNull();
  switch (aggregate.fn) {
    case "count":
      return exprAgg({ expr: lit(1), agg: "count", filter });
    case "count_distinct":
      return exprAgg({ expr: value, agg: "countDistinct", filter });
    case "stddev":
      return exprAgg({ expr: value, agg: "stddev", filter });
    default:
      return exprAgg({ expr: value, agg: aggregate.fn, filter });
  }
}

/** One-line summary of a spec, for `list_datasets`. */
export function describeSpec(spec: QuerySpec): string {
  const parts: string[] = [`from ${spec.dataset}`];
  if (spec.join)
    parts.push(`${spec.join.type} join ${spec.join.dataset} on ${spec.join.on.join(",")}`);
  if (spec.filter?.length) {
    const conds = spec.filter
      .map((c) => `${c.column} ${c.op}`)
      .join(spec.match === "any" ? " or " : " and ");
    parts.push(`filter ${conds}`);
  }
  if (spec.compute?.length) parts.push(`compute ${spec.compute.map((c) => c.name).join(",")}`);
  if (spec.groupBy?.length) parts.push(`group by ${spec.groupBy.join(",")}`);
  if (spec.aggregate?.length) {
    parts.push(
      `aggregate ${spec.aggregate.map((a) => `${a.name}=${a.fn}(${a.column ?? "*"})`).join(",")}`,
    );
  }
  if (spec.select?.length) parts.push(`select ${spec.select.join(",")}`);
  if (spec.sort?.length)
    parts.push(`sort ${spec.sort.map((s) => `${s.column} ${s.order}`).join(",")}`);
  if (spec.limit !== undefined) parts.push(`limit ${spec.limit}`);
  return parts.join("; ");
}
