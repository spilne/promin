import type { AggFn, GroupByPlan } from "./logical-plan.ts";
import { accumulate, createAccumulator, finalize } from "./streaming-agg.ts";

type Row = Record<string, unknown>;

/** Preserve the column's own comparison semantics for dates and strings. */
function reducer(op: AggFn) {
  if (op === "min" || op === "max") {
    let best: unknown = null;
    return {
      add(value: unknown) {
        if (value == null) return;
        if (best == null || (op === "min" ? value < best : value > best)) best = value;
      },
      result: () => best,
    };
  }
  const state = createAccumulator(op);
  return {
    add: (value: unknown) => accumulate(state, op, value),
    result: () => finalize(state, op),
  };
}

/** One grouping implementation for a whole array or successive stream chunks. */
export function createGroups({ columns, aggs }: GroupByPlan) {
  const fields = Object.entries(aggs).map(([name, fn]) => {
    const expr = typeof fn === "object" && fn._tag === "expr" ? fn : undefined;
    return { name, op: expr?.agg ?? fn, expr };
  });
  const create = (keys: Row) => ({
    keys,
    reducers: fields.map(({ op }) => reducer(op)),
  });
  const groups = new Map<unknown, ReturnType<typeof create>>();
  // A global aggregate exists even when the source has no rows.
  if (!columns.length) groups.set(null, create({}));

  function groupKey(row: Row): unknown {
    if (!columns.length) return null;
    const value = row[columns[0]!];
    if (columns.length === 1) {
      if (value instanceof Date) return "date:" + value.getTime();
      return typeof value === "string" ? "text:" + value : (value ?? null);
    }
    // Prefix each part with its type and length so delimiters in the values
    // cannot collapse distinct groups onto the same key.
    return columns
      .map((column) => {
        const part = row[column] ?? null;
        const text = part instanceof Date ? String(part.getTime()) : String(part);
        return `${typeof part}:${text.length}:${text}`;
      })
      .join("");
  }

  function add(rows: unknown[]) {
    for (const row of rows) {
      const record = row as Row;
      const key = groupKey(record);
      let group = groups.get(key);
      if (!group) {
        group = create(Object.fromEntries(columns.map((c) => [c, record[c] ?? null])));
        groups.set(key, group);
      }
      for (let i = 0; i < fields.length; i++) {
        const { name, expr } = fields[i]!;
        if (expr?.filter && !expr.filter.fn(record)) continue;
        group.reducers[i]!.add(expr ? expr.expr.fn(record) : record[name]);
      }
    }
  }

  function rows() {
    return Array.from(groups.values(), ({ keys, reducers }) => ({
      ...keys,
      ...Object.fromEntries(fields.map(({ name }, i) => [name, reducers[i]!.result()])),
    }));
  }
  return { add, rows };
}
