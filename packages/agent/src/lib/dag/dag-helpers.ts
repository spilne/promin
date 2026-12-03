// ---------------------------------------------------------------------------
// Pure helpers for walking an AgenticDagRecipe: edge blockers, node input
// resolution and dotted-path lookup. Side-effect free, so the durable
// executor can re-run them on every replay.
// ---------------------------------------------------------------------------

import type { DagEdge, DagNode, NodeInputSource } from "./types.ts";
import { evaluateCondition } from "./conditions.ts";

/**
 * Dotted-path getter on a plain object/string. `""` returns the root.
 * Strings: only `""` valid; any other path returns undefined. Arrays
 * indexed by numeric segment.
 */
export function pickPath(value: unknown, path: string): unknown {
  if (path === "" || path === "$") return value;
  const parts = path.split(".");
  let cur: unknown = value;
  for (const part of parts) {
    if (cur === null || cur === undefined) return undefined;
    if (Array.isArray(cur)) {
      const idx = Number.parseInt(part, 10);
      cur = Number.isFinite(idx) ? cur[idx] : undefined;
    } else if (typeof cur === "object") {
      // Own properties only: a path never reads an inherited member.
      cur = Object.hasOwn(cur, part) ? (cur as Record<string, unknown>)[part] : undefined;
    } else {
      return undefined;
    }
  }
  return cur;
}

/**
 * Reason a node can't run given the state of its incoming edges, or
 * `null` when every upstream node completed and every edge condition holds.
 */
export function checkBlockers(args: {
  incomingEdges: ReadonlyArray<DagEdge>;
  join: "all" | "any";
  outputs: Readonly<Record<string, unknown>>;
  errors: Readonly<Record<string, string>>;
  skipped: ReadonlySet<string>;
}): string | null {
  const has = (record: Readonly<Record<string, unknown>>, key: string): boolean =>
    Object.hasOwn(record, key);
  if (args.join === "any" && args.incomingEdges.length > 0) {
    const eligible = args.incomingEdges.some(
      (edge) =>
        has(args.outputs, edge.from) &&
        (edge.condition === undefined ||
          evaluateCondition({ condition: edge.condition, value: args.outputs[edge.from] })),
    );
    if (eligible) return null;
  }
  for (const e of args.incomingEdges) {
    if (args.skipped.has(e.from)) {
      return `upstream node ${e.from} was skipped`;
    }
    if (has(args.errors, e.from) && !has(args.outputs, e.from)) {
      return `upstream node ${e.from} failed`;
    }
    if (e.condition) {
      if (!evaluateCondition({ condition: e.condition, value: args.outputs[e.from] })) {
        return `edge condition not met from ${e.from}`;
      }
    }
  }
  return null;
}

/** Resolve every input field of `node` against the initial input and upstream outputs. */
export function resolveNodeInputs(args: {
  node: DagNode;
  initial: Readonly<Record<string, unknown>>;
  outputs: Readonly<Record<string, unknown>>;
}): Record<string, unknown> {
  const out: Record<string, unknown> = {};
  for (const [field, src] of Object.entries(args.node.inputs)) {
    out[field] = resolveNodeInputSource({ src, initial: args.initial, outputs: args.outputs });
  }
  return out;
}

export function resolveNodeInputSource(args: {
  src: NodeInputSource;
  initial: Readonly<Record<string, unknown>>;
  outputs: Readonly<Record<string, unknown>>;
}): unknown {
  const { src } = args;
  switch (src.kind) {
    case "initial":
      return pickPath(args.initial, src.path);
    case "node": {
      if (!Object.hasOwn(args.outputs, src.nodeId)) {
        return null;
      }
      return pickPath(args.outputs[src.nodeId], src.path);
    }
    case "literal":
      return src.value;
  }
}

/**
 * Encode a node's input record as the single `task` string an Agent takes.
 * A lone string field passes through raw, matching the natural "task"
 * mental model for simple chains; anything else is pretty-printed JSON.
 */
export function stringifyTask(input: Record<string, unknown>): string {
  const entries = Object.entries(input);
  if (entries.length === 1 && typeof entries[0]![1] === "string") {
    return entries[0]![1] as string;
  }
  return JSON.stringify(input, null, 2);
}
