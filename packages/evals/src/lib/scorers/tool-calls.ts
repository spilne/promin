// ---------------------------------------------------------------------------
// toolCalls — score a run's tool calls against per-case expectations.
//
// Where `toolTrajectory` compares tool names against one suite-wide list,
// `toolCalls` reads what each case expects from `EvalCase.metadata.toolCalls`
// (merged over the scorer's `defaults`) and checks names AND arguments:
//
//   calls      expected calls, each `{ tool, args? }`
//   order      "ordered" (default): expected calls appear in this order,
//              others may come between; "any": each appears somewhere;
//              "exact": exactly these calls, in this order, nothing else
//   args       "partial" (default): the expected keys match, extra keys are
//              ignored; "exact": the arguments are equal; "ignore": names only
//   forbidden  tools that must never be called
//   none       no tool may be called at all
//   first      the first call must be this tool
//
// Expected argument values may be type placeholders — "string", "number",
// "boolean", "array", "object", "any" — which match any value of that type.
//
// The value is the fraction of checks that held; the reason groups what
// failed: missing, extra, out of order, argument mismatch, forbidden, first.
// ---------------------------------------------------------------------------

import type { AgentTrace } from "@promin/agent";
import type { Scorer } from "../types.ts";

export type ToolCallOrder = "ordered" | "any" | "exact";
export type ToolCallArgsMode = "partial" | "exact" | "ignore";

export interface ExpectedToolCall {
  readonly tool: string;
  readonly args?: Readonly<Record<string, unknown>>;
}

/** What one case expects of the run's tool calls. */
export interface ToolCallExpectation {
  readonly calls?: ReadonlyArray<ExpectedToolCall>;
  readonly order?: ToolCallOrder;
  readonly args?: ToolCallArgsMode;
  readonly forbidden?: ReadonlyArray<string>;
  readonly none?: boolean;
  readonly first?: string;
}

export interface ToolCallsConfig {
  /** Applied under every case's `metadata.toolCalls`. */
  readonly defaults?: ToolCallExpectation;
  /** Scorer id — default `"toolCalls"`. */
  readonly id?: string;
  readonly threshold?: number;
  readonly required?: boolean;
}

/** One tool call the run made. */
export interface ObservedToolCall {
  readonly tool: string;
  readonly args: unknown;
}

/** Placeholders an expected argument value may be, matching by type. */
export const TOOL_CALL_ARG_PLACEHOLDERS = [
  "string",
  "number",
  "boolean",
  "array",
  "object",
  "any",
] as const;

/** Build a scorer that checks tool calls against each case's expectations. */
export function toolCalls(config: ToolCallsConfig = {}): Scorer {
  const id = config.id ?? "toolCalls";
  return {
    id,
    threshold: config.threshold ?? 1,
    ...(config.required !== undefined && { required: config.required }),
    async score({ output, metadata }) {
      const expectation = mergeExpectation(config.defaults, metadata?.toolCalls);
      if (expectation === undefined) {
        return { scorerId: id, value: 0, reason: "the case states no toolCalls expectation" };
      }
      if (output.trace === undefined) {
        return { scorerId: id, value: 0, reason: "output carries no trace to inspect" };
      }
      const result = checkToolCalls({ expectation, actual: observedToolCalls(output.trace) });
      return {
        scorerId: id,
        value: result.value,
        ...(result.failures.length > 0 && { reason: result.failures.join("; ") }),
      };
    },
  };
}

/** Every tool call in a trace, in invocation order. */
export function observedToolCalls(trace: AgentTrace): ObservedToolCall[] {
  const calls: ObservedToolCall[] = [];
  for (const turn of trace.turns) {
    for (const child of turn.children) {
      if (child.kind === "assistant") {
        for (const call of child.toolCalls) calls.push({ tool: call.name, args: call.input });
      }
    }
  }
  return calls;
}

/** The pure check behind the scorer: value 0..1 and what failed. */
export function checkToolCalls(params: {
  readonly expectation: ToolCallExpectation;
  readonly actual: ReadonlyArray<ObservedToolCall>;
}): { readonly value: number; readonly failures: string[] } {
  const { expectation, actual } = params;
  const expected = expectation.calls ?? [];
  const order = expectation.order ?? "ordered";
  const argsMode = expectation.args ?? "partial";
  let checks = 0;
  let passed = 0;
  const failures: string[] = [];
  const check = (ok: boolean, failure: () => string) => {
    checks += 1;
    if (ok) passed += 1;
    else failures.push(failure());
  };
  const matches = (exp: ExpectedToolCall, call: ObservedToolCall) =>
    exp.tool === call.tool && argsMatch({ expected: exp.args, actual: call.args, mode: argsMode });

  if (expectation.none === true) {
    check(actual.length === 0, () => `extra: expected no tool calls, got [${names(actual)}]`);
  }

  if (expectation.first !== undefined) {
    const first = actual[0]?.tool;
    check(
      first === expectation.first,
      () => `first: expected ${expectation.first}, got ${first ?? "no call"}`,
    );
  }

  for (const tool of expectation.forbidden ?? []) {
    const count = actual.filter((c) => c.tool === tool).length;
    check(count === 0, () => `forbidden: ${tool} was called ${count}×`);
  }

  if (expected.length > 0) {
    // Assign each expected call to an actual one, greedily in order. A call
    // the name matches but the arguments don't is reported as a mismatch.
    const used = new Set<number>();
    const positions: number[] = [];
    for (const exp of expected) {
      const index = actual.findIndex((call, i) => !used.has(i) && matches(exp, call));
      if (index >= 0) {
        used.add(index);
        positions.push(index);
        check(true, () => "");
        continue;
      }
      const sameName = actual.find((call, i) => !used.has(i) && call.tool === exp.tool);
      check(false, () =>
        sameName !== undefined
          ? `arg mismatch: ${exp.tool} ${describeMismatch({ expected: exp.args, actual: sameName.args, mode: argsMode })}`
          : `missing: ${exp.tool}`,
      );
    }
    if (order !== "any" && positions.length > 1) {
      const sorted = positions.every((p, i) => i === 0 || p > (positions[i - 1] ?? -1));
      check(sorted, () => `out of order: expected [${names(expected)}], got [${names(actual)}]`);
    }
    if (order === "exact") {
      const extra = actual.filter((_, i) => !used.has(i));
      check(extra.length === 0, () => `extra: [${names(extra)}]`);
    }
  }

  if (checks === 0) return { value: 1, failures };
  return { value: passed / checks, failures };
}

/** Whether `actual` arguments satisfy `expected` under `mode`. */
export function argsMatch(params: {
  readonly expected: Readonly<Record<string, unknown>> | undefined;
  readonly actual: unknown;
  readonly mode: ToolCallArgsMode;
}): boolean {
  const { expected, actual, mode } = params;
  if (mode === "ignore" || expected === undefined) return true;
  return valueMatches({ expected, actual, exact: mode === "exact" });
}

function valueMatches(params: { expected: unknown; actual: unknown; exact: boolean }): boolean {
  const { expected, actual, exact } = params;
  if (typeof expected === "string" && isPlaceholder(expected)) {
    return placeholderMatches(expected, actual);
  }
  if (Array.isArray(expected)) {
    if (!Array.isArray(actual) || actual.length !== expected.length) return false;
    return expected.every((e, i) => valueMatches({ expected: e, actual: actual[i], exact }));
  }
  if (isRecord(expected)) {
    if (!isRecord(actual)) return false;
    if (exact && Object.keys(actual).length !== Object.keys(expected).length) return false;
    return Object.entries(expected).every(
      ([key, e]) =>
        Object.hasOwn(actual, key) && valueMatches({ expected: e, actual: actual[key], exact }),
    );
  }
  return Object.is(expected, actual);
}

function describeMismatch(params: {
  expected: Readonly<Record<string, unknown>> | undefined;
  actual: unknown;
  mode: ToolCallArgsMode;
}): string {
  const { expected, actual } = params;
  if (expected === undefined) return "";
  if (!isRecord(actual)) return `expected ${short(expected)}, got ${short(actual)}`;
  const parts: string[] = [];
  for (const [key, e] of Object.entries(expected)) {
    if (!Object.hasOwn(actual, key)) parts.push(`${key}: missing`);
    else if (!valueMatches({ expected: e, actual: actual[key], exact: params.mode === "exact" })) {
      parts.push(`${key}: expected ${short(e)}, got ${short(actual[key])}`);
    }
  }
  if (params.mode === "exact") {
    const extra = Object.keys(actual).filter((k) => !Object.hasOwn(expected, k));
    if (extra.length > 0) parts.push(`unexpected ${extra.join(", ")}`);
  }
  return parts.length > 0 ? `(${parts.join(", ")})` : "";
}

function isPlaceholder(value: string): boolean {
  return (TOOL_CALL_ARG_PLACEHOLDERS as ReadonlyArray<string>).includes(value);
}

function placeholderMatches(placeholder: string, value: unknown): boolean {
  switch (placeholder) {
    case "any":
      return value !== undefined;
    case "array":
      return Array.isArray(value);
    case "object":
      return isRecord(value);
    default:
      return typeof value === placeholder;
  }
}

function mergeExpectation(
  defaults: ToolCallExpectation | undefined,
  raw: unknown,
): ToolCallExpectation | undefined {
  const own = isRecord(raw) ? (raw as ToolCallExpectation) : undefined;
  if (defaults === undefined && own === undefined) return undefined;
  return { ...defaults, ...own };
}

function names(calls: ReadonlyArray<{ readonly tool: string }>): string {
  return calls.map((c) => c.tool).join(", ");
}

function short(value: unknown): string {
  const text = JSON.stringify(value) ?? String(value);
  return text.length > 80 ? `${text.slice(0, 77)}...` : text;
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
