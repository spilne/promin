import { z } from "zod";
import type { JSONSchema } from "zod/v4/core";

export const MAX_OUTPUT_SCHEMA_BYTES = 16_384;

const JSON_SCHEMA_TYPES = new Set([
  "object",
  "array",
  "string",
  "number",
  "integer",
  "boolean",
  "null",
]);

export class OutputSchemaError extends Error {
  readonly _tag = "OutputSchemaError";

  constructor(message: string) {
    super(message);
    this.name = "OutputSchemaError";
  }
}

/** Compile the supported object-rooted JSON Schema into a Zod validator. */
export function compileOutputSchema(schema: unknown): z.ZodType {
  if (!isPlainObject(schema)) {
    throw new OutputSchemaError("schema must be a plain object");
  }
  if (schema.type !== "object") {
    throw new OutputSchemaError('top-level type must be "object"');
  }

  let serialised: string;
  try {
    serialised = JSON.stringify(schema);
  } catch (error) {
    throw new OutputSchemaError(`schema must be JSON-serialisable: ${errorMessage(error)}`);
  }
  if (Buffer.byteLength(serialised, "utf8") > MAX_OUTPUT_SCHEMA_BYTES) {
    throw new OutputSchemaError(`schema exceeds ${MAX_OUTPUT_SCHEMA_BYTES} bytes`);
  }

  assertSchemaKeywords({ schema, path: "$", seen: new Set<object>() });
  try {
    return z.fromJSONSchema(schema as JSONSchema.JSONSchema);
  } catch (error) {
    throw new OutputSchemaError(`schema could not be compiled: ${errorMessage(error)}`);
  }
}

/** Parse a JSON reply, allowing one surrounding `json` Markdown fence. */
export function extractJson(text: string): unknown {
  const match = /^\s*```json\s*\n([\s\S]*?)\n```\s*$/.exec(text);
  const json = match?.[1] ?? text;
  try {
    return JSON.parse(json);
  } catch (error) {
    throw new OutputSchemaError(`response is not valid JSON: ${errorMessage(error)}`);
  }
}

/** Instruction for invoke-style agents that cannot receive a schema directly. */
export function schemaInstruction(schema: Record<string, unknown>): string {
  return (
    "Reply with one JSON object and nothing else. It must match this JSON Schema:\n" +
    JSON.stringify(schema, null, 2)
  );
}

/** Keywords whose value is a map of subschemas. */
const SCHEMA_MAP_KEYWORDS = ["properties", "$defs", "definitions", "dependentSchemas"] as const;
/** Keywords whose value is one subschema. */
const SCHEMA_KEYWORDS = [
  "additionalProperties",
  "additionalItems",
  "contains",
  "not",
  "if",
  "then",
  "else",
  "propertyNames",
  "unevaluatedProperties",
  "unevaluatedItems",
] as const;
/** Keywords whose value is a list of subschemas. */
const SCHEMA_LIST_KEYWORDS = ["allOf", "anyOf", "oneOf", "prefixItems"] as const;
/**
 * Keywords validated with a regular expression built from the schema.
 * JavaScript regexes backtrack, so a recipe could make validating model
 * output take seconds to hours (`^(a+)+$`); they are refused.
 */
const REGEX_KEYWORDS = ["pattern", "patternProperties"] as const;

/**
 * Check every schema position of `schema`: `type` keywords name JSON
 * Schema types, and no regex-backed keyword appears. Walks keyword
 * positions only, so property names and data (`default`, `const`, `enum`,
 * `examples`) are never read as keywords.
 */
function assertSchemaKeywords(params: {
  readonly schema: unknown;
  readonly path: string;
  readonly seen: Set<object>;
}): void {
  const { schema, path, seen } = params;
  if (typeof schema === "boolean") return;
  if (!isPlainObject(schema)) {
    throw new OutputSchemaError(`${path} must be a schema object or boolean`);
  }
  if (seen.has(schema)) throw new OutputSchemaError(`schema contains a cycle at ${path}`);
  seen.add(schema);

  if ("type" in schema) assertTypeKeyword({ value: schema.type, path: `${path}.type` });
  for (const keyword of REGEX_KEYWORDS) {
    if (keyword in schema) {
      throw new OutputSchemaError(`${path}.${keyword} is not supported (regular expressions)`);
    }
  }
  const visit = (child: unknown, childPath: string): void =>
    assertSchemaKeywords({ schema: child, path: childPath, seen });
  for (const keyword of SCHEMA_MAP_KEYWORDS) {
    const map = schema[keyword];
    if (map === undefined) continue;
    if (!isPlainObject(map)) throw new OutputSchemaError(`${path}.${keyword} must be an object`);
    for (const [name, child] of Object.entries(map)) visit(child, `${path}.${keyword}.${name}`);
  }
  for (const keyword of SCHEMA_KEYWORDS) {
    if (schema[keyword] !== undefined) visit(schema[keyword], `${path}.${keyword}`);
  }
  for (const keyword of SCHEMA_LIST_KEYWORDS) {
    const list = schema[keyword];
    if (list === undefined) continue;
    if (!Array.isArray(list)) throw new OutputSchemaError(`${path}.${keyword} must be an array`);
    list.forEach((child, index) => visit(child, `${path}.${keyword}[${index}]`));
  }
  if (Array.isArray(schema.items)) {
    schema.items.forEach((child, index) => visit(child, `${path}.items[${index}]`));
  } else if (schema.items !== undefined) {
    visit(schema.items, `${path}.items`);
  }
  if (schema.required !== undefined) {
    if (
      !Array.isArray(schema.required) ||
      schema.required.some((name) => typeof name !== "string")
    ) {
      throw new OutputSchemaError(`${path}.required must be an array of property names`);
    }
  }
  seen.delete(schema);
}

function assertTypeKeyword(params: { readonly value: unknown; readonly path: string }): void {
  const types = Array.isArray(params.value) ? params.value : [params.value];
  if (
    types.length === 0 ||
    types.some((type) => typeof type !== "string" || !JSON_SCHEMA_TYPES.has(type))
  ) {
    throw new OutputSchemaError(`${params.path} contains an unknown JSON Schema type`);
  }
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  if (value === null || typeof value !== "object" || Array.isArray(value)) return false;
  const prototype = Object.getPrototypeOf(value);
  return prototype === Object.prototype || prototype === null;
}

function errorMessage(error: unknown): string {
  return error instanceof Error ? error.message : String(error);
}
