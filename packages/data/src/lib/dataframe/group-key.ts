/** Type and length prefixes keep nulls, mixed types and embedded separators distinct. */
export function groupKey(params: {
  row: Record<string, unknown>;
  columns: readonly string[];
}): string {
  let key = "";
  for (const column of params.columns) {
    const value = params.row[column] ?? null;
    const encoded = encode(value);
    key += `${typeof value}:${encoded.length}:${encoded}`;
  }
  return key;
}

/** Arrays and objects group by content, not by identity or "[object Object]". */
function encode(value: unknown): string {
  if (value instanceof Date) return String(value.getTime());
  if (typeof value !== "object" || value === null) return String(value);
  return JSON.stringify(value, (_, v) => (typeof v === "bigint" ? `${v}n` : v));
}
