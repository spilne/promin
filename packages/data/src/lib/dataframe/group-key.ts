/** Type and length prefixes keep nulls, mixed types and embedded separators distinct. */
export function groupKey(row: Record<string, unknown>, columns: readonly string[]): string {
  let key = "";
  for (const column of columns) {
    const value = row[column] ?? null;
    const encoded = value instanceof Date ? String(value.getTime()) : String(value);
    key += `${typeof value}:${encoded.length}:${encoded}`;
  }
  return key;
}
