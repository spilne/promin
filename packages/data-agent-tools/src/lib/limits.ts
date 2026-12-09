/**
 * Bounds every data tool respects. Previews are what the model sees; the
 * row limits bound what the host materializes in memory on its behalf.
 */
export interface DataToolLimits {
  /** Rows in a preview when the model does not ask for a number. Default: 10. */
  readonly previewRows: number;
  /** Most preview rows a model may ask for. Default: 50. */
  readonly maxPreviewRows: number;
  /**
   * Most characters of preview JSON in one result. Rows past it are left
   * out and the result says so. Default: 4 000.
   */
  readonly maxPreviewChars: number;
  /** Longest string kept in a preview cell before it is cut. Default: 200. */
  readonly maxCellChars: number;
  /**
   * Most rows materialized in memory for one operation: a data quality
   * check, a diff side, a SQL result reused by `query_dataset`, a dataset
   * loaded for SQL. Larger inputs fail with a message asking the model to
   * filter or aggregate first. Default: 1 000 000.
   */
  readonly maxMaterializedRows: number;
  /** Rows profiled by `describe_dataset`; larger datasets are profiled on their first rows. Default: 100 000. */
  readonly maxProfileRows: number;
  /** Most rows `export_dataset` writes. Default: 1 000 000. */
  readonly maxExportRows: number;
  /** Time limit for one tool operation, in ms. Default: 30 000. */
  readonly queryTimeoutMs: number;
  /** Most datasets `list_datasets` returns per section. Default: 100. */
  readonly maxListedDatasets: number;
}

export const DEFAULT_DATA_TOOL_LIMITS: DataToolLimits = {
  previewRows: 10,
  maxPreviewRows: 50,
  maxPreviewChars: 4_000,
  maxCellChars: 200,
  maxMaterializedRows: 1_000_000,
  maxProfileRows: 100_000,
  maxExportRows: 1_000_000,
  queryTimeoutMs: 30_000,
  maxListedDatasets: 100,
};

/** A JSON-safe preview cell. */
export type PreviewCell = string | number | boolean | null;

/** A column name with the type observed in a sample of its values. */
export interface ColumnInfo {
  readonly name: string;
  /** `number`, `string`, `boolean`, `date`, `list`, `object`, `mixed`, or `null` (no non-null value seen). */
  readonly type: string;
}

/** Column names in first-seen order across `rows`, after `known`. */
export function columnsOf(params: {
  rows: ReadonlyArray<Record<string, unknown>>;
  known?: ReadonlyArray<string>;
}): string[] {
  const seen = new Set<string>(params.known ?? []);
  const out = [...seen];
  for (const row of params.rows) {
    for (const key of Object.keys(row)) {
      if (seen.has(key)) continue;
      seen.add(key);
      out.push(key);
    }
  }
  return out;
}

/** The type of each column, observed over `rows`. */
export function inferColumns(params: {
  rows: ReadonlyArray<Record<string, unknown>>;
  columns: ReadonlyArray<string>;
}): ColumnInfo[] {
  return params.columns.map((name) => {
    let type: string | null = null;
    for (const row of params.rows) {
      const kind = valueKind(row[name]);
      if (kind === null) continue;
      if (type === null) type = kind;
      else if (type !== kind) {
        type = "mixed";
        break;
      }
    }
    return { name, type: type ?? "null" };
  });
}

function valueKind(value: unknown): string | null {
  if (value === null || value === undefined) return null;
  if (typeof value === "number" || typeof value === "bigint") return "number";
  if (typeof value === "string") return "string";
  if (typeof value === "boolean") return "boolean";
  if (value instanceof Date) return "date";
  if (Array.isArray(value)) return "list";
  return "object";
}

/** One value made JSON-safe and short: dates as ISO strings, long text cut. */
export function previewCell(params: { value: unknown; maxCellChars: number }): PreviewCell {
  const { value, maxCellChars } = params;
  if (value === null || value === undefined) return null;
  if (typeof value === "number") return Number.isFinite(value) ? value : String(value);
  if (typeof value === "boolean") return value;
  if (typeof value === "bigint") {
    const n = Number(value);
    return Number.isSafeInteger(n) ? n : value.toString();
  }
  let text: string;
  if (typeof value === "string") text = value;
  else if (value instanceof Date)
    text = Number.isNaN(value.getTime()) ? "Invalid Date" : value.toISOString();
  else text = safeJson(value);
  return text.length > maxCellChars ? `${text.slice(0, maxCellChars)}…` : text;
}

function safeJson(value: unknown): string {
  try {
    return JSON.stringify(value, (_key, v: unknown) => (typeof v === "bigint" ? v.toString() : v));
  } catch {
    return String(value);
  }
}

/**
 * Rows made JSON-safe, with every column present, cut to `maxChars` of
 * JSON. `truncated` reports whether rows were dropped to fit.
 */
export function boundedPreview(params: {
  rows: ReadonlyArray<Record<string, unknown>>;
  columns: ReadonlyArray<string>;
  maxCellChars: number;
  maxChars: number;
}): { rows: Record<string, PreviewCell>[]; truncated: boolean } {
  const out: Record<string, PreviewCell>[] = [];
  let chars = 2;
  for (const row of params.rows) {
    const cells: Record<string, PreviewCell> = {};
    for (const column of params.columns) {
      cells[column] = previewCell({ value: row[column], maxCellChars: params.maxCellChars });
    }
    const size = JSON.stringify(cells).length + 1;
    if (chars + size > params.maxChars) return { rows: out, truncated: true };
    chars += size;
    out.push(cells);
  }
  return { rows: out, truncated: false };
}

/** `text` cut to `max` characters, with a marker when cut. */
export function clip(params: { text: string; max: number }): string {
  return params.text.length > params.max ? `${params.text.slice(0, params.max)}…` : params.text;
}
