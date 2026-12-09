import { extname } from "node:path";

type Row = Record<string, unknown>;

/** Formats `export_dataset` writes. */
export type ExportFormat = "csv" | "tsv" | "json" | "jsonl" | "parquet";

/** The format a file name's extension implies, if any. */
export function formatFromPath(path: string): ExportFormat | undefined {
  switch (extname(path).toLowerCase()) {
    case ".csv":
      return "csv";
    case ".tsv":
      return "tsv";
    case ".json":
      return "json";
    case ".jsonl":
    case ".ndjson":
      return "jsonl";
    case ".parquet":
    case ".pq":
      return "parquet";
    default:
      return undefined;
  }
}

/** Rows rendered as delimited text (RFC 4180 quoting) or JSON. */
export function renderRows(params: {
  rows: ReadonlyArray<Row>;
  columns: ReadonlyArray<string>;
  format: Exclude<ExportFormat, "parquet">;
}): string {
  const { rows, columns } = params;
  switch (params.format) {
    case "json":
      return `${JSON.stringify(
        rows.map((r) => pick(r, columns)),
        jsonReplacer,
      )}\n`;
    case "jsonl":
      return rows.map((r) => JSON.stringify(pick(r, columns), jsonReplacer)).join("\n") + "\n";
    case "csv":
    case "tsv": {
      const delimiter = params.format === "csv" ? "," : "\t";
      const line = (cells: ReadonlyArray<string>) =>
        cells.map((c) => delimitedCell({ text: c, delimiter })).join(delimiter);
      const out = [line(columns)];
      for (const row of rows) out.push(line(columns.map((c) => textOf(row[c]))));
      return `${out.join("\n")}\n`;
    }
  }
}

function pick(row: Row, columns: ReadonlyArray<string>): Row {
  const out: Row = {};
  for (const column of columns) out[column] = row[column] ?? null;
  return out;
}

function jsonReplacer(_key: string, value: unknown): unknown {
  return typeof value === "bigint" ? value.toString() : value;
}

function textOf(value: unknown): string {
  if (value === null || value === undefined) return "";
  if (value instanceof Date) return value.toISOString();
  if (typeof value === "object") return JSON.stringify(value, jsonReplacer);
  return String(value);
}

function delimitedCell(params: { text: string; delimiter: string }): string {
  const { text } = params;
  const needsQuotes =
    text.includes(params.delimiter) ||
    text.includes('"') ||
    text.includes("\n") ||
    text.includes("\r") ||
    text !== text.trim();
  return needsQuotes ? `"${text.replaceAll('"', '""')}"` : text;
}
