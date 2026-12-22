import { createReadStream, createWriteStream } from "node:fs";
import { parse } from "csv-parse";

export interface StreamingCsvOptions {
  delimiter?: string;
  /** Treat the first record as column names by default. */
  header?: boolean;
}

/** Both collection and streaming consume the same logical CSV records. */
export async function* streamingCsvRows<T = Record<string, unknown>>(
  path: string,
  options: StreamingCsvOptions = {},
): AsyncGenerator<T> {
  const parser = parse({
    delimiter: options.delimiter ?? ",",
    trim: true,
    bom: true,
    skip_empty_lines: true,
    relax_column_count: true,
    // A stray quote inside an unquoted field (`5" pipe`) is literal text.
    relax_quotes: true,
  });
  const source = createReadStream(path);
  source.on("error", (error) => parser.destroy(error));
  source.pipe(parser);
  let columns: string[] | undefined;
  try {
    for await (const values of parser as AsyncIterable<string[]>) {
      if (!columns && options.header !== false) {
        columns = values;
        continue;
      }
      const names = columns ?? values.map((_, i) => `c${i}`);
      const row = Object.fromEntries(
        names.map((name, i) => {
          const value = values[i] ?? "";
          const number = Number(value);
          // Only quoted fields keep their whitespace, and Number("  ") is 0.
          const isText = value.trim() === "" || Number.isNaN(number);
          return [name, value === "" ? null : isText ? value : number];
        }),
      );
      yield row as T;
    }
  } finally {
    source.destroy();
  }
}

/**
 * Streaming CSV writer — accumulates lines into a memory buffer and flushes
 * to disk in 64KB chunks. Awaiting the stream's `drain` event per-line adds
 * an event-loop tick per write, which dominates at the 1M-row scale. This
 * write-through-buffer approach gives both bounded memory and reasonable
 * throughput.
 *
 * High-water mark defaults to 64KB; callers can override via
 * `bufferBytes` if they want to tune for smaller RSS or larger batches.
 */
export function StreamingCsvSink<T>(
  path: string,
  options: StreamingCsvOptions & { bufferBytes?: number } = {},
): { write: (row: T) => Promise<void>; end: () => Promise<void> } {
  const delim = options.delimiter ?? ",";
  const includeHeader = options.header !== false;
  const bufferBytes = options.bufferBytes ?? 64 * 1024;
  const stream = createWriteStream(path, { encoding: "utf-8" });
  let columns: string[] | undefined;
  let buffer = "";

  function encodeCell(v: unknown): string {
    if (v === null || v === undefined) return "";
    const s = String(v);
    return s.includes(delim) ||
      s.includes('"') ||
      s.includes("\n") ||
      s.includes("\r") ||
      s.trim() !== s
      ? `"${s.replace(/"/g, '""')}"`
      : s;
  }

  function flushIfFull(): Promise<void> {
    if (buffer.length < bufferBytes) return Promise.resolve();
    const toWrite = buffer;
    buffer = "";
    if (stream.write(toWrite)) return Promise.resolve();
    return new Promise((resolve) => stream.once("drain", resolve));
  }

  return {
    async write(row: T) {
      const obj = row as Record<string, unknown>;
      if (!columns) {
        columns = Object.keys(obj);
        if (includeHeader) buffer += columns.map(encodeCell).join(delim) + "\n";
      }
      // A lone empty cell is quoted: a blank line would be skipped on read.
      buffer += (columns.map((name) => encodeCell(obj[name])).join(delim) || '""') + "\n";
      await flushIfFull();
    },
    end(): Promise<void> {
      return new Promise((resolve, reject) => {
        if (buffer.length > 0) stream.write(buffer);
        buffer = "";
        stream.end((err?: Error | null) => (err ? reject(err) : resolve()));
      });
    },
  };
}
