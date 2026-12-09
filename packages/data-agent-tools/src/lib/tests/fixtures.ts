import { mkdtemp, realpath, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";

export interface SaleRow {
  [column: string]: unknown;
  id: number;
  region: string;
  product: string;
  year: number;
  amount: number;
  customer_id: number;
}

export const REGIONS = ["north", "south", "east", "west", "central"] as const;

/** Deterministic sales rows: `n` rows over 5 regions, 20 products, 2 years. */
export function salesRows(n: number): SaleRow[] {
  return Array.from({ length: n }, (_, i) => ({
    id: i + 1,
    region: REGIONS[(i * 7) % REGIONS.length]!,
    product: `p${(i * 13) % 20}`,
    year: i % 3 === 0 ? 2023 : 2024,
    amount: ((i * 37) % 1000) + (i % 5),
    customer_id: (i % 50) + 1,
  }));
}

export function customerRows(): Array<{ customer_id: number; segment: string }> {
  return Array.from({ length: 50 }, (_, i) => ({
    customer_id: i + 1,
    segment: i % 2 === 0 ? "retail" : "enterprise",
  }));
}

/** Rows as CSV text with a header. */
export function toCsv(rows: ReadonlyArray<Record<string, unknown>>): string {
  const columns = Object.keys(rows[0] ?? {});
  const lines = [columns.join(",")];
  for (const row of rows) lines.push(columns.map((c) => String(row[c] ?? "")).join(","));
  return `${lines.join("\n")}\n`;
}

/** A fresh temp directory (real path) and a cleanup function. */
export async function tempDir(
  prefix: string,
): Promise<{ path: string; cleanup: () => Promise<void> }> {
  const path = await realpath(await mkdtemp(join(tmpdir(), prefix)));
  return { path, cleanup: () => rm(path, { recursive: true, force: true }) };
}

export async function writeText(params: { path: string; text: string }): Promise<void> {
  await writeFile(params.path, params.text);
}

/** Sum of `amount` per region, descending — the reference answer for tests. */
export function revenueByRegion(
  rows: ReadonlyArray<SaleRow>,
): Array<{ region: string; revenue: number }> {
  const totals = new Map<string, number>();
  for (const row of rows) totals.set(row.region, (totals.get(row.region) ?? 0) + row.amount);
  return [...totals.entries()]
    .map(([region, revenue]) => ({ region, revenue }))
    .sort((a, b) => b.revenue - a.revenue);
}
