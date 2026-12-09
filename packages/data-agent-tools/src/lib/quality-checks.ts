import { z } from "zod";
import { DataFrame, type ExpectationResult } from "@promin/data";
import { QuerySpecError } from "./query-spec.ts";
import { previewCell, type PreviewCell } from "./limits.ts";

type Row = Record<string, unknown>;

const ColumnName = z.string().min(1).max(128);
const Severity = z
  .enum(["error", "warning"])
  .default("error")
  .describe("A failed warning check does not fail the run");

export const QualityCheckSchema = z.discriminatedUnion("check", [
  z.object({ check: z.literal("not_null"), column: ColumnName, severity: Severity }),
  z.object({ check: z.literal("unique"), column: ColumnName, severity: Severity }),
  z.object({
    check: z.literal("between"),
    column: ColumnName,
    min: z.number(),
    max: z.number(),
    severity: Severity,
  }),
  z.object({
    check: z.literal("in_set"),
    column: ColumnName,
    values: z
      .array(z.union([z.string(), z.number(), z.boolean()]))
      .min(1)
      .max(1_000),
    severity: Severity,
  }),
  z.object({
    check: z.literal("matches"),
    column: ColumnName,
    pattern: z.string().min(1).max(200).describe("JavaScript regular expression"),
    severity: Severity,
  }),
  z.object({
    check: z.literal("row_count"),
    min: z.number().int().nonnegative().optional(),
    max: z.number().int().nonnegative().optional(),
    severity: Severity,
  }),
  z.object({
    check: z.literal("references"),
    column: ColumnName,
    dataset: z.string().min(1).describe("Dataset whose `referenceColumn` must contain every value"),
    referenceColumn: ColumnName,
    severity: Severity,
  }),
]);
export type QualityCheck = z.infer<typeof QualityCheckSchema>;

export interface QualityCheckResult {
  readonly check: string;
  readonly passed: boolean;
  readonly severity: "error" | "warning";
  readonly observed: PreviewCell;
  readonly expected: PreviewCell;
  readonly failingRows?: number;
  readonly sampleFailures?: ReadonlyArray<PreviewCell>;
}

export interface QualityReport {
  readonly dataset: string;
  readonly rowsChecked: number;
  /** False when any `error` check failed. */
  readonly passed: boolean;
  readonly summary: { passed: number; failed: number; warnings: number };
  readonly results: ReadonlyArray<QualityCheckResult>;
}

/**
 * Run `checks` with the data-quality module's `ExpectationSuite` over
 * `rows`. `references` lists the rows of every dataset a `references`
 * check names.
 */
export async function runQualityChecks(params: {
  dataset: string;
  rows: Row[];
  columns: ReadonlyArray<string>;
  checks: ReadonlyArray<QualityCheck>;
  references: ReadonlyMap<string, { rows: Row[]; columns: ReadonlyArray<string> }>;
  maxCellChars: number;
}): Promise<QualityReport> {
  const suite = DataFrame.fromArray(params.rows).expect();
  const need = (column: string, where: string, columns: ReadonlyArray<string>): void => {
    if (!columns.includes(column)) {
      throw new QuerySpecError(
        `${where}: unknown column "${column}". Available: ${columns.join(", ") || "(none)"}.`,
      );
    }
  };
  for (const check of params.checks) {
    const severity = { severity: check.severity };
    switch (check.check) {
      case "not_null":
        need(check.column, check.check, params.columns);
        suite.expectNotNull(check.column, severity);
        break;
      case "unique":
        need(check.column, check.check, params.columns);
        suite.expectUnique(check.column, severity);
        break;
      case "between":
        need(check.column, check.check, params.columns);
        suite.expectBetween(check.column, { min: check.min, max: check.max, ...severity });
        break;
      case "in_set":
        need(check.column, check.check, params.columns);
        suite.expectIn(check.column, { values: check.values, ...severity });
        break;
      case "matches": {
        need(check.column, check.check, params.columns);
        let pattern: RegExp;
        try {
          pattern = new RegExp(check.pattern);
        } catch (err) {
          throw new QuerySpecError(
            `matches: invalid pattern: ${err instanceof Error ? err.message : String(err)}`,
          );
        }
        suite.expectMatch(check.column, { pattern, ...severity });
        break;
      }
      case "row_count":
        suite.expectRowCount({
          ...(check.min !== undefined && { min: check.min }),
          ...(check.max !== undefined && { max: check.max }),
          ...severity,
        });
        break;
      case "references": {
        need(check.column, check.check, params.columns);
        const reference = params.references.get(check.dataset);
        if (!reference) throw new QuerySpecError(`references: unknown dataset "${check.dataset}".`);
        need(check.referenceColumn, `references ${check.dataset}`, reference.columns);
        suite.expectReferentialIntegrity(check.column, {
          referenceTable: DataFrame.fromArray(reference.rows),
          referenceColumn: check.referenceColumn,
          ...severity,
        });
        break;
      }
    }
  }
  const validation = await suite.validate();
  const cell = (value: unknown): PreviewCell =>
    previewCell({ value, maxCellChars: Math.min(params.maxCellChars, 80) });
  return {
    dataset: params.dataset,
    rowsChecked: params.rows.length,
    passed: validation.passed,
    summary: {
      passed: validation.summary.passed,
      failed: validation.summary.failed,
      warnings: validation.summary.warnings,
    },
    results: validation.results.map((r: ExpectationResult) => ({
      check: r.expectation,
      passed: r.passed,
      severity: r.severity,
      observed: cell(r.details.observed),
      expected: cell(r.details.expected),
      ...(r.details.failingRows !== undefined && { failingRows: r.details.failingRows }),
      ...(r.details.sampleFailures !== undefined &&
        r.details.sampleFailures.length > 0 && {
          sampleFailures: r.details.sampleFailures.slice(0, 3).map(cell),
        }),
    })),
  };
}
