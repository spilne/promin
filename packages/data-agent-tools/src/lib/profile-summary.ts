import type { ColumnProfile, ProfileReport } from "@promin/data";
import { clip } from "./limits.ts";

/** A compact per-column profile, sized for a model's context. */
export type ColumnSummary =
  | {
      readonly type: "numeric";
      readonly nullPct: number;
      readonly unique: number;
      readonly min: number;
      readonly max: number;
      readonly mean: number;
      readonly median: number;
      readonly std: number;
    }
  | {
      readonly type: "string";
      readonly nullPct: number;
      readonly unique: number;
      readonly minLength: number;
      readonly maxLength: number;
      readonly top: ReadonlyArray<{ readonly value: string; readonly count: number }>;
    }
  | { readonly type: "boolean"; readonly nullPct: number; readonly truePct: number }
  | {
      readonly type: "date";
      readonly nullPct: number;
      readonly unique: number;
      readonly min: string;
      readonly max: string;
    };

export interface ProfileSummary {
  readonly rowsProfiled: number;
  /** True when only the first `rowsProfiled` rows were profiled. */
  readonly sampled: boolean;
  readonly duplicateRows: number;
  readonly columns: Readonly<Record<string, ColumnSummary>>;
  readonly warnings: ReadonlyArray<string>;
  /** Set when columns or warnings were left out to stay small. */
  readonly note?: string;
}

const MAX_COLUMNS = 50;
const MAX_WARNINGS = 10;
const MAX_TOP_VALUES = 5;

/** Condense a `ProfileReport` to what a model needs to plan its next query. */
export function summarizeProfile(params: {
  report: ProfileReport;
  sampled: boolean;
}): ProfileSummary {
  const { report } = params;
  const entries = Object.entries(report.columns);
  const columns: Record<string, ColumnSummary> = {};
  for (const [name, profile] of entries.slice(0, MAX_COLUMNS))
    columns[name] = summarizeColumn(profile);
  const warnings = report.warnings
    .filter((w) => w.type !== "high_correlation")
    .map((w) => clip({ text: w.message, max: 160 }));
  const notes: string[] = [];
  if (entries.length > MAX_COLUMNS)
    notes.push(`${entries.length - MAX_COLUMNS} more columns not profiled here`);
  if (warnings.length > MAX_WARNINGS) notes.push(`${warnings.length - MAX_WARNINGS} more warnings`);
  return {
    rowsProfiled: report.rowCount,
    sampled: params.sampled,
    duplicateRows: report.duplicateRows,
    columns,
    warnings: warnings.slice(0, MAX_WARNINGS),
    ...(notes.length > 0 && { note: notes.join("; ") }),
  };
}

function summarizeColumn(profile: ColumnProfile): ColumnSummary {
  switch (profile.type) {
    case "numeric":
      return {
        type: "numeric",
        nullPct: round(profile.nullPct),
        unique: profile.uniqueCount,
        min: round(profile.min),
        max: round(profile.max),
        mean: round(profile.mean),
        median: round(profile.median),
        std: round(profile.std),
      };
    case "string":
      return {
        type: "string",
        nullPct: round(profile.nullPct),
        unique: profile.uniqueCount,
        minLength: profile.minLength,
        maxLength: profile.maxLength,
        top: profile.topValues
          .slice(0, MAX_TOP_VALUES)
          .map((t) => ({ value: clip({ text: t.value, max: 40 }), count: t.count })),
      };
    case "boolean":
      return { type: "boolean", nullPct: round(profile.nullPct), truePct: round(profile.truePct) };
    case "date":
      return {
        type: "date",
        nullPct: round(profile.nullPct),
        unique: profile.uniqueCount,
        min: profile.min,
        max: profile.max,
      };
  }
}

/** Four significant digits: enough to reason with, short in JSON. */
function round(value: number): number {
  if (!Number.isFinite(value) || value === 0) return value;
  return Number(value.toPrecision(4));
}
