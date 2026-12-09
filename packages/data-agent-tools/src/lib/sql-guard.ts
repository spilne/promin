/**
 * Read-only SQL enforcement for `sql_query`, decided on DuckDB's own parse
 * tree (`json_serialize_sql`), not on the SQL text:
 *
 * - `json_serialize_sql` serializes SELECT statements only, so DDL, DML,
 *   `COPY`, `ATTACH`, `SET`, `PRAGMA`, `INSTALL` / `LOAD` and `CALL` are
 *   refused by the parser itself, and so is more than one statement.
 * - Table functions are refused except a short allowlist (`range`,
 *   `generate_series`, `unnest`): no `read_csv`, `read_parquet`, `glob`,
 *   `query`, `duckdb_settings` and the like.
 * - Every table reference must be an unqualified registered dataset, a
 *   handle id, or a CTE of the query. A qualified name (an attached
 *   database's other tables, `information_schema`) and a quoted file path
 *   (DuckDB's replacement scan, `FROM 'data.csv'`) are refused.
 *
 * The sandbox database is also opened with external access disabled and
 * its configuration locked (see `DuckDbSandbox`), so a file read that got
 * past this check would still fail.
 */

/** A SQL query `sql_query` refuses to run. */
export class SqlRejectedError extends Error {
  override readonly name = "SqlRejectedError";
}

const ALLOWED_TABLE_FUNCTIONS = new Set(["range", "generate_series", "unnest"]);

/** What the guard learned from an accepted query. */
export interface AcceptedSql {
  /** The query with trailing semicolons and whitespace removed, ready to wrap. */
  readonly sql: string;
  /**
   * Unqualified table names the query reads, excluding its own CTEs,
   * de-duplicated case-insensitively. The caller checks each is a
   * registered dataset or handle.
   */
  readonly tables: ReadonlyArray<string>;
}

/**
 * Check `serialized` — the JSON `json_serialize_sql(sql)` returned for
 * `sql`. Throws `SqlRejectedError` with a model-readable reason.
 */
export function checkReadOnlySql(params: { sql: string; serialized: string }): AcceptedSql {
  let tree: unknown;
  try {
    tree = JSON.parse(params.serialized);
  } catch {
    throw new SqlRejectedError("The query could not be parsed.");
  }
  if (!isRecord(tree)) throw new SqlRejectedError("The query could not be parsed.");
  if (tree["error"] === true) {
    const message = typeof tree["error_message"] === "string" ? tree["error_message"] : "";
    if (/only select statements/i.test(message)) {
      throw new SqlRejectedError(
        "Only read-only SELECT queries (optionally starting with WITH) are allowed.",
      );
    }
    throw new SqlRejectedError(`The query does not parse: ${message || "syntax error"}`);
  }
  const statements = tree["statements"];
  if (!Array.isArray(statements) || statements.length !== 1) {
    throw new SqlRejectedError("Send exactly one SELECT statement per call.");
  }

  const ctes = new Set<string>();
  const referenced: string[] = [];
  const functions: string[] = [];
  const qualified: string[] = [];
  walk(statements[0], (node) => {
    const map = node["cte_map"];
    if (isRecord(map) && Array.isArray(map["map"])) {
      for (const entry of map["map"]) {
        if (isRecord(entry) && typeof entry["key"] === "string")
          ctes.add(entry["key"].toLowerCase());
      }
    }
    if (node["type"] === "TABLE_FUNCTION") {
      const fn = node["function"];
      const name =
        isRecord(fn) && typeof fn["function_name"] === "string" ? fn["function_name"] : "?";
      functions.push(name);
    }
    if (node["type"] === "BASE_TABLE" && typeof node["table_name"] === "string") {
      const catalog = typeof node["catalog_name"] === "string" ? node["catalog_name"] : "";
      const schema = typeof node["schema_name"] === "string" ? node["schema_name"] : "";
      if (catalog !== "" || schema !== "") {
        qualified.push([catalog, schema, node["table_name"]].filter((p) => p !== "").join("."));
      } else {
        referenced.push(node["table_name"]);
      }
    }
  });

  const banned = functions.filter((name) => !ALLOWED_TABLE_FUNCTIONS.has(name.toLowerCase()));
  if (banned.length > 0) {
    throw new SqlRejectedError(
      `Table function ${banned.map((n) => `${n}()`).join(", ")} is not allowed. ` +
        "Query registered datasets by name (see list_datasets).",
    );
  }
  if (qualified.length > 0) {
    throw new SqlRejectedError(
      `Qualified table names are not allowed (${qualified.join(", ")}). ` +
        "Query registered datasets by their plain name.",
    );
  }
  const tables = new Map<string, string>();
  for (const name of referenced) {
    const lower = name.toLowerCase();
    if (ctes.has(lower) || tables.has(lower)) continue;
    tables.set(lower, name);
  }
  return { sql: stripTrailingSemicolons(params.sql), tables: [...tables.values()] };
}

function stripTrailingSemicolons(sql: string): string {
  let out = sql.trim();
  while (out.endsWith(";")) out = out.slice(0, -1).trimEnd();
  return out;
}

function walk(value: unknown, visit: (node: Record<string, unknown>) => void): void {
  if (Array.isArray(value)) {
    for (const item of value) walk(item, visit);
    return;
  }
  if (!isRecord(value)) return;
  visit(value);
  for (const child of Object.values(value)) walk(child, visit);
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value);
}
