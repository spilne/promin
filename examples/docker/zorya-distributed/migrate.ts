import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import { migrate } from "@promin/postgres";
import type { DrizzleDb } from "@spilne/perfect-postgres";

for (const name of ["AGENT_ONE_DATABASE_URL", "AGENT_TWO_DATABASE_URL"] as const) {
  const url = process.env[name];
  if (!url) throw new Error(`${name} is required`);
  const sql = postgres(url, { max: 1, onnotice: () => {} });
  try {
    await migrate(drizzle(sql) as unknown as DrizzleDb);
  } finally {
    await sql.end({ timeout: 2 });
  }
}
