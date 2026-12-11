import { drizzle } from "drizzle-orm/postgres-js";
import { sql } from "drizzle-orm";
import postgres from "postgres";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { migrate } from "@promin/postgres";
import { migrateSecurityStore } from "@promin/zorya/security/postgres";
import { PostgresRequestQuota } from "./quota.ts";
import { PostgresSandboxCoordinator } from "./sandbox-coordinator.ts";

const databaseUrl = process.env.DATABASE_URL?.trim();
if (!databaseUrl) throw new Error("DATABASE_URL is required");
const positiveInt = (name: string, fallback: number) => {
  const value = Number(process.env[name] ?? fallback);
  if (!Number.isSafeInteger(value) || value < 1) throw new Error(`${name} must be positive`);
  return value;
};
const client = postgres(databaseUrl, {
  max: positiveInt("PG_POOL_MAX", 5),
  connection: { statement_timeout: positiveInt("PG_STATEMENT_TIMEOUT_MS", 30_000) },
});
const db = drizzle(client) as unknown as DrizzleDb;
const logger = {
  info: (message: string) => console.log(JSON.stringify({ level: "info", msg: message })),
  error: (message: string, error?: unknown) =>
    console.error(JSON.stringify({ level: "error", msg: message, error: String(error ?? "") })),
};
try {
  await migrate(db, {
    migrationsFolder: process.env.ZORYA_WORKFLOW_MIGRATIONS ?? "/app/migrations/workflow",
    logger,
  });
  await migrateSecurityStore(db, {
    migrationsFolder: process.env.ZORYA_SECURITY_MIGRATIONS ?? "/app/migrations/security",
    logger,
  });
  if (process.env.ZORYA_ENABLE_PGVECTOR !== "0") {
    await db.execute(sql`CREATE EXTENSION IF NOT EXISTS vector`);
  }
  await new PostgresRequestQuota({
    db,
    perMinute: positiveInt("ZORYA_RATE_LIMIT_PER_MINUTE", 600),
    perSourceDay: positiveInt("ZORYA_SOURCE_QUOTA_PER_DAY", 100_000),
  }).ensureSchema();
  await new PostgresSandboxCoordinator({ db }).ensureSchema();
} finally {
  await client.end({ timeout: 5 });
}
