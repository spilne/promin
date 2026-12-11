import { timingSafeEqual } from "node:crypto";
import { drizzle } from "drizzle-orm/postgres-js";
import postgres from "postgres";
import type { DrizzleDb } from "@spilne/perfect-postgres";
import { K8sRuntime, createSandboxRunnerFetchHandler } from "@promin/container";
import { PostgresSandboxCoordinator } from "./sandbox-coordinator.ts";
import { createProductionSandboxRunner } from "./sandbox-runner-host.ts";

function required(name: string): string {
  const value = process.env[name];
  if (!value) throw new Error(`${name} is required`);
  return value;
}

const sharedKey = required("SANDBOX_RUNNER_SHARED_KEY");
const databaseUrl = required("DATABASE_URL");
if (Buffer.byteLength(sharedKey, "utf8") < 32) {
  throw new Error("SANDBOX_RUNNER_SHARED_KEY must be at least 32 bytes");
}
const port = Number(process.env.PORT ?? "4200");
const client = postgres(databaseUrl, {
  max: 5,
  connection: { statement_timeout: 30_000 },
});
const db = drizzle(client) as unknown as DrizzleDb;
const coordinator = new PostgresSandboxCoordinator({ db });
await coordinator.ensureSchema();
await coordinator.prune();
const cleanupTimer = setInterval(() => {
  void coordinator.prune().catch((error) => {
    console.error(JSON.stringify({ component: "sandbox-runner", event: "cleanup-failed", error }));
  });
}, 60 * 60_000);
cleanupTimer.unref();
const runtime = new K8sRuntime({
  inCluster: true,
  namespace: process.env.SANDBOX_NAMESPACE ?? "promin-sandboxes",
  runtimeClassName: process.env.SANDBOX_RUNTIME_CLASS ?? "gvisor",
  manageNetworkPolicy: false,
  ttlAfterFinished: Number(process.env.SANDBOX_TTL_AFTER_FINISHED_SECONDS ?? "60"),
  nodeSelector: { "promin.dev/sandbox-node": "true" },
});
const runner = createProductionSandboxRunner({
  runtime,
  coordinator,
  maxConcurrentPerNamespace: Number(process.env.SANDBOX_MAX_CONCURRENT_PER_NAMESPACE ?? "4"),
  maxTtlMs: Number(process.env.SANDBOX_MAX_TTL_MS ?? "900000"),
  audit: (event) => console.info(JSON.stringify({ component: "sandbox-runner", ...event })),
});

function authentic(request: Request): boolean {
  const token = request.headers.get("authorization")?.replace(/^Bearer /, "") ?? "";
  const actual = Buffer.from(token);
  const expected = Buffer.from(sharedKey);
  return actual.length === expected.length && timingSafeEqual(actual, expected);
}

const fetch = createSandboxRunnerFetchHandler({
  runner,
  authenticate: authentic,
});
Bun.serve({ hostname: "0.0.0.0", port, fetch });
console.info(JSON.stringify({ component: "sandbox-runner", event: "listening", port }));
