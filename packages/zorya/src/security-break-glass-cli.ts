#!/usr/bin/env node

import { parseArgs } from "node:util";
import { pathToFileURL } from "node:url";
import { realpathSync } from "node:fs";

export interface BreakGlassCommandEnvironment {
  readonly ZORYA_SECURITY_DATABASE_URL?: string;
  readonly ZORYA_PUBLIC_BASE_URL?: string;
  readonly ZORYA_AUDIT_HMAC_KEY?: string;
  readonly ZORYA_AUDIT_KEY_ID?: string;
  readonly ZORYA_BREAK_GLASS_MAX_TTL_MS?: string;
}

/** Host-local CLI entry point. No Zorya HTTP route invokes this function. */
export async function runBreakGlassCommand(
  argv: ReadonlyArray<string>,
  environment: BreakGlassCommandEnvironment = process.env as BreakGlassCommandEnvironment,
): Promise<Readonly<Record<string, unknown>>> {
  const parsed = parseArgs({
    args: [...argv],
    allowPositionals: true,
    strict: true,
    options: {
      "principal-kind": { type: "string" },
      "principal-id": { type: "string" },
      reason: { type: "string" },
      "created-by": { type: "string" },
      "ttl-seconds": { type: "string" },
      "grant-id": { type: "string" },
      "revoked-by": { type: "string" },
      "provider-id": { type: "string" },
      issuer: { type: "string" },
      subject: { type: "string" },
      email: { type: "string" },
      "user-id": { type: "string" },
      mode: { type: "string" },
      help: { type: "boolean", short: "h" },
    },
  });
  if (parsed.values.help) return { usage: usageError().message };
  const [command] = parsed.positionals;
  if (command !== "issue" && command !== "revoke" && command !== "bootstrap-admin") {
    throw usageError();
  }

  const databaseUrl = requiredEnvironment(
    environment.ZORYA_SECURITY_DATABASE_URL,
    "ZORYA_SECURITY_DATABASE_URL",
  );
  const auditKey = requiredEnvironment(environment.ZORYA_AUDIT_HMAC_KEY, "ZORYA_AUDIT_HMAC_KEY");
  const auditKeyId = environment.ZORYA_AUDIT_KEY_ID ?? "host-break-glass";
  const maxTtlMs = optionalPositiveInteger(
    environment.ZORYA_BREAK_GLASS_MAX_TTL_MS,
    "ZORYA_BREAK_GLASS_MAX_TTL_MS",
  );
  // Keep the packaged command loadable without optional PostgreSQL peers so
  // `--help` can explain the required installation instead of crashing in the loader.
  const [
    { drizzle },
    { default: postgres },
    { BreakGlassAccessManager },
    { BootstrapAdminManager },
    { DurableSecurityAudit },
    { migrateSecurityStore },
    { PostgresSecurityStore },
  ] = await Promise.all([
    import("drizzle-orm/postgres-js"),
    import("postgres"),
    import("./security-module/break-glass.ts"),
    import("./security-module/bootstrap-admin.ts"),
    import("./security-module/security-audit.ts"),
    import("./security-postgres/migrate.ts"),
    import("./security-postgres/security-store.ts"),
  ]);

  const client = postgres(databaseUrl, { max: 1 });
  const db = drizzle(client);
  try {
    await migrateSecurityStore(db);
    const store = new PostgresSecurityStore({ db });
    const audit = new DurableSecurityAudit({
      store,
      activeKeyId: auditKeyId,
      keys: { [auditKeyId]: auditKey },
      outbox: {},
    });
    if (command === "bootstrap-admin") {
      const manager = new BootstrapAdminManager(store, audit);
      const result = await manager.provision({
        providerId: requiredOption(parsed.values["provider-id"], "--provider-id"),
        issuer: requiredOption(parsed.values.issuer, "--issuer"),
        subject: requiredOption(parsed.values.subject, "--subject"),
        email: requiredOption(parsed.values.email, "--email"),
        createdBy: requiredOption(parsed.values["created-by"], "--created-by"),
        reason: requiredOption(parsed.values.reason, "--reason"),
        ...(parsed.values["user-id"] !== undefined && { userId: parsed.values["user-id"] }),
      });
      return {
        command,
        user: result.user,
        identity: result.identity,
        created: result.created,
      };
    }

    const manager = new BreakGlassAccessManager({
      store,
      audit,
      publicBaseUrl: requiredEnvironment(
        environment.ZORYA_PUBLIC_BASE_URL,
        "ZORYA_PUBLIC_BASE_URL",
      ),
      ...(maxTtlMs !== undefined && { maxTtlMs }),
    });

    if (command === "issue") {
      const mode = parsed.values.mode;
      if (mode !== "bearer" && mode !== "browser") throw usageError();
      const principalKind = parsed.values["principal-kind"];
      if (principalKind !== "user" && principalKind !== "service-account") throw usageError();
      const principalId = requiredOption(parsed.values["principal-id"], "--principal-id");
      const reason = requiredOption(parsed.values.reason, "--reason");
      const createdBy = requiredOption(parsed.values["created-by"], "--created-by");
      const ttlSeconds = optionalPositiveInteger(parsed.values["ttl-seconds"], "--ttl-seconds");
      const issued = await manager.issue({
        principal: { kind: principalKind, id: principalId },
        reason,
        createdBy,
        ...(ttlSeconds !== undefined && { ttlMs: ttlSeconds * 1_000 }),
      });
      const common = {
        command: "issue",
        grantId: issued.grantId,
        principal: issued.principal,
        createdAt: new Date(issued.createdAt).toISOString(),
        expiresAt: new Date(issued.expiresAt).toISOString(),
        warning: "Secrets are shown once. Store them only in an approved temporary secret channel.",
      };
      return mode === "bearer"
        ? { ...common, mode, authorizationHeader: issued.authorizationHeader }
        : { ...common, mode, setCookieHeaders: issued.setCookieHeaders };
    }

    const grantId = requiredOption(parsed.values["grant-id"], "--grant-id");
    const revokedBy = requiredOption(parsed.values["revoked-by"], "--revoked-by");
    return {
      command: "revoke",
      grantId,
      outcome: await manager.revoke({ grantId, revokedBy }),
    };
  } finally {
    await client.end({ timeout: 5 });
  }
}

function requiredEnvironment(value: string | undefined, name: string): string {
  if (!value) throw new Error(`${name} is required`);
  return value;
}

function requiredOption(value: string | undefined, name: string): string {
  if (!value) throw new Error(`${name} is required\n${usageError().message}`);
  return value;
}

function optionalPositiveInteger(value: string | undefined, name: string): number | undefined {
  if (value === undefined) return undefined;
  if (!/^[1-9][0-9]*$/.test(value)) throw new TypeError(`${name} must be a positive integer`);
  const parsed = Number(value);
  if (!Number.isSafeInteger(parsed)) throw new TypeError(`${name} exceeds the safe integer range`);
  return parsed;
}

function usageError(): Error {
  return new Error(
    "Usage:\n" +
      "  zorya-break-glass issue --mode bearer|browser --principal-kind user|service-account --principal-id ID --reason TEXT --created-by OPERATOR [--ttl-seconds 900]\n" +
      "  zorya-break-glass revoke --grant-id ID --revoked-by OPERATOR\n" +
      "  zorya-security bootstrap-admin --provider-id ID --issuer URL --subject SUBJECT --email EMAIL --created-by OPERATOR --reason TEXT [--user-id ID]",
  );
}

if (process.argv[1] && import.meta.url === pathToFileURL(realpathSync(process.argv[1])).href) {
  runBreakGlassCommand(process.argv.slice(2))
    .then((result) => process.stdout.write(`${JSON.stringify(result, null, 2)}\n`))
    .catch((error: unknown) => {
      const message = error instanceof Error ? error.message : String(error);
      process.stderr.write(`zorya-break-glass: ${message}\n`);
      process.exitCode = 1;
    });
}
