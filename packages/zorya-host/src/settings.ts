import type { RemoteWorkersConfig } from "@promin/zorya";

export interface ReferenceHostSettings {
  readonly databaseUrl: string;
  readonly publicBaseUrl: string;
  readonly port: number;
  readonly hostname: string;
  readonly instanceId: string;
  readonly uiDir: string;
  readonly oidc: {
    readonly provider: "google" | "oidc";
    readonly issuer?: string;
    readonly clientId: string;
    readonly clientSecret: string;
    readonly groupsClaim?: string;
  };
  readonly allowedDomains: ReadonlyArray<string>;
  readonly adminEmails: ReadonlyArray<string>;
  readonly sessionSecret: string;
  readonly auditKeyId: string;
  readonly auditHmacKey: string;
  readonly workerCredentials: NonNullable<RemoteWorkersConfig["credentials"]>;
  readonly poolMax: number;
  readonly statementTimeoutMs: number;
  readonly rateLimitPerMinute: number;
  readonly sourceQuotaPerDay: number;
  readonly trustProxyHeaders: boolean;
  readonly workflowMigrations: string;
  readonly securityMigrations: string;
  readonly migrateOnly: boolean;
  readonly enablePgvector: boolean;
}

export function loadReferenceHostSettings(
  env: Readonly<Record<string, string | undefined>> = process.env,
): ReferenceHostSettings {
  const provider = optional(env, "ZORYA_OIDC_PROVIDER", "oidc");
  if (provider !== "google" && provider !== "oidc") {
    throw new Error("ZORYA_OIDC_PROVIDER must be google or oidc");
  }
  const issuer = provider === "oidc" ? required(env, "ZORYA_OIDC_ISSUER") : undefined;
  const publicBaseUrl = required(env, "ZORYA_PUBLIC_BASE_URL");
  if (new URL(publicBaseUrl).protocol !== "https:") {
    throw new Error("ZORYA_PUBLIC_BASE_URL must use https");
  }
  const sessionSecret = required(env, "ZORYA_SESSION_SECRET");
  const auditHmacKey = required(env, "ZORYA_AUDIT_HMAC_KEY");
  if (sessionSecret.length < 32)
    throw new Error("ZORYA_SESSION_SECRET must be at least 32 characters");
  if (auditHmacKey.length < 32)
    throw new Error("ZORYA_AUDIT_HMAC_KEY must be at least 32 characters");
  const allowedDomains = list(required(env, "ZORYA_ALLOWED_DOMAINS"));
  if (allowedDomains.length === 0) throw new Error("ZORYA_ALLOWED_DOMAINS must not be empty");
  const workerCredentials = workerCredentialList(required(env, "ZORYA_WORKER_CREDENTIALS_JSON"));
  return {
    databaseUrl: required(env, "DATABASE_URL"),
    publicBaseUrl,
    port: positiveInt(env, "PORT", 4100),
    hostname: optional(env, "HOST", "0.0.0.0"),
    instanceId: optional(env, "INSTANCE_ID", `zorya-${process.pid}`),
    uiDir: optional(env, "ZORYA_UI_DIR", "/app/public"),
    oidc: {
      provider,
      ...(issuer !== undefined && { issuer }),
      clientId: required(env, "ZORYA_OIDC_CLIENT_ID"),
      clientSecret: required(env, "ZORYA_OIDC_CLIENT_SECRET"),
      ...(env.ZORYA_OIDC_GROUPS_CLAIM && {
        groupsClaim: env.ZORYA_OIDC_GROUPS_CLAIM,
      }),
    },
    allowedDomains,
    adminEmails: list(env.ZORYA_ADMIN_EMAILS ?? ""),
    sessionSecret,
    auditKeyId: optional(env, "ZORYA_AUDIT_KEY_ID", "host-v1"),
    auditHmacKey,
    workerCredentials,
    poolMax: positiveInt(env, "PG_POOL_MAX", 20),
    statementTimeoutMs: positiveInt(env, "PG_STATEMENT_TIMEOUT_MS", 30_000),
    rateLimitPerMinute: positiveInt(env, "ZORYA_RATE_LIMIT_PER_MINUTE", 600),
    sourceQuotaPerDay: positiveInt(env, "ZORYA_SOURCE_QUOTA_PER_DAY", 100_000),
    trustProxyHeaders: env.ZORYA_TRUST_PROXY_HEADERS === "1",
    workflowMigrations: optional(env, "ZORYA_WORKFLOW_MIGRATIONS", "/app/migrations/workflow"),
    securityMigrations: optional(env, "ZORYA_SECURITY_MIGRATIONS", "/app/migrations/security"),
    migrateOnly: env.ZORYA_MIGRATE_ONLY === "1",
    enablePgvector: env.ZORYA_ENABLE_PGVECTOR !== "0",
  };
}

function required(env: Readonly<Record<string, string | undefined>>, name: string): string {
  const value = env[name]?.trim();
  if (!value) throw new Error(`${name} is required`);
  return value;
}

function optional(
  env: Readonly<Record<string, string | undefined>>,
  name: string,
  fallback: string,
): string {
  return env[name]?.trim() || fallback;
}

function positiveInt(
  env: Readonly<Record<string, string | undefined>>,
  name: string,
  fallback: number,
): number {
  const value = Number(env[name] ?? fallback);
  if (!Number.isSafeInteger(value) || value < 1)
    throw new Error(`${name} must be a positive integer`);
  return value;
}

function list(value: string): string[] {
  return [
    ...new Set(
      value
        .split(",")
        .map((entry) => entry.trim())
        .filter(Boolean),
    ),
  ];
}

function workerCredentialList(value: string): NonNullable<RemoteWorkersConfig["credentials"]> {
  let parsed: unknown;
  try {
    parsed = JSON.parse(value);
  } catch {
    throw new Error("ZORYA_WORKER_CREDENTIALS_JSON must be valid JSON");
  }
  if (!Array.isArray(parsed) || parsed.length === 0) {
    throw new Error("ZORYA_WORKER_CREDENTIALS_JSON must contain at least one credential");
  }
  return parsed.map((entry, index) => {
    const value = entry as Record<string, unknown>;
    if (typeof value.key !== "string" || value.key.length < 16) {
      throw new Error(`worker credential ${index} key must be at least 16 characters`);
    }
    if (typeof value.workerId !== "string" || value.workerId.length === 0) {
      throw new Error(`worker credential ${index} workerId is required`);
    }
    if (
      !Array.isArray(value.namespaces) ||
      value.namespaces.length === 0 ||
      value.namespaces.some((item) => typeof item !== "string" || item.length === 0)
    ) {
      throw new Error(`worker credential ${index} namespaces must be a non-empty string array`);
    }
    const capabilities = value.capabilities ?? ["storage", "registry", "starts"];
    if (
      !Array.isArray(capabilities) ||
      capabilities.some((item) => item !== "storage" && item !== "registry" && item !== "starts")
    ) {
      throw new Error(`worker credential ${index} capabilities are invalid`);
    }
    return {
      key: value.key,
      workerId: value.workerId,
      namespaces: value.namespaces as string[],
      capabilities: capabilities as Array<"storage" | "registry" | "starts">,
    };
  });
}
