import { sql } from "drizzle-orm";
import { execRaw, type DrizzleDb } from "@spilne/perfect-postgres";

export interface RequestQuotaConfig {
  readonly db: DrizzleDb;
  readonly perMinute: number;
  readonly perNamespaceDay: number;
  readonly now?: () => number;
}

/** Replica-safe fixed-window request limits stored in Postgres. */
export class PostgresRequestQuota {
  private readonly now: () => number;

  constructor(private readonly config: RequestQuotaConfig) {
    this.now = config.now ?? Date.now;
  }

  async ensureSchema(): Promise<void> {
    await execRaw(
      this.config.db,
      sql`CREATE TABLE IF NOT EXISTS zorya_host_request_quota (
        bucket text NOT NULL,
        scope text NOT NULL,
        window_start bigint NOT NULL,
        count bigint NOT NULL,
        PRIMARY KEY (bucket, scope, window_start)
      )`,
    );
    await execRaw(
      this.config.db,
      sql`CREATE INDEX IF NOT EXISTS zorya_host_request_quota_window_idx
          ON zorya_host_request_quota (window_start)`,
    );
  }

  async admit(request: Request): Promise<Response | undefined> {
    const path = new URL(request.url).pathname;
    if (path === "/api/health" || path === "/api/ready") return undefined;
    const now = this.now();
    const minuteMs = 60_000;
    const dayMs = 86_400_000;
    const source = request.headers.get("x-forwarded-for")?.split(",", 1)[0]?.trim() || "direct";
    const namespace =
      request.headers.get("x-promin-namespace")?.trim() || pathNamespace(path) || "org";
    const rateAllowed = await this.consume(
      "source-minute",
      source,
      now,
      minuteMs,
      this.config.perMinute,
    );
    if (!rateAllowed) return limited("rate_limit_exceeded", secondsUntil(now, minuteMs));
    const quotaAllowed = await this.consume(
      "namespace-day",
      namespace,
      now,
      dayMs,
      this.config.perNamespaceDay,
    );
    if (!quotaAllowed) return limited("namespace_quota_exceeded", secondsUntil(now, dayMs));
    return undefined;
  }

  private async consume(
    bucket: string,
    scope: string,
    now: number,
    windowMs: number,
    limit: number,
  ): Promise<boolean> {
    const windowStart = Math.floor(now / windowMs) * windowMs;
    const rows = await execRaw(
      this.config.db,
      sql`INSERT INTO zorya_host_request_quota (bucket, scope, window_start, count)
          VALUES (${bucket}, ${scope}, ${windowStart}, 1)
          ON CONFLICT (bucket, scope, window_start) DO UPDATE
          SET count = zorya_host_request_quota.count + 1
          WHERE zorya_host_request_quota.count < ${limit}
          RETURNING count`,
    );
    return rows.length === 1;
  }
}

function pathNamespace(path: string): string | undefined {
  const match = /^\/ns\/([^/]+)(?:\/|$)/.exec(path);
  return match?.[1] ? decodeURIComponent(match[1]) : undefined;
}

function secondsUntil(now: number, windowMs: number): number {
  return Math.max(1, Math.ceil((windowMs - (now % windowMs)) / 1_000));
}

function limited(error: string, retryAfter: number): Response {
  return Response.json(
    { error, retryAfter },
    { status: 429, headers: { "retry-after": String(retryAfter) } },
  );
}
