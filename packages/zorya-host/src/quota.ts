import { sql } from "drizzle-orm";
import { execRaw, type DrizzleDb } from "@spilne/perfect-postgres";

export interface RequestQuotaConfig {
  readonly db: DrizzleDb;
  readonly perMinute: number;
  readonly perSourceDay: number;
  readonly now?: () => number;
  /** Trust ingress-sanitized forwarding headers. Disabled by default. */
  readonly trustProxyHeaders?: boolean;
}

/** Replica-safe fixed-window request limits stored in Postgres. */
export class PostgresRequestQuota {
  private readonly now: () => number;
  private lastCleanupAt = 0;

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
    await this.cleanup(now, dayMs);
    const scopes = requestQuotaScopes(request, this.config.trustProxyHeaders === true);
    // Admission runs before authentication. Both limits therefore use only
    // the trusted transport source; tenant quotas belong after authorization.
    const rateAllowed = await this.consume(
      "source-minute",
      scopes.minute,
      now,
      minuteMs,
      this.config.perMinute,
    );
    if (!rateAllowed) return limited("rate_limit_exceeded", secondsUntil(now, minuteMs));
    const quotaAllowed = await this.consume(
      "source-day",
      scopes.day,
      now,
      dayMs,
      this.config.perSourceDay,
    );
    if (!quotaAllowed) return limited("request_quota_exceeded", secondsUntil(now, dayMs));
    return undefined;
  }

  private async cleanup(now: number, dayMs: number): Promise<void> {
    if (now - this.lastCleanupAt < 60 * 60_000) return;
    this.lastCleanupAt = now;
    await execRaw(
      this.config.db,
      sql`DELETE FROM zorya_host_request_quota WHERE window_start < ${now - 2 * dayMs}`,
    );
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

export function requestSource(request: Request, trustProxyHeaders: boolean): string {
  if (trustProxyHeaders) {
    const forwarded = request.headers.get("x-forwarded-for")?.split(",", 1)[0]?.trim();
    if (forwarded) return `proxy:${forwarded}`;
  }
  return "direct";
}

export function requestQuotaScopes(
  request: Request,
  trustProxyHeaders: boolean,
): { readonly minute: string; readonly day: string } {
  const source = requestSource(request, trustProxyHeaders);
  return { minute: source, day: source };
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
