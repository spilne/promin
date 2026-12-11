export interface SandboxReserveParams {
  namespace: string;
  sessionId: string;
  requestHash: string;
  leaseToken: string;
  maxConcurrent: number;
  activeTtlMs: number;
  replayTtlMs: number;
}

export interface SandboxSettleParams {
  namespace: string;
  sessionId: string;
  leaseToken: string;
}

export type SandboxReservation =
  | { outcome: "acquired" }
  | { outcome: "duplicate"; state: "active" | "terminal" }
  | { outcome: "mismatch" }
  | { outcome: "quota" }
  | { outcome: "ledger_full" };

/** Shared admission boundary for sandbox replay suppression and namespace quotas. */
export interface SandboxCoordinator {
  reserve(params: SandboxReserveParams): Promise<SandboxReservation>;
  settle(params: SandboxSettleParams): Promise<boolean>;
}

interface SessionRecord {
  namespace: string;
  requestHash: string;
  leaseToken?: string;
  state: "active" | "terminal";
  activeUntil: number;
  replayUntil: number;
}

export interface InMemorySandboxCoordinatorConfig {
  maxEntries?: number;
  now?: () => number;
}

/** Process-local coordinator for development and single-process use. */
export class InMemorySandboxCoordinator implements SandboxCoordinator {
  private readonly sessions = new Map<string, SessionRecord>();
  private readonly maxEntries: number;
  private readonly now: () => number;

  constructor(config?: InMemorySandboxCoordinatorConfig) {
    this.maxEntries = nonNegativeSafeInteger(
      config?.maxEntries ?? 100_000,
      "maximum replay entries",
    );
    this.now = config?.now ?? Date.now;
  }

  async reserve(params: SandboxReserveParams): Promise<SandboxReservation> {
    validateReserve(params);
    const now = this.now();
    this.prune(now);
    const key = sessionKey(params.namespace, params.sessionId);
    const existing = this.sessions.get(key);
    if (existing) {
      if (existing.requestHash !== params.requestHash) return { outcome: "mismatch" };
      return { outcome: "duplicate", state: existing.state };
    }
    if (this.sessions.size >= this.maxEntries) return { outcome: "ledger_full" };
    let active = 0;
    for (const record of this.sessions.values()) {
      if (record.namespace === params.namespace && record.state === "active") active++;
    }
    if (active >= params.maxConcurrent) return { outcome: "quota" };
    this.sessions.set(key, {
      namespace: params.namespace,
      requestHash: params.requestHash,
      leaseToken: params.leaseToken,
      state: "active",
      activeUntil: now + params.activeTtlMs,
      replayUntil: now + params.replayTtlMs,
    });
    return { outcome: "acquired" };
  }

  async settle(params: SandboxSettleParams): Promise<boolean> {
    const now = this.now();
    this.prune(now);
    const record = this.sessions.get(sessionKey(params.namespace, params.sessionId));
    if (!record || record.state !== "active" || record.leaseToken !== params.leaseToken) {
      return false;
    }
    record.state = "terminal";
    record.leaseToken = undefined;
    return true;
  }

  private prune(now: number): void {
    for (const [key, record] of this.sessions) {
      if (record.state === "active" && record.activeUntil <= now) {
        record.state = "terminal";
        record.leaseToken = undefined;
      }
      if (record.state === "terminal" && record.replayUntil <= now) this.sessions.delete(key);
    }
  }
}

function sessionKey(namespace: string, sessionId: string): string {
  return `${namespace}\0${sessionId}`;
}

function validateReserve(params: SandboxReserveParams): void {
  if (
    !params.namespace ||
    !params.sessionId ||
    !params.requestHash ||
    !params.leaseToken ||
    !Number.isSafeInteger(params.maxConcurrent) ||
    params.maxConcurrent < 1 ||
    !Number.isSafeInteger(params.activeTtlMs) ||
    params.activeTtlMs < 1 ||
    !Number.isSafeInteger(params.replayTtlMs) ||
    params.replayTtlMs < 1
  ) {
    throw new Error("Invalid sandbox reservation");
  }
}

function nonNegativeSafeInteger(value: number, label: string): number {
  if (!Number.isSafeInteger(value) || value < 0) {
    throw new TypeError(`InMemorySandboxCoordinator ${label} must be a non-negative safe integer`);
  }
  return value;
}
