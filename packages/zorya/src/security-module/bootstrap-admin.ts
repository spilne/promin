import { randomUUID } from "node:crypto";
import type { DurableSecurityAudit } from "./security-audit.ts";
import type { ProviderIdentity, SecurityStore, SecurityUser } from "./security-store.ts";

export interface BootstrapProviderAdminParams {
  readonly providerId: string;
  readonly issuer: string;
  readonly subject: string;
  readonly email: string;
  readonly createdBy: string;
  readonly reason: string;
  readonly userId?: string;
}

export interface BootstrapProviderAdminResult {
  readonly user: SecurityUser;
  readonly identity: ProviderIdentity;
  readonly created: boolean;
}

/** Host-local first-admin provisioning; no network route mounts this manager. */
export class BootstrapAdminManager {
  constructor(
    private readonly store: SecurityStore,
    private readonly audit: DurableSecurityAudit,
    private readonly idFactory: () => string = randomUUID,
  ) {}

  async provision(params: BootstrapProviderAdminParams): Promise<BootstrapProviderAdminResult> {
    const existing = await this.store.getProviderIdentity({
      providerId: params.providerId,
      issuer: params.issuer,
      subject: params.subject,
    });
    if (existing && params.userId !== undefined && existing.userId !== params.userId) {
      throw new Error("BootstrapAdminManager: provider identity belongs to another user");
    }
    const userId = params.userId ?? existing?.userId ?? this.idFactory();
    const occurredAt = await this.store.currentTimeMs();
    return this.audit.bootstrapProviderAdmin({
      userId,
      providerId: params.providerId,
      issuer: params.issuer,
      subject: params.subject,
      email: params.email,
      createdBy: params.createdBy,
      reason: params.reason,
      occurredAt,
    });
  }
}
