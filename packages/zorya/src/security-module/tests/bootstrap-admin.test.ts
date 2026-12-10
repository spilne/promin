import { describe, expect, it } from "bun:test";
import { FakeWallClock } from "@promin/workflow";
import { ORG_WIDE_NAMESPACE } from "../../server/security/security.ts";
import { BootstrapAdminManager } from "../bootstrap-admin.ts";
import { InMemorySecurityStore } from "../in-memory-security-store.ts";
import { DurableSecurityAudit } from "../security-audit.ts";
import { createZoryaSecurity } from "../zorya-security.ts";

const AUDIT_KEY = "audit-key-material-that-is-at-least-32-bytes";

describe("host-local first-admin bootstrap", () => {
  it("atomically provisions an audited provider admin while the provider is unavailable", async () => {
    const clock = FakeWallClock.create(1_000);
    const store = new InMemorySecurityStore({ clock });
    let auditId = 0;
    const audit = new DurableSecurityAudit({
      store,
      activeKeyId: "key-1",
      keys: { "key-1": AUDIT_KEY },
      clock,
      idFactory: () => `bootstrap-audit-${++auditId}`,
    });
    const manager = new BootstrapAdminManager(store, audit, () => "first-admin");
    const provisioned = await manager.provision({
      providerId: "oidc",
      issuer: "https://identity.example.test",
      subject: "provider-subject",
      email: "admin@example.com",
      createdBy: "host-operator",
      reason: "initial deployment",
    });
    expect(provisioned).toMatchObject({
      created: true,
      user: { id: "first-admin", email: "admin@example.com", status: "active" },
    });
    expect(
      await store.resolveAccess({
        subject: { kind: "user", id: provisioned.user.id },
        namespaceId: ORG_WIDE_NAMESPACE,
      }),
    ).toMatchObject({ accessRoles: ["admin"] });
    expect((await store.listAuditRecords({ namespaceId: ORG_WIDE_NAMESPACE })).items).toMatchObject(
      [
        {
          event: "identity.bootstrap-admin",
          actor: { kind: "operator", id: "host-operator" },
          effective: { kind: "user", id: "first-admin" },
          metadata: { reason: "initial deployment", providerId: "oidc" },
        },
      ],
    );

    const security = createZoryaSecurity({
      store,
      loginProviders: [
        {
          id: "oidc",
          authorizationUrl: async () => {
            throw new Error("provider unavailable");
          },
          exchange: async () => {
            throw new Error("provider unavailable");
          },
        },
      ],
      publicBaseUrl: "https://zorya.test",
      allowedDomains: ["example.com"],
      auditSink: audit,
      secret: "0123456789abcdef0123456789abcdef",
      clock,
    });
    expect(
      await security.resolvePrincipal({ kind: "user", id: provisioned.user.id }),
    ).toMatchObject({ accessRoles: { org: ["admin"] } });
  });
});
