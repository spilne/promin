import { describe, expect, it } from "bun:test";
import { referenceRequestQuotaConfig } from "./host.ts";
import { loadReferenceHostSettings } from "./settings.ts";

const base = {
  DATABASE_URL: "postgres://example/zorya",
  ZORYA_PUBLIC_BASE_URL: "https://zorya.example.com",
  ZORYA_OIDC_PROVIDER: "oidc",
  ZORYA_OIDC_ISSUER: "https://id.example.com",
  ZORYA_OIDC_CLIENT_ID: "client",
  ZORYA_OIDC_CLIENT_SECRET: "secret",
  ZORYA_ALLOWED_DOMAINS: "example.com",
  ZORYA_SESSION_SECRET: "s".repeat(32),
  ZORYA_AUDIT_HMAC_KEY: "a".repeat(32),
  ZORYA_WORKER_CREDENTIALS_JSON: JSON.stringify([
    {
      key: "worker-key-0123456789",
      workerId: "worker-a",
      namespaces: ["acme"],
    },
  ]),
};

describe("loadReferenceHostSettings", () => {
  it("loads a fail-closed production configuration", () => {
    const settings = loadReferenceHostSettings(base);
    expect(settings.oidc.issuer).toBe("https://id.example.com");
    expect(settings.workerCredentials[0]).toEqual({
      key: "worker-key-0123456789",
      workerId: "worker-a",
      namespaces: ["acme"],
      capabilities: ["storage", "registry", "starts"],
    });
    expect(settings.rateLimitPerMinute).toBe(600);
    expect(settings.trustProxyHeaders).toBe(false);
  });

  it("rejects an HTTP public URL", () => {
    expect(() =>
      loadReferenceHostSettings({
        ...base,
        ZORYA_PUBLIC_BASE_URL: "http://zorya.example.com",
      }),
    ).toThrow("must use https");
  });

  it("rejects missing secrets and unscoped workers", () => {
    expect(() => loadReferenceHostSettings({ ...base, ZORYA_SESSION_SECRET: undefined })).toThrow(
      "ZORYA_SESSION_SECRET is required",
    );
    expect(() =>
      loadReferenceHostSettings({
        ...base,
        ZORYA_WORKER_CREDENTIALS_JSON: JSON.stringify([
          {
            key: "worker-key-0123456789",
            workerId: "worker-a",
            namespaces: [],
          },
        ]),
      }),
    ).toThrow("namespaces must be a non-empty string array");
  });

  it("supports the Google preset without an issuer", () => {
    const settings = loadReferenceHostSettings({
      ...base,
      ZORYA_OIDC_PROVIDER: "google",
      ZORYA_OIDC_ISSUER: undefined,
    });
    expect(settings.oidc.provider).toBe("google");
    expect(settings.oidc.issuer).toBeUndefined();
  });

  it("wires trusted proxy handling into live request admission", () => {
    const settings = loadReferenceHostSettings({
      ...base,
      ZORYA_TRUST_PROXY_HEADERS: "1",
    });
    const config = referenceRequestQuotaConfig(settings, {} as never);
    expect(config.trustProxyHeaders).toBe(true);
  });
});
