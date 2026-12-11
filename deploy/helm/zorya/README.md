# Zorya reference deployment

This chart runs the Postgres-only reference host. Supply an external Postgres
database with the `vector` extension available, an HTTPS public URL, OIDC
credentials and a pre-created Kubernetes Secret. No demo data or source-file
discovery runs in this image.

```sh
helm upgrade --install zorya deploy/helm/zorya \
  --namespace zorya --create-namespace \
  --set image.tag=0.1.1 \
  --set config.publicBaseUrl=https://zorya.example.com \
  --set config.oidcIssuer=https://id.example.com \
  --set config.allowedDomains=example.com \
  --set secrets.existingSecret=zorya-secrets
```

The secret must define `DATABASE_URL`, `ZORYA_OIDC_CLIENT_ID`,
`ZORYA_OIDC_CLIENT_SECRET`, `ZORYA_SESSION_SECRET`,
`ZORYA_AUDIT_HMAC_KEY`, and `ZORYA_WORKER_CREDENTIALS_JSON`. Put two entries
for the same worker ID in the JSON during credential rotation, deploy workers
with the new key, then remove the old entry.

The pre-upgrade hook applies both immutable migration streams before the
rolling deployment starts. Back up Postgres before upgrades. Roll back the
application with `helm rollback zorya <revision>`; migrations are forward
compatible and are not reversed. Never roll database files back independently
of a verified database restore.

Prometheus scrapes `/metrics`; OTLP traces and metrics use the standard
`OTEL_EXPORTER_OTLP_*` settings. Logs are JSON and carry request, trace and
span IDs. Optional channels such as Slack belong in a small custom host that
imports this package and adds the channel through `ZoryaServer.builder()`.

## Sandbox runner

Set `sandboxRunner.enabled=true` only after provisioning the sandbox namespace,
a gVisor/Kata RuntimeClass, and isolated nodes labelled
`promin.dev/sandbox-node=true`. Add `SANDBOX_RUNNER_SHARED_KEY` to the existing
Secret. The runner gets a narrow Role in the sandbox namespace; the main Zorya
service account intentionally has no Job or pod permissions. Runner replicas
coordinate session admission and per-namespace concurrency through Postgres,
so `sandboxRunner.replicas` can be scaled without multiplying the quota or
executing one session twice. Session IDs suppress duplicate execution for 24
hours across restarts and replicas; they are not authorization keys.

If a runner dies during execution, the reservation releases its concurrency
slot after the requested sandbox TTL plus a 60-second cleanup margin. The
session ID remains blocked for the replay window, so recovery favors preventing
duplicate execution over rerunning a sandbox whose result is unknown.
The chart installs a namespace-wide default-deny network policy and an admission
policy that rejects sandbox Jobs without the configured RuntimeClass,
digest-pinned image, resource ceilings, isolated-node placement and restricted
security context. When `createNamespace=false`, apply the Kubernetes Pod
Security `restricted` labels to the existing namespace before enabling the
runner.

Forwarded client IP headers are ignored by default. Set
`config.trustProxyHeaders=1` only when the ingress removes caller-supplied
forwarding headers and writes its own trusted value. The reference host's
pre-authentication request limits are per trusted transport source. Enforce
tenant budgets only after authentication in an authorization or budget layer.
