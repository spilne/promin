---
title: Untrusted execution isolation
description: Production isolation profiles, sandbox boundaries, and deployment requirements for running untrusted code.
---

# Untrusted execution isolation

Status: accepted architecture decision.

Promin supports two explicit profiles; they are not presented as equivalent
security boundaries.

## Profiles

`customer-host` runs filesystem, shell and Git tools on infrastructure the
customer already trusts. It is suited to repository automation where the
worker identity is allowed to access that checkout. It provides process-tree
cancellation and audit, but does not claim to contain hostile code from the
host.

`sandbox` runs untrusted code in a short-lived Kubernetes pod on a dedicated
sandbox node pool. The reference boundary is gVisor (`RuntimeClass`) plus a
hardened pod; Kata or a microVM runtime may replace gVisor when the deployment
requires a hardware-virtualized boundary. A plain container runtime is not an
accepted production sandbox.

## Sandbox boundary

The runner service, deployed separately from the API server, is the only
principal allowed to create/delete sandbox pods. The Zorya API has no pod
creation permission. Every pod has:

- a non-root UID, read-only root filesystem, dropped Linux capabilities,
  `allowPrivilegeEscalation: false`, seccomp `RuntimeDefault`, and no host
  namespaces, host paths, privileged devices or service-account token;
- CPU, memory, ephemeral-storage, PID and wall-clock limits; an active
  deadline and TTL cleanup; cancellation deletes the pod with zero grace so
  the complete process tree dies;
- a per-session writable `emptyDir` with a size limit. Durable workspace state
  is an encrypted artifact snapshot in `BlobStore`, restored only after
  authorization. The pod disappears after its TTL even when cleanup retries;
- default-deny ingress and egress. Egress is limited to cluster DNS and an
  authenticated proxy. The proxy allowlist may expose a registry mirror and
  explicitly approved package/document hosts. It blocks private, link-local,
  loopback, control-plane, Postgres, storage-RPC and cloud-metadata addresses
  before and after DNS resolution.

## Identity and secrets

Each session receives a random, short-lived, audience-bound credential for
one runner callback endpoint and one artifact prefix. It is not a worker key,
operator key, database credential or storage-RPC credential. Sandboxes cannot
reach those services at the network layer even with a stolen credential.

Secrets stay in a broker outside the sandbox. A tool requests a named
operation; the broker performs policy and approval checks and returns only the
operation result. General secrets are never injected into environment
variables, files, prompts or tool output where model-written code could print
them.

## Lifecycle and durability

The durable workflow records the requested profile, immutable image digest,
resource/network policy, session identity, artifact references and every
create/start/cancel/expire/destroy event. It never journals credential values.
A resumed thread may start a new pod and restore an authorized snapshot; pod
identity and credentials are never reused. Tool-call dispatch through the
existing queue is acceptable for batch execution. Interactive terminals use
the runner's session stream, with output copied into the durable turn journal
at bounded checkpoints.

## Required verification

Release tests must prove denial of the Zorya API (except the scoped callback),
storage RPC, Postgres, cloud metadata and another sandbox; default-deny DNS and
IP rebinding; resource and PID exhaustion; service-account/host filesystem
absence; cancellation of forked children; TTL cleanup; artifact prefix
isolation; credential expiry and replay denial. The enterprise threat-model
review owns any exception. No feature may silently fall back from `sandbox` to
`customer-host`.

## Reference implementation

`@promin/container` provides the shared `SandboxRunner`. It accepts only a
runtime declaring the sandbox boundary, digest-pinned images, bounded TTLs,
and complete resource limits. Session IDs are single-use, concurrency is
limited per namespace, and lifecycle audit excludes issued credentials.

`K8sRuntime` creates one Job, ConfigMap, and default-deny NetworkPolicy per
session. The pod uses gVisor or Kata, disables DNS and service links, mounts no
service-account token, and exposes no host namespace. The only optional egress
rule selects the session callback pod and TCP port. Storage RPC, Postgres,
cloud metadata, the control plane, and other sandboxes remain unreachable.

The Helm chart deploys the runner with its own service account and a
namespaced Role limited to Jobs, ConfigMaps, pod logs, and NetworkPolicies.
The Zorya service account receives no Kubernetes API permissions. Enable
`sandboxRunner`, provision its namespace and RuntimeClass, label isolated nodes
with `promin.dev/sandbox-node=true`, and provide a random runner shared key.
Configure the sandbox node pool's kubelet `podPidsLimit` too; Kubernetes has no
portable per-pod PID limit field.
