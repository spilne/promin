# Durable Sandbox Coordination Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Make sandbox duplicate suppression and namespace concurrency limits durable and replica-safe.

**Architecture:** `SandboxRunner` delegates admission and settlement to a storage-neutral coordinator. Local use gets an in-memory coordinator; the reference production host wires an atomic Postgres coordinator and migration.

**Tech Stack:** TypeScript, Bun, Drizzle/Postgres, Kubernetes Helm

**Spec:** `docs/superpowers/specs/2026-12-10-durable-sandbox-coordination-design.md`

## Global Constraints

- Replay retention defaults to 24 hours.
- Active reservations expire after the requested sandbox TTL plus a 60-second cleanup margin.
- An expired reservation releases quota but retains the session ID until replay retention expires.
- A late or incorrect lease token cannot settle a reservation.
- Production fails closed when Postgres coordination is unavailable.

## Review Focus

- Two replicas racing the same session must start only one runtime execution; Task 1 tests a shared coordinator and Task 2 tests concurrent Postgres instances.
- Two replicas admitting different sessions for a full namespace must enforce one shared ceiling; Tasks 1 and 2 cover this independently.
- A reused session ID with changed input must be a mismatch, not an exact retry; Tasks 1 and 2 assert it.
- A crashed reservation must eventually release quota without allowing that session to run again; Task 2 expires a real Postgres row and verifies both properties.
- A stale lease holder must not settle or alter a newer/terminal reservation; Tasks 1 and 2 assert fenced settlement.

---

### Task 1: Storage-neutral coordinator contract and runner integration

**Files:**
- Create: `packages/container/src/lib/sandbox-coordinator.ts`
- Modify: `packages/container/src/lib/sandbox-runner.ts`
- Modify: `packages/container/src/lib/index.ts`
- Test: `packages/container/src/lib/tests/sandbox-runner.test.ts`

**Interfaces:**
- Produces: `SandboxCoordinator.reserve(params): Promise<SandboxReservation>` and `SandboxCoordinator.settle(params): Promise<boolean>`.
- Produces: `InMemorySandboxCoordinator` for local defaults and shared in-process replica tests.
- Produces: canonical request hashing inside `SandboxRunner`; callers never provide the hash.

- [ ] **Step 1: Write failing runner tests**

Add tests proving two runners sharing one coordinator reject a duplicate, share one namespace quota, reject changed input as a mismatch, retain a completed session while releasing quota, and fence a wrong settlement token.

- [ ] **Step 2: Run the focused test and verify RED**

Run: `bun --conditions=@promin/source test packages/container/src/lib/tests/sandbox-runner.test.ts`

Expected: FAIL because `InMemorySandboxCoordinator` and coordinator injection do not exist.

- [ ] **Step 3: Implement the coordinator contract and refactor `SandboxRunner`**

Use opaque lease tokens, duration-based lease/retention inputs, a stable SHA-256 hash over explicit request fields with sorted environment entries, and typed admission errors. Preserve the existing default local behavior through `InMemorySandboxCoordinator`.

- [ ] **Step 4: Run the focused test and verify GREEN**

Run: `bun --conditions=@promin/source test packages/container/src/lib/tests/sandbox-runner.test.ts`

Expected: all sandbox runner tests pass.

- [ ] **Step 5: Commit**

Commit message: `feat(container): coordinate sandbox admission`

### Task 2: Atomic Postgres coordinator

**Files:**
- Create: `packages/zorya-host/src/sandbox-coordinator.ts`
- Create: `packages/zorya-host/src/sandbox-coordinator.test.ts`
- Modify: `packages/zorya-host/src/index.ts`
- Modify: `packages/zorya-host/src/migrate.ts`
- Modify: `packages/zorya-host/package.json`

**Interfaces:**
- Consumes: `SandboxCoordinator`, `SandboxReserveParams`, and `SandboxSettleParams` from Task 1.
- Produces: `PostgresSandboxCoordinator.ensureSchema()`, `reserve()`, and `settle()`.

- [ ] **Step 1: Write failing Postgres integration tests**

Use one real Postgres test container and two coordinator instances. Test concurrent duplicate admission, concurrent namespace quota, request mismatch, terminal settlement, expired-lease quota recovery with retained replay protection, and stale-token fencing.

- [ ] **Step 2: Run the integration test and verify RED**

Run: `bun --conditions=@promin/source test packages/zorya-host/src/sandbox-coordinator.test.ts`

Expected: FAIL because `PostgresSandboxCoordinator` does not exist.

- [ ] **Step 3: Implement the Postgres schema and transactions**

Create namespace lock and session tables plus indexes. Lock the namespace row inside each admission transaction, expire abandoned active rows, evaluate retained IDs, count active sessions, and insert atomically. Settlement updates only the matching active lease token.

- [ ] **Step 4: Run the integration test and verify GREEN**

Run: `bun --conditions=@promin/source test packages/zorya-host/src/sandbox-coordinator.test.ts`

Expected: all coordinator integration tests pass.

- [ ] **Step 5: Commit**

Commit message: `feat(zorya-host): persist sandbox coordination`

### Task 3: Production wiring and deployment contract

**Files:**
- Create: `packages/zorya-host/src/sandbox-runner-host.ts`
- Create: `packages/zorya-host/src/sandbox-runner-host.test.ts`
- Modify: `packages/zorya-host/src/sandbox-main.ts`
- Modify: `deploy/helm/zorya/templates/sandbox-runner.yaml`
- Modify: `deploy/helm/zorya/templates/migration-job.yaml`
- Modify: `deploy/helm/zorya/README.md`
- Modify: `packages/container/README.md`

**Interfaces:**
- Consumes: `PostgresSandboxCoordinator` from Task 2.
- Produces: a production runner that requires Postgres and a chart that passes `DATABASE_URL` to it.

- [ ] **Step 1: Add a failing production-wiring test**

Add a host test around an exported runner-construction helper proving it passes the shared coordinator to `SandboxRunner` and refuses absent coordination rather than falling back locally.

- [ ] **Step 2: Run the focused host tests and verify RED**

Run: `bun --conditions=@promin/source test packages/zorya-host/src/sandbox-runner-host.test.ts`

Expected: FAIL because the helper does not exist.

- [ ] **Step 3: Wire Postgres, migrations, Helm, and documentation**

Require `DATABASE_URL` in the runner process, create one Postgres coordinator, pass it to `SandboxRunner`, ensure migration creates the schema, inject the secret into the runner Deployment, and document replica-safe behavior and bounded crash recovery.

- [ ] **Step 4: Verify host tests and Helm rendering**

Run: `bun --conditions=@promin/source test packages/zorya-host/src/sandbox-runner-host.test.ts && helm lint deploy/helm/zorya --set sandboxRunner.enabled=true --set secrets.existingSecret=zorya-secrets --set config.publicBaseUrl=https://zorya.example.com --set config.oidcIssuer=https://issuer.example.com --set config.allowedDomains=example.com`

Expected: tests pass and Helm reports zero failures.

- [ ] **Step 5: Commit**

Commit message: `feat(zorya-host): enable durable sandbox replicas`

### Task 4: Integrated verification and documentation

**Files:**
- Modify only files required by failures found during verification.

**Interfaces:**
- Consumes: all earlier tasks.
- Produces: a release-ready, documented durable coordination path.

- [ ] **Step 1: Run focused package checks**

Run: `bunx nx run-many -t format-check,lint,typecheck,test --projects=@promin/container,@promin/zorya-host`

Expected: every target passes.

- [ ] **Step 2: Run full CI and release checks**

Run: `bun run ci && bun run release:check`

Expected: both commands exit zero.

- [ ] **Step 3: Run final security review and address important findings with RED-GREEN tests**

Review duplicate races, transaction isolation, expiry boundaries, stale fencing, failure behavior, and secret handling.

- [ ] **Step 4: Close the bead and push**

Close `promin-tt7s`, sync beads, rebase, and push the branch after all verification remains green.
