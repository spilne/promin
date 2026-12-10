# Durable Sandbox Coordination Design

## Intent

Allow the production sandbox runner to use multiple replicas and survive process restarts without executing the same session twice or multiplying a tenant's concurrency allowance.

## Goals

- Reserve `(namespace, sessionId)` atomically in shared storage before execution.
- Reject a reused session ID, and distinguish a different request body from an exact retry.
- Enforce the namespace concurrency ceiling across every runner replica.
- Recover quota after a crashed runner's bounded execution lease expires without rerunning that session.
- Fence late completion from a stale or invalid lease holder.
- Keep local development usable without Postgres through an in-memory implementation of the same contract.

## Non-goals

- Reattach to or adopt an already-running Kubernetes Job after the runner process dies.
- Persist and replay sandbox stdout or stderr.
- Promise exactly-once effects in external systems called by sandbox code.

## Architecture

`@promin/container` owns a storage-neutral `SandboxCoordinator` contract and an in-memory implementation. `SandboxRunner` validates and hashes a canonical request, acquires a lease from the coordinator, executes only when acquired, and settles that exact lease when execution ends.

The reference host implements `PostgresSandboxCoordinator`. A namespace lock row serializes admissions for one tenant. Session rows retain the request hash, state, opaque lease token, active deadline, and replay deadline. Admission first expires abandoned active rows, then checks the retained session ID, then counts active rows under the same namespace lock before inserting a reservation. Expiring an active row releases quota but leaves a terminal replay record, so the same session cannot run again.

The production runner requires `DATABASE_URL` and always receives the Postgres coordinator. Database errors fail closed. The migration job creates the coordinator schema before runner replicas become ready.

## Approaches considered

- **Postgres coordinator (selected):** reuses mandatory production infrastructure, supports transactions and row locks, and gives restart durability without another service.
- **Redis coordinator:** lower admission latency, but adds production infrastructure and requires an explicit persistence policy.
- **Kubernetes Leases:** avoids a database dependency but expands control-plane RBAC and pushes high-frequency coordination into Kubernetes.

## Constraints

- Replay retention defaults to 24 hours.
- A reservation's active lease is the requested sandbox TTL plus a 60-second cleanup margin.
- Terminal rows do not count against namespace concurrency.
- A lease token may settle only its own active reservation.
- Production never falls back to process-local coordination when Postgres is unavailable.

## Failure behavior

- Duplicate exact request: conflict; no execution.
- Same session ID with different request: mismatch; no execution.
- Namespace at capacity: quota error; no execution.
- Coordinator unavailable: internal error; no execution.
- Runner dies after reservation: execution may finish or be killed by Kubernetes, quota recovers after the bounded lease, and the session remains blocked until replay retention expires.
