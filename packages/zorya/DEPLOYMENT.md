# Deploying Zorya

This guide covers four shapes of deployment, from a single process to a
cluster, then the Docker image, probes and shutdown. [README.md](./README.md)
explains the architecture and the configuration fields used below.

- [Single node with SQLite](#single-node-with-sqlite)
- [Production with Postgres](#production-with-postgres)
  ([agents on several instances](#agents-on-several-instances))
- [Redis-backed parts and their limits](#redis-backed-parts-and-their-limits)
- [Docker image](#docker-image)
- [MCP servers](#mcp-servers)
- [Health and readiness probes](#health-and-readiness-probes)
- [Graceful shutdown](#graceful-shutdown)
- [Checklist](#checklist)

## Single node with SQLite

One Zorya process with every store in one SQLite file. This is what the
demo server and the Docker image run. It suits a single host, development,
and small installations.

```ts
import { Database } from "bun:sqlite";
import { createWorkflowRunner } from "@promin/workflow";
import {
  SqliteSchedulerStorage,
  SqliteWorkerRegistry,
  SqliteWorkflowAdvertisementRegistry,
  SqliteWorkflowStartQueue,
  SqliteWorkflowStorage,
} from "@promin/sqlite";
import { LocalWorkflows, QueuedWorkflows, ZoryaScheduler, ZoryaServer } from "@promin/zorya";

const db = new Database("/data/zorya.db");
db.exec("PRAGMA journal_mode = WAL");
db.exec("PRAGMA foreign_keys = ON");

const storage = SqliteWorkflowStorage.make({ db });
const workflows = new LocalWorkflows({
  storage,
  runner: createWorkflowRunner({ storage }),
  definitions, // workflows that ship with this server
  // Anything else goes to remote workers through the start queue.
  fallback: new QueuedWorkflows({
    storage,
    workflowStarts: SqliteWorkflowStartQueue.make({ db }),
    advertisements: SqliteWorkflowAdvertisementRegistry.make({ db }),
    workerRegistry: SqliteWorkerRegistry.make({ db }),
  }),
});
const scheduler = new ZoryaScheduler({
  storage: SqliteSchedulerStorage.make({ db }),
  workflows,
});

const server = new ZoryaServer({
  workflows,
  scheduler,
  apiKeys: [process.env.ZORYA_API_KEY!],
  remoteWorkers: { apiKeys: [process.env.ZORYA_WORKER_API_KEY!] },
  uiDir: "/app/packages/zorya/dist/public",
});
server.listen({ port: 4100 });
```

Notes:

- The SQLite stores create their tables on first use. There is no separate
  migration step.
- Put the database file on a persistent volume and back it up like any
  SQLite file (for example `sqlite3 zorya.db ".backup backup.db"`).
- Runs, the start queue, advertisements and the worker registry survive a
  restart. On boot, the scanners and orphan recovery pick up runs that were
  parked or in flight when the process stopped.
- Run history grows with every run. Set `retention: { maxAgeMs }` on the
  server to delete ended runs past that age (see
  [Retention](./README.md#retention)); the demo keeps one day.
- Several processes on the same host can share one SQLite file as a
  cluster with `SqliteLeaderLeaseStore`, but one process per database is
  the expected shape. Use Postgres to scale out.

## Production with Postgres

Postgres holds every store, so any number of Zorya instances can run behind
a load balancer and share the work.

### Schema and migrations

`@promin/postgres` ships one Drizzle migration set covering workflow runs,
steps, signals, signal tokens, streams, locks, the step queue, the start
queue, advertisements, the worker registry, the version registry, the
namespace registry, schedules, leader leases, and the agent stores. Apply it before the first
instance starts, and again on each upgrade:

```ts
import { migrate } from "@promin/postgres";
import { createPostgresDb } from "@spilne/perfect-postgres";

const db = createPostgresDb(process.env.DATABASE_URL!);
await migrate(db); // idempotent: safe on every boot, or as a release step
```

Running `migrate` from a one-off release job, before the new instances
roll out, keeps instances from racing to migrate. `migrationsTable` and
`migrationsSchema` let Zorya share a database with other applications.

### A Postgres host

```ts
import { createWorkflowRunner } from "@promin/workflow";
import {
  PgLeaderLeaseStore,
  PgSchedulerStorage,
  PgWakeups,
  PgWorkflowAdvertisementRegistry,
  PgWorkflowStartQueue,
  PostgresWorkerRegistry,
  PostgresWorkflowStorage,
  PostgresWorkflowVersionRegistry,
  postgresJsListen,
} from "@promin/postgres";
import { createPostgresDb } from "@spilne/perfect-postgres";
import { LocalWorkflows, QueuedWorkflows, ZoryaScheduler, ZoryaServer } from "@promin/zorya";

const db = createPostgresDb(process.env.DATABASE_URL!);
// Unique per instance: a pod name, a hostname, or a random id.
const instanceId = process.env.INSTANCE_ID ?? crypto.randomUUID();
// One LISTEN connection per instance carries wake-ups between instances.
const wakeups = new PgWakeups({
  db,
  connect: postgresJsListen({ url: process.env.DATABASE_URL! }),
});
const cluster = { instanceId, leases: new PgLeaderLeaseStore({ db }), wakeups };

const storage = await PostgresWorkflowStorage.create({ db, instanceId });
const versionRegistry = new PostgresWorkflowVersionRegistry(db);
const workerRegistry = await PostgresWorkerRegistry.create({ db, instanceId });

const workflows = new LocalWorkflows({
  storage,
  runner: createWorkflowRunner({ storage }),
  definitions,
  versionRegistry,
  cluster,
  fallback: new QueuedWorkflows({
    storage,
    workflowStarts: new PgWorkflowStartQueue({ db }),
    advertisements: new PgWorkflowAdvertisementRegistry({ db }),
    workerRegistry,
    versionRegistry,
    cluster,
  }),
});

const scheduler = new ZoryaScheduler({
  storage: new PgSchedulerStorage({ db }),
  workflows,
  instanceId,
});

const server = new ZoryaServer({
  workflows,
  scheduler,
  apiKeys: process.env.ZORYA_API_KEYS!.split(","),
  remoteWorkers: { apiKeys: process.env.ZORYA_WORKER_API_KEYS!.split(",") },
  uiDir: process.env.ZORYA_UI_DIR,
  publicBaseUrl: "https://zorya.example.com",
});
server.listen({ port: Number(process.env.PORT ?? 4100) });
process.on("SIGTERM", () => void server.stop().then(() => process.exit(0)));
```

A worker-only deployment drops `LocalWorkflows` and uses the
`QueuedWorkflows` layer on its own (`e2e/host.ts` is a complete example).
Agents, skills, fragments, roles, DAGs, secrets, memory and remote
deployments have Postgres stores too (`PostgresAgentRegistry`,
`PostgresSkillRegistry`, `PostgresFragmentRegistry`, `PostgresRoleRegistry`,
`PostgresDagRegistry`, `PostgresSecretsStorage`, `PostgresMemoryStore`,
`PostgresRemoteDeploymentRegistry`, all from `@promin/postgres/agent`); pass them
to the corresponding Zorya services. Every replica then reads the same
recipe versions, and remote-deployment expiry runs on the database clock. For registered namespaces (see the README's
Namespaces section) pass `namespaces: new PostgresNamespaceRegistry({ db })`;
every instance then sees the same namespaces and archive states.

#### Connection pool

`createPostgresDb(url)` opens a postgres.js pool with the driver's defaults:
10 connections per process, an unbounded in-process queue of statements
waiting for one, and no statement timeout. For production, build the pool
yourself so both are explicit:

```ts
import postgres from "postgres";
import { drizzle } from "drizzle-orm/postgres-js";
import type { DrizzleDb } from "@spilne/perfect-postgres";

const sql = postgres(process.env.DATABASE_URL!, {
  max: 20,
  connection: { statement_timeout: 30_000 },
});
const db = drizzle(sql) as unknown as DrizzleDb;
```

What the pool carries per Zorya instance, besides the API's own reads:

- each connected worker, idle: one presence request every 10 s (one
  statement updating two primary keys, when the worker registry and the
  advertisement registry share a `db`, as above) and one claim transaction
  per fallback poll (30 s ±20% with the control socket open and
  `cluster.wakeups` set, 5 s without it, 1 s while the socket is down);
- each run a worker drives: its storage calls over `/rpc/storage`, a claim
  heartbeat and a run-lock heartbeat every 10 s;
- the leader's maintenance sweep, the sleep and signal scanners and the
  scheduler, a few statements each per second.

Start at 10–20 connections per instance and raise `max` when the
`/metrics` request latency grows while Postgres itself is idle (the
queue, not the database, is the bottleneck); keep instances × `max` under
the server's `max_connections`, or put PgBouncer in transaction mode in
between. The statement timeout bounds a stuck statement instead of
letting it hold a connection, and a lock, forever. `e2e/host.ts` reads
both from `PG_POOL_MAX` and `PG_STATEMENT_TIMEOUT_MS`.

### Leases and clustering

With `cluster` set, the instances elect one leader per background loop
(sleep scanner, signal scanner, orphan recovery, queued maintenance or run
retention) through `wf_leader_leases`. Lease expiry is computed on the
database clock, so instance clock skew does not matter. A lease is held for about
three loop intervals (at least 5 s); when its holder dies, a peer takes
over within that window. Retention sweeps hourly by default, so its lease
can take up to three hours to move after its holder dies (a clean `stop()`
releases it at once); a missed sweep only delays deletion. The leader's `retention` settings apply, so give
every instance the same ones.

The scheduler elects its own leader through `PgSchedulerStorage`. Give each
instance a distinct `instanceId` there too.

Some windows are constructor settings of each instance, not stored in
the database, and every instance applies its own: `PgWorkflowStartQueue`'s
`reclaimAfterMs` (when a claim without a heartbeat is stale, and the claim
heartbeat workers are told to keep under), `PgWorkflowAdvertisementRegistry`'s
`ttlMs` and `knownRetentionMs`, and `QueuedWorkflows`' `maintenance`
settings (`workerTimeoutMs`, `orphanGraceMs`, `unservedAfterMs`). Give
every instance the same values: with a shorter `reclaimAfterMs` on one
instance, it re-queues claims another instance's workers keep alive at the
longer cadence, and with different advertisement TTLs the instances
disagree about which workers are live.

Everything else is already safe to run on every instance at once: run
writes are fenced by the run lock, start claims by claim tokens, schedule
ticks by the scheduler lease, and webhook deliveries are deduplicated in
the shared workflow storage.

A clustered layer refuses in-memory stores at construction
(`ZoryaClusterConfigError`), including the server's worker registry,
version registry, scheduler storage and namespace registry, and every
agent-side store the server is given (registries, memory, approvals,
instances, budget ledger, the turn gate's lease store, secrets, remote
deployments, knowledge bases, evals, the workflow builder, channel state).
That catches a store you forgot to share. It cannot see inside your
`resolve` callback: pass the same shared `memory` and `approvals` to
`resolveLocalAgent` that you pass to `ZoryaAgents`.

### Multiple instances behind a load balancer

- Every instance serves the full API and the dashboard. Any instance can
  take any request that only touches storage: run reads and actions,
  triggers, signals, SSE run events and stream reads (they poll the shared
  storage), schedules, agent CRUD, and the worker HTTP protocol (start
  claims, advertisements, `/rpc/*`).
- **Use sticky routing for the worker WebSocket and what rides on it.** A
  worker's `/ws/worker` socket lives on the one instance it connected to.
  Two features go through that socket and are answered only by that
  instance:
  - `POST /api/runs/:id/query` (workflow query handlers): asks the workers
    connected to the instance that received the request;
  - `GET /api/runs/:id/agent-stream` (live agent token streams), for
    runs that did not negotiate the durable event stream: relays frames
    from workers connected to that instance. Agent tasks started with
    `runAgentTask` persist their events, and any instance serves them.

  With several instances, route a worker's socket and the dashboard
  clients that query its runs to the same instance (for example, hash on a
  worker or tenant header, or run a dedicated instance for interactive
  agent streaming), or accept that these two features answer only for
  workers on the same instance. Everything else is unaffected.

- **Worker wake-ups cross instances through `cluster.wakeups`.** When an
  instance queues a start (a trigger, a schedule tick, a sleep or signal
  wake-up, a recovery sweep, a resume), it sends "work available" over
  `/ws/worker` to the workers connected to _that_ instance that have room.
  With `cluster.wakeups` (a `PgWakeups`, as above), a start none of them
  can take right away (none connected, all busy, none hosting the
  workflow) is announced to the other instances at once, and a start still
  unclaimed at its follow-up (250 ms) is announced then; each other
  instance wakes its own workers with room, without following up again.
  Without `cluster.wakeups`, a worker connected elsewhere finds the start
  at its next fallback poll (default 5 s ±20%). Either way the poll stays
  the fallback for a lost message. Since wake-ups then reach every worker,
  an instance with `cluster.wakeups` (or a single instance) tells each
  claiming worker to poll every 30 s while its socket is open
  (`remoteWorkers.wakeups.idlePollMs`); a cluster without it leaves them at
  5 s. A lost message then waits up to 30 s; to tighten it, lower
  `idlePollMs`, or set `pollWorkflowStarts.intervalMs` on the workers,
  which overrides the server's cadence (each poll is one short
  claim transaction: a lookup of the call's claim id, then a
  `SKIP LOCKED` select of claimable starts; stale claims are swept at most
  every few seconds per instance, not per poll). The follow-up wake-up of
  an unclaimed start only knows about claims made on its own instance, so
  in a cluster it may wake workers once more for a start claimed elsewhere
  (a wasted claim, never a lost start). A worker whose `/ws/worker` upgrade fails
  (a proxy without WebSocket support, a key mismatch) reports it once and
  polls every second until the socket opens. `remoteWorkers.wakeups: false`
  turns the messages off; workers then poll at the 5 s
  socket-open default, so lower `pollWorkflowStarts.intervalMs` (to 1 s,
  say) when you disable them. Only workers that claim starts are woken: a
  socket opened for queries or agent streams, or a worker with
  `pollWorkflowStarts: false`, identifies as not claiming and gets no
  "work available" messages.

- Agents: see [Agents on several instances](#agents-on-several-instances).
- Configure the load balancer to send SSE through unbuffered, with an idle
  timeout above the stream heartbeat, and to allow WebSocket upgrades on
  `/ws/worker`.
- Health-check every instance with `/api/ready` and take it out of the
  pool on 503 (see [probes](#health-and-readiness-probes)).

### Autoscaling workers

Worker-driven runs wait in the start queue until a worker that serves
their workflow and version claims them, so the worker fleet can scale on
queue depth, down to zero.

- **Scale to zero.** A trigger, schedule tick or resume of a workflow is
  accepted while no worker of it is online, as long as the workflow is
  known: a worker advertised it within the last 7 days
  (`knownRetentionMs` on the advertisement registry), or the version
  registry has a version of it. The run is created and queued under the
  promoted version, else the newest known version, and the first worker
  that serves that version to start drains the queue. Measured: 20 queued
  runs drained 0.7 s after a worker started (worker boot about 130 ms).
  A name no worker ever advertised still answers 404
  `workflow_not_found`. While live workers exist they choose the version,
  so a version only a stopped worker served is not picked over them.
- **Read the queue.** `GET /api/metrics/starts` (operator key, `usage:read`)
  returns, per workflow and version, `pending` (waiting, claimable now or
  backing off), `claimed`, `parked` and `oldestPendingAgeMs`. Ages are
  measured on the queue's clock (the database's with Postgres), so every
  instance reports the same. With `metrics: { prometheus: true }`, `/metrics`
  carries the same values as gauges labelled `promin_workflow_name` and
  `promin_workflow_version`: `promin_workflow_starts_pending`,
  `promin_workflow_starts_claimed`, `promin_workflow_starts_parked` and
  `promin_workflow_starts_oldest_pending_age_seconds`.
- **Scale on age and backlog per slot.** Scale up when the oldest pending
  start waits longer than your latency target, and size the fleet to
  `ceil((pending + claimed) / concurrency)`, where `concurrency` is the
  worker's `concurrency` (default 10). Scale to zero when `pending` and
  `claimed` stay at 0. A KEDA example on the Prometheus gauges:

  ```yaml
  apiVersion: keda.sh/v1alpha1
  kind: ScaledObject
  metadata: { name: greet-workers }
  spec:
    scaleTargetRef: { name: greet-workers }
    minReplicaCount: 0
    maxReplicaCount: 20
    cooldownPeriod: 300
    triggers:
      - type: prometheus
        metadata:
          serverAddress: http://prometheus:9090
          # Backlog per worker slot (concurrency 10).
          query: sum(promin_workflow_starts_pending{promin_workflow_name="greet"}
            + promin_workflow_starts_claimed{promin_workflow_name="greet"}) / 10
          threshold: "1"
      - type: prometheus
        metadata:
          serverAddress: http://prometheus:9090
          query: max(promin_workflow_starts_oldest_pending_age_seconds{promin_workflow_name="greet"})
          threshold: "30"
  ```

- **What waits looks like.** A run queued while no live worker serves its
  version shows "no live worker serves greet version 2" on its detail
  page, and after 10 minutes (`maintenance.unservedAfterMs`) the
  maintenance sweep reports it once through `onError`. Both clear when a
  serving worker starts. Scale-to-zero with a long idle period trips this
  report by design; raise `unservedAfterMs` if that is the normal state.
- **`acceptAny`** on `QueuedWorkflows` accepts any workflow name, known or
  not. Its runs are queued under the requested version, or under none
  when no version is known; a versionless start can be claimed by any
  worker of the name. Prefer the known-workflow admission above.

### Agents on several instances

Any instance can take any agent request: a thread's turns may alternate
between instances, an approval requested through one can be decided
through another, and a running turn can be cancelled through any of them.
What makes that hold:

```ts
import {
  PostgresAgentInstanceRegistry,
  PostgresAgentRegistry,
  PostgresLeaseStore,
  PostgresMemoryStore,
  PostgresPendingApprovalStore,
  PostgresUsageLedger,
} from "@promin/postgres/agent";
import { AgentTurnGate, resolveLocalAgent } from "@promin/agent";

const memory = new PostgresMemoryStore({ db });
const approvals = new PostgresPendingApprovalStore({ db });
const agents = new ZoryaAgents({
  registry: new PostgresAgentRegistry({ db }),
  memory,
  approvals,
  instances: new PostgresAgentInstanceRegistry({ db }),
  budgets: { ledger: new PostgresUsageLedger({ db }) },
  turnGate: new AgentTurnGate({ leaseStore: new PostgresLeaseStore({ db }) }),
  workerId: instanceId, // names this instance in 409 turn_in_progress
  resolve: (recipe) => resolveLocalAgent(recipe, { runner, memory, approvals, llm, tools }),
});
```

- **One turn per thread.** The turn gate's lease lives in Postgres and
  expires on the database clock, so instance clocks never decide who owns
  a thread. A second turn on a busy thread answers 409 `turn_in_progress`
  from whichever instance receives it. The holder renews its lease every
  third of the TTL; a turn that loses it (the instance was paused or cut
  off from the database for most of a TTL) is cancelled and writes nothing
  more, and the memory store refuses a transcript write carrying a lease
  epoch older than one it has already seen.
- **A dead instance's agent work is settled by a peer.** `AgentTurnRecovery`
  (on by default, one leader at a time) finds thread turns whose driver is
  gone and carries each on under the same run, from its journal. Scheduled
  agent ticks are redelivered through the shared `ZoryaScheduler`, with or
  without a thread, using the same run id; later ticks are not held behind
  the interrupted one. A deleted, recreated, or semantically repurposed
  schedule cannot adopt the old tick because recovery checks its incarnation
  and original execution target, then cancels the old run. It can
  start once the dead instance's run lock and thread lease have run out:
  with the defaults that is up to about 5 minutes after the crash, during
  which the thread answers 409. To recover faster, shorten both, for
  example `createWorkflowRunner({ storage, lock: { durationMs: 30_000,
heartbeatIntervalMs: 10_000 } })` and `new AgentTurnGate({ leaseStore,
defaultTtlMs: 30_000 })`. Gateway one-shot `invoke` / `stream` runs are
  failed with `AgentRunInterruptedError`, not resumed: their caller is gone
  and their allowed-tools/approval policy is not stored. Sub-agent, DAG-node
  and unstamped runs are left to their owning recovery path.
- **Cancel reaches any instance.** An instance that is not running the
  turn cancels its run in the shared storage; the instance running it
  notices within `streaming.cancelWatchMs` (2 s) and stops the model call
  and tools.
- **Live streams reattach through any instance.** Cluster mode persists
  numbered turn frames in the shared workflow stream store by default.
  `GET .../stream`, same-`turnKey` POSTs and approval resumes therefore
  keep the same turn id and sequence through round-robin routing or a
  replica restart. Recovery emits `event: reset` before replacement text
  when the dead process had persisted part of an unfinished model call.
  Writes are batched by `streaming.persist.flushMs` (250 ms) or
  `flushBytes` (4 KiB), so steady streaming produces at most four batched
  inserts/s per active turn (about 400/s at 100 concurrent turns), plus an
  immediate checkpoint for the first delta of each model step. That
  checkpoint makes an acknowledged partial resettable after a crash.
  Reattached readers make one indexed range read per poll. Deltas are
  capped by `maxBytes` (4 MiB by default), with terminal frames retained.
  Set `streaming.persist: false` to remove those writes; in that mode route
  `/api/agents/*/threads/*/stream` by thread id or accept 404 on another
  instance. A single-instance server can set `persist: true` for
  restart-safe reattach.
- **API keys rotate together.** A model served by several API keys through
  `rotatingLLM` keeps each key's 429 cooldown in its `capacityStore`. Give
  it `PostgresCapacityStore` (`@promin/postgres`) or `RedisCapacityStore`
  (`@promin/redis/agent`) with one `pool` per model, so a key one instance
  got a 429 on is skipped by every instance until the cooldown, computed on
  the database clock, ends. List the keys in the same order everywhere (or
  pass `slotId`). The demo server does this for `ANTHROPIC_API_KEYS` /
  `OPENAI_API_KEYS` when `ZORYA_PG_URL` is set. The model is built inside
  your `resolve` callback, so the cluster check cannot see an in-memory
  capacity store there.
- **Folder scans.** With `scan` set on `ZoryaAgents`, `ZoryaSkills` or
  `ZoryaFragments`, every instance scans once at start; afterwards one
  leader at a time reconciles the folder into the shared registry, so
  instances that briefly see different files (a rolling deploy with recipes
  in the image, a network filesystem catching up) do not take turns
  promoting their own view.

#### Shared files

Agents that read and write files (`createFilesystemTools`,
`createShellTool`, `writeTool`) see only their own instance's disk unless
every instance mounts the same directory at the same path. With one
shared volume (NFS, EFS, CephFS; `ReadWriteMany` in Kubernetes) a file
written through one instance is there for a turn that continues on
another, which is also what makes a recovered turn safe: replay skips the
tool calls the turn already journaled, so their files must still exist.

What the shared directory does and does not give you:

- `writeFile` and `writeTool` write a temporary file beside the target and
  rename it into place, so another instance never reads a half-written
  file. Publish files you copy into scanned folders the same way.
- Nothing serializes two threads that edit the same file. `writeFile`
  takes an `expectedSha256` (from `readFile({ withSha256: true })`) and
  answers `CONFLICT:` when the file changed in between; use it, or give
  each thread its own subdirectory.
- Change notifications do not cross hosts on network filesystems. The scan
  loops poll; `createFileToolRegistry` and `createFileModelCatalog` poll
  as well as watch (`pollIntervalMs`, 5 s). A change is applied once two
  consecutive reads agree, and `sync` removes an entry only after it has
  been missing from three complete scans.
- Give the shell tool an explicit `cwd` on the shared volume and keep
  `TMPDIR` and `HOME` on local disk: a command's scratch files are not
  expected on the next instance. A cancelled or aborted turn kills its
  command's whole process group.
- A stdio MCP server runs once per instance (and tenant); keep such
  servers stateless or run them as one shared HTTP server.
- Keep SQLite database files off a network filesystem. SQLite stores are
  for processes on one host (they share the file through the host's
  kernel); across hosts use Postgres.

`packages/zorya/e2e/agent-replicas.e2e.ts` runs all of this with real
processes: two replicas on one Postgres and one directory, requests
alternating between them, and one replica killed mid-turn.

## Redis-backed parts and their limits

`@promin/redis` provides `RedisWorkflowStorage`, `RedisStepQueue`,
`RedisSchedulerStorage` and `RedisLeaderLeaseStore` (all Redis Cluster
safe). That is enough for:

- `LocalWorkflows` on `RedisWorkflowStorage`, with in-process workflow code;
- `ZoryaScheduler` on `RedisSchedulerStorage`;
- leader election for the scanners and recovery on `RedisLeaderLeaseStore`.

The limits today:

- **There is no Redis start queue, advertisement registry, worker registry
  or version registry.** Worker-driven runs (`QueuedWorkflows`) need a
  `WorkflowStartQueue` and an advertisement registry, so with Redis storage
  they would have to use the in-memory ones: lost on restart and not shared
  between instances, which a clustered layer refuses. Keep worker-driven
  workflows on Postgres (or SQLite on one host).
- **Clustering needs a shared worker registry.** The server's worker
  registry defaults to an in-memory one, which a cluster refuses. A
  clustered Redis deployment has to pass a shared registry
  (`remoteWorkers.workerRegistry`, for example `PostgresWorkerRegistry`);
  otherwise run it as a single instance.
- Leave `versionRegistry` unset on a clustered Redis deployment, or point
  it at Postgres: the in-memory version registry is refused too.
- The per-instance worker WebSocket limits above (query handlers and agent
  streams) apply with any backend.

## Docker image

For production, use `packages/zorya-host/Dockerfile` and
`deploy/helm/zorya`. The reference host is a fixed Postgres assembly (no demo
seeds or source discovery) with OIDC/RBAC, tamper-evident audit, scoped worker
credentials, blob storage, namespaces, OTLP/Prometheus observability and
Postgres-backed request limits. Its Helm pre-upgrade job applies the workflow
and security migration streams before the rolling deployment. See the
[chart guide](../../deploy/helm/zorya/README.md) for secrets, upgrades and
rollback.

The image published by the release workflow is keyless-signed and has an
attached SPDX SBOM. Pin its digest in regulated environments.

### Demo image

`packages/zorya/Dockerfile` builds the demo server into a production
image:

```bash
docker build -f packages/zorya/Dockerfile -t zorya:latest .   # from the repo root
docker run --rm -p 4100:4100 -v zorya-data:/data --stop-timeout 30 \
  -e ZORYA_API_KEY="$(openssl rand -hex 32)" \
  -e ZORYA_WORKER_API_KEY="$(openssl rand -hex 32)" \
  zorya:latest
```

How it is built (multi-stage):

1. **build** installs the whole monorepo, builds the dashboard
   (`dist/public`) and writes manifests for the runtime workspaces
   (`scripts/image-manifest.ts`);
2. **deps** installs only the runtime dependencies of the workspaces the
   server loads (`workflow`, `workflow-remote`, `agent`, `evals`, `sqlite`,
   `postgres`, `zorya`), at the versions pinned in `bun.lock`;
3. **sources** copies those workspaces' sources without tests, plus the
   Postgres migrations and `packages/zorya/examples`;
4. **runtime** combines them on a clean `oven/bun` Alpine image.

The server runs from source under Bun (`--conditions=@promin/source`)
rather than as one bundle, because the demo imports its workflows, agents
and tools from `examples/` at boot, and those files must share module
instances with the server.

| Setting     | Value                                                    |
| ----------- | -------------------------------------------------------- |
| Port        | `4100` (`PORT`)                                          |
| Volume      | `/data` (the SQLite database, `ZORYA_DB=/data/zorya.db`) |
| User        | `bun` (non-root). Only `/data` is writable.              |
| Healthcheck | `GET /api/ready` every 15 s                              |
| Stop signal | `SIGTERM` (graceful, see below)                          |

Environment variables are listed in
[README.md](./README.md#demo-server-environment). `ZORYA_API_KEY` and
`ZORYA_WORKER_API_KEY` are required; the container exits at start without
them, unless `ZORYA_INSECURE=1`.

The image runs the demo host (`examples/demo.ts`) on SQLite. It is not the
reference production image.

## Shared tool packs

A tool pack is a map of tools the host builds once and shares with every
agent. Put it in the `tools` map `agents.resolve` passes to
`resolveLocalAgent`, which each recipe's `tools` list narrows, and in the
catalog's `inProcess` map so the agent editor lists the tools:

```ts
import { createDataTools, createDataWorkspace } from "@promin/data-agent-tools";

const dataTools = createDataTools({
  workspace: createDataWorkspace({
    dataRoot: "/data/datasets",
    outputRoot: "/data/exports",
    datasets: [{ kind: "file", name: "events", path: "events.parquet" }],
  }),
});

const agents = new ZoryaAgents({
  // ...
  toolCatalog: new DefaultAgentToolCatalog({ inProcess: { ...dataTools } }),
  resolve: (recipe) => resolveLocalAgent(recipe, { runner, memory, llm, tools: { ...dataTools } }),
});
```

The demo registers the data-analysis pack (`list_datasets`,
`describe_dataset`, `query_dataset`, `data_quality_check`,
`diff_datasets`) over a generated `demo_sales` frame on the in-memory
engine, so the image carries no native DuckDB module. A host that installs
`@promin/duckdb` keeps the default engine and also gets `sql_query`, files
read in place and DuckDB-table datasets. With several instances, keep
`dataRoot` on a [shared volume](#shared-files) and pass the workspace a
durable `DerivedDatasetStore`: a turn that resumes on another instance
rebuilds the result handles it already returned from their recorded
recipes.

## MCP servers

Agents reach MCP servers only through the operator's allowlist
(`ZoryaMcpServers`, see [README](./README.md#agent-mcp-servers)). A stdio
server is a process this host spawns, so its command, args, env and cwd are
defined here and nowhere else; a recipe attaches it by name. The demo host
and the image read the allowlist from the JSON file named by
`ZORYA_MCP_SERVERS_FILE`, validated with `parseMcpServersConfig` (unknown
fields fail the boot):

```json
[
  {
    "name": "github",
    "description": "GitHub issues and PRs",
    "transport": "stdio",
    "command": "/usr/local/bin/github-mcp-server",
    "args": ["stdio", "--read-only"],
    "env": { "GITHUB_HOST": "github.com" },
    "credentialRef": "GITHUB_TOKEN",
    "credentialEnv": "GITHUB_PERSONAL_ACCESS_TOKEN",
    "tools": ["search_issues", "get_issue"],
    "timeoutMs": 30000,
    "maxConcurrentCalls": 4
  },
  {
    "name": "docs",
    "transport": "http",
    "url": "http://docs-mcp.platform.svc:8080/mcp",
    "allowPrivateNetwork": true,
    "requireApproval": false,
    "idempotent": true
  }
]
```

| Field                 | Default  | Meaning                                                                                                                    |
| --------------------- | -------- | -------------------------------------------------------------------------------------------------------------------------- |
| `name`                | required | `[A-Za-z0-9_-]{1,48}`, unique. Recipes attach the server by it; its tools are named `<name>__<tool>`.                      |
| `transport`           | required | `stdio` (`command`, `args`, `env`, `cwd`) or `http` (`url`, `headers`, Streamable HTTP).                                   |
| `credentialRef`       | none     | Secrets-vault key, resolved per call scope (resource → namespace → global), so tenants can bring their own token.          |
| `credentialEnv`       | none     | stdio: the environment variable that receives the credential. http servers get `Authorization: Bearer <credential>`.       |
| `requireApproval`     | `true`   | `false` lets calls run without a human approval. Recipes cannot change it.                                                 |
| `idempotent`          | `false`  | `true` lets the engine re-run a call whose outcome a crash left unknown.                                                   |
| `tools`               | all      | Expose only these MCP tool names. Recipes can narrow further, never widen.                                                 |
| `timeoutMs`           | 60000    | Per-call limit; the call is cancelled on the server when it expires or the turn is cancelled.                              |
| `maxConcurrentCalls`  | 4        | Calls one client runs at once; more wait.                                                                                  |
| `maxTools`            | 128      | Most tools exposed from the server; the rest are skipped and reported in the catalog.                                      |
| `allowPrivateNetwork` | `false`  | http: allow a private, loopback or link-local address (an in-cluster server). Otherwise only public addresses, pinned DNS. |

A stdio process inherits only the MCP SDK's safe environment (`PATH`, `HOME`,
`USER`, …) plus `env` and the credential, never the server's own secrets
such as `ZORYA_API_KEY`. It runs in its own process group, which is killed
when its client closes, and its stderr goes to the server log prefixed with
`[mcp:<name>]`. Install the server binaries in the image (or use an http
server next to Zorya), and keep the file read-only. An http server's
credential is sent only to its own `url` (redirects are not followed);
responses are capped at 8 MB.

Credentials belong to allowlisted servers only. Recipes may name their own
Streamable HTTP endpoints only when `ZORYA_MCP_RECIPE_HTTP=1`
(`recipeHttpServers: true`); those never receive a credential, always ask for
approval, expose at most 32 tools and reach public addresses only (the
`outboundPolicy` can narrow it to an `allowedHosts` list).

Each instance keeps its own pool of MCP clients (at most `maxClients`, default
64, idle ones closed first), one per server config, tenant namespace and
credential. Clients are replaced when their process exits or their
connection breaks, and closed on shutdown. A stdio server therefore runs once
per instance per tenant that uses it; size the host accordingly. The catalog
reports a server it can't list by name and a fixed reason; the detail
(commands, hosts, server output) is only logged.

## Health and readiness probes

| Probe             | Answers                                                                                                                                                                                                                                                                                                                                        | Use for                                   |
| ----------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ----------------------------------------- |
| `GET /api/health` | `200 { ok: true }` while the process serves HTTP. Touches nothing.                                                                                                                                                                                                                                                                             | Liveness                                  |
| `GET /api/ready`  | `200` when a storage read succeeds within `readinessTimeoutMs` and every background service has started; else `503` with `{ ready, storage, services }`. Once shutdown begins the listener refuses new connections, so a probe on a fresh connection fails to connect; one on an open keep-alive connection gets `503 { reason: "stopping" }`. | Readiness and load-balancer health checks |

Both are public (no key). A service whose `start()` failed is retried with
backoff, and its state (`pending`, `starting`, `retrying`, `started`,
`stopped`, attempts, last error) is reported in `services`, so a deploy
that boots against a database that is down stays not-ready instead of
serving without its background loops.

Kubernetes:

```yaml
spec:
  terminationGracePeriodSeconds: 30 # longer than shutdownTimeoutMs
  containers:
    - name: zorya
      livenessProbe:
        httpGet: { path: /api/health, port: 4100 }
        periodSeconds: 10
      readinessProbe:
        httpGet: { path: /api/ready, port: 4100 }
        periodSeconds: 5
        failureThreshold: 2
```

## Graceful shutdown

`server.stop()` (the demo and the image call it on `SIGTERM` and `SIGINT`):

1. stops accepting connections; requests that still arrive on open
   keep-alive connections get `503 shutting_down` (the probes answer,
   `/api/ready` with 503);
2. closes worker WebSockets and open SSE streams, so clients reconnect to
   another instance;
3. waits up to `shutdownTimeoutMs` (default 10 s) for in-flight requests;
4. stops the background services, which release their run locks and
   leader leases, so peers take over at once instead of after a lease
   expiry;
5. closes the remaining connections.

Set the orchestrator's grace period above `shutdownTimeoutMs` plus a few
seconds. A second signal to the demo exits at once.

Runs survive any shutdown, graceful or not: a run that was in flight is
picked up by orphan recovery (after `orphanGraceMs`) on a surviving
instance, or on this one after it restarts. Agent thread turns are
recovered the same way by `AgentTurnRecovery` (see
[Agents on several instances](#agents-on-several-instances)). Workers stopped with
`worker.stop({ timeoutMs })` first stop claiming, mark themselves draining and
withdraw advertisements. The timeout is one deadline for the whole operation,
not one timeout per phase. At it, unfinished runs release their fenced run
locks and starts immediately so peers do not wait for lease expiry. Set the
worker pod's `terminationGracePeriodSeconds` above that timeout plus a few
seconds. A non-idempotent external side effect already executing when the
deadline arrives can still complete even though its workflow checkpoint is
fenced out; choose a timeout above the longest such activity or make it
idempotent.

## Checklist

- Distinct, high-entropy operator and worker keys (`openssl rand -hex 32`).
  Rotate by listing old and new keys together, then dropping the old one.
- TLS in front of Zorya. Keys are bearer tokens.
- `PROMIN_SECRETS_PASSPHRASE` set when the secrets vault is in use.
- Postgres migrated before rollout; one `instanceId` per instance.
- `cluster` set on every workflows layer when there is more than one
  instance; sticky routing for `/ws/worker` if you use query handlers or
  agent streams.
- Agents on several instances: every agent store on Postgres, `turnGate`
  over `PostgresLeaseStore`, the same `memory` and `approvals` passed to
  `resolveLocalAgent`, run-lock and lease TTLs chosen for how fast a dead
  instance's turns must be taken over, and one shared directory mounted at
  the same path if agents use file or shell tools. Keep the default durable
  turn streams, or explicitly configure thread-id routing before setting
  `streaming.persist: false`.
- `retention` set to how long ended runs must stay visible, so run history
  stays bounded.
- Readiness probe on `/api/ready`; grace period above `shutdownTimeoutMs`.
- MCP allowlist reviewed: only servers you trust to run on the host, approval
  left on for servers whose tools change things, `ZORYA_MCP_RECIPE_HTTP`
  left unset unless tenants need their own endpoints.
