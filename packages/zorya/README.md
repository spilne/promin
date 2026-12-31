# @promin/zorya

Zorya is a self-hostable workflow platform for promin. It is one Bun HTTP
server that:

- stores and drives durable workflow runs (`@promin/workflow`): it starts
  them, wakes them when a sleep is due or a signal arrives, and recovers
  them when the process driving them dies;
- schedules runs (cron, rrule, intervals);
- serves the agent gateway (`@promin/agent`): recipes, threads, streaming
  turns, memory, skills, fragments, roles and DAGs;
- serves a dashboard (Preact) for runs, schedules, workers, agents and
  deployments;
- lets remote workers (`@promin/zorya-client`) host workflow code and
  drive runs against Zorya's storage.

Zorya is a library: you build a `ZoryaServer` from the services you want
and the stores you choose (in-memory, SQLite, Postgres, Redis). The demo
server in `examples/demo.ts` is one such host. The Docker image runs it.

For running it in production, see [DEPLOYMENT.md](./DEPLOYMENT.md).

## Contents

- [Quick start](#quick-start)
- [Architecture](#architecture)
- [Auth planes and keys](#auth-planes-and-keys)
- [Framework adapters and OpenAPI](#framework-adapters-and-openapi)
- [Configuration reference](#configuration-reference)
- [Observability](#observability)
- [HTTP API overview](#http-api-overview)
- [Writing and running a worker](#writing-and-running-a-worker)
- [Source layout](#source-layout)

## Quick start

From the repository root:

```bash
bun install
bun run build:ui        # dashboard assets → packages/zorya/dist/public
ZORYA_INSECURE=1 bun run demo:server   # http://localhost:4100
bun run demo:worker    # optional: a remote worker (reads ZORYA_URL, ZORYA_WORKER_API_KEY)
```

`bun run demo` starts both. `ZORYA_INSECURE=1` runs without keys, for
local development only. Set `ZORYA_API_KEY` and `ZORYA_WORKER_API_KEY`
instead to run with auth (see [Auth planes](#auth-planes-and-keys)).

For local development, `bun run demo` and `ZORYA_INSECURE=1 bun run zorya`
(server only) rebuild the dashboard on UI edits and stop the previous
processes before restarting on server edits. Pass `--no-watch` to disable
both watchers. Ctrl-C shuts down the launcher and its children.

Only one demo can own a file-backed database. Startup logs show the PID
and database path. To run a second instance, choose both a different
port and a different database, for example
`PORT=4200 ZORYA_DB=./target/second.db bun run demo`. The adjacent
`.demo-lease.sqlite` file can remain after exit. SQLite releases the lock
when the process ends. Leave the file in place while the demo is running.

Workspace packages resolve to their sources through the `@promin/source`
export condition, so scripts that import them run with
`bun --conditions=@promin/source …`. The root `package.json` scripts do
this for you.

A minimal host of your own:

```ts
import { workflow } from "@promin/workflow";
import { LocalWorkflows, zorya } from "@promin/zorya";
import { createSqliteZoryaStack } from "@promin/zorya/sqlite";

const hello = workflow<{ name: string }>({ name: "hello" })
  .step("greet", ({ input }) => `hello ${input.name}`)
  .build();

// Every store on one SQLite file (needs `@promin/sqlite` installed).
const stack = createSqliteZoryaStack({ path: "./data/zorya.db" });
const workflows = new LocalWorkflows({
  storage: stack.storage,
  runner: stack.runner,
  definitions: { hello },
});

const server = zorya().workflows(workflows).apiKeys([process.env.ZORYA_API_KEY!]).build();
server.listen({ port: 4100 });
await server.ready();
process.on("SIGTERM", () => void server.stop().then(() => process.exit(0)));
```

`zorya()` starts the same builder as `ZoryaServer.builder()`. Server setters
update that builder in place. Use `base.fork()` before changing a preset.
Each fork has independent settings and shares the services already attached
to the base, including storage and runners.

## Architecture

### Workflow services: local and worker-driven

`ZoryaServer` wraps a `ZoryaWorkflows` service, which decides where a run
executes. There are two kinds, and they can be chained (`fallback`): a
trigger goes to the first layer that knows the workflow name.

| Layer             | Who runs the code                                                                                                                                                                   | Use it when                                                                              |
| ----------------- | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `LocalWorkflows`  | The Zorya process itself, with an in-process `WorkflowRunner` and the `definitions` you pass.                                                                                       | The workflow code ships with the server (the demo's `examples/workflows`).               |
| `QueuedWorkflows` | Remote workers (`ZoryaWorker` from `@promin/zorya-client`). Zorya only queues starts; the worker drives the whole run with the engine, against Zorya's storage over `/rpc/storage`. | Workflow code lives in other services, is deployed separately, or needs its own scaling. |

The demo uses `LocalWorkflows` for its bundled workflows and a
`QueuedWorkflows` fallback for anything a remote worker advertises.

### Routing individual steps

Let Zorya drive the graph and share one step queue with its worker RPC endpoint.
Use the same durable queue and workflow storage across server replicas.

```ts
const server = ZoryaServer.builder()
  .routedWorkflows({
    storage,
    definitions: { transcode },
    remoteSteps: ["render"],
    queueOptions: { stepWaitTimeoutMs: 3_600_000 },
  })
  .remoteWorkers({
    stepQueue,
    credentials: [{ key: workerKey, workerId: "encoder", capabilities: ["steps", "registry"] }],
  })
  .apiKeys([operatorKey])
  .build();
```

Run a Promin worker with the matching worker ID, capabilities and registered step handlers.
Connect its `RemoteStepQueue` to `/rpc/worker` with a bearer worker key.
All other graph steps stay in the host process. Queue tasks can survive a stopped
host, so make handlers idempotent. Configure orphan recovery for restart.
Routed runners release the lock on shutdown even if a local handler ignores
cancellation. That handler can still perform external side effects. Set
`runnerOptions.lock.detachOnLockLoss` to `false` to wait for those handlers instead.
The step queue is one trust domain. Namespace-limited credentials cannot access
it. Use a dedicated queue and server for isolated tenants. Unscoped legacy
worker keys have full worker access. To expose only the queue to an existing
coordinator, use `.remoteWorkers({ stepQueue, credentials })` with your existing
workflow service.

### The start queue (worker-driven runs)

`QueuedWorkflows` never runs workflow code. For each run it:

1. creates the run row in storage, then enqueues a start record in its
   `WorkflowStartQueue` for that workflow name and version;
2. a worker that advertised the workflow (`/api/advertisements`) claims the
   start (`/api/worker-protocol/claim-starts`), heartbeats the claim while
   it drives the run, and completes the claim when the run ended or
   suspended (`complete-start`), or releases it to be claimed again
   (`release-start`);
3. a claim whose heartbeats stop is reclaimable after `reclaimAfterMs`, so
   a worker that dies mid-run never strands it.

Workers only claim versions they host, so a rolling deploy runs old runs on
old code. Every run write is fenced by the run lock, so a worker that lost
its claim cannot overwrite the run.

A claim takes starts in this order:

- **Continuations first.** Wake-ups of runs already in flight (a due
  sleep, a delivered signal, a finished child) come before new triggers,
  so a backlog of new runs does not stall the runs it has already started.
- **Round-robin across namespaces** within each kind and workflow: the
  oldest start of every namespace, then the second of every namespace,
  and so on. A deep backlog in one namespace takes one slot per pass and
  cannot starve the others.
- **Oldest first** among starts of equal rank.

There are no per-workflow or per-namespace caps on running starts: the
number of claims is bounded by each worker's `concurrency`. A `ZoryaWorker`
refuses at construction any workflow (including the child workflows it
would host) that declares a step or workflow `queue` limit
(`concurrencyLimit` or `group`). It drives a run's steps inline and does
not enforce those limits, so this refusal keeps them from being silently
ignored.

### Scanners and recovery

A durable run parks when it sleeps, waits for a signal or waits for a child
run. Something has to notice when it can continue:

- **Sleep scanner**: finds runs whose sleep is due.
- **Signal scanner**: finds runs with a delivered signal (child-run ends
  are delivered as reserved signals) or an unanswered update request.
- **Orphan recovery**: finds runs that are not ended, not locked and have
  not changed for a grace period, meaning the process driving them died.

`LocalWorkflows` resumes such runs in-process. `QueuedWorkflows` turns them
into new starts on the queue (a wake-up), so a worker drives them; its
maintenance sweep also requeues orphans and drops the advertisements of
dead workers. On boot, `LocalWorkflows` can apply a one-shot
`RecoveryStrategy` (for example, fail runs that went stale while the server
was down).

### Retention

Runs are kept forever unless the server is given `retention`. With it, a
background loop deletes ended runs (completed, failed, tripwire) once they
ended more than `maxAgeMs` ago, together with everything stored for them.
Each sweep deletes in bounded batches until nothing expired is left, so
one large backlog does not become one long delete. Running, suspended and
pending runs are never touched. The age is measured against the storage's
own clock, the one that stamped `completedAt`. With live scoring configured
(`ZoryaEvals.live`), each sweep also deletes live scores sampled more than
`maxAgeMs` ago.

```ts
const server = new ZoryaServer({
  workflows,
  apiKeys,
  retention: { maxAgeMs: 30 * 24 * 60 * 60 * 1000 }, // 30 days
});
```

### Namespaces

Runs, schedules, agent memory, instances and secrets carry a namespace: an
id of 1–128 letters, digits and `_ . : -`, starting with a letter or digit
(`NAMESPACE_ID_PATTERN`). Every route that takes a namespace validates it so.
Without further configuration any well-formed namespace is accepted, and work
without one lands in the global namespace.

Give the server a `NamespaceRegistry` (`namespaces`; `SqliteNamespaceRegistry`
from the SQLite stack, `PostgresNamespaceRegistry`, or the in-memory one for
tests) to make namespaces explicit entities. `/api/namespaces` then manages
them: each has a display name, description, free-form metadata, a status
(`active` or `archived`) and a capability policy (`ai`, `agents`,
`workflows`, `tools` limits) that is validated and stored for hosts to read;
Zorya does not enforce it. Routes that put new work into a namespace check
it: triggering a run, creating a schedule, invoking an agent, writing
namespace memory, an agent instance or a namespace- or resource-scoped secret,
and accepting a webhook delivery answer `404 namespace_not_found` for an
unregistered namespace and `409 namespace_archived` for an archived one. Reads
and filters are not checked (an unknown namespace matches nothing; archived
data stays readable and deletable), and the global namespace needs no entry.
Schedules already in a namespace keep firing after it is archived; disable
them first. The dashboard's agent chat uses the namespace `default` when no
namespace is selected, so register it if you use the chat.

A namespace is deleted in two steps: archive it (`PATCH { "status":
"archived" }`), then `DELETE` it, which answers `409 namespace_in_use` while
runs or schedules still name it. At start, the server registers (as active)
every well-formed namespace its stored runs already use, so adding a
registry to an existing deployment keeps its tenants working.

```ts
const stack = createSqliteZoryaStack({ path: "./data/zorya.db" });
await stack.namespaceRegistry.create({ id: "acme", displayName: "Acme" });
const server = ZoryaServer.builder()
  .workflows(workflows)
  .namespaces(stack.namespaceRegistry)
  .apiKeys([process.env.ZORYA_API_KEY!])
  .build();
```

#### Bootstrap tenants and namespaces

Use `.bootstrap()` with a namespace registry to seed an installation:

```ts
const server = ZoryaServer.builder()
  .workflows(workflows)
  .namespaces(stack.namespaceRegistry)
  .bootstrap({
    namespaces: [{ id: "default" }],
    tenants: [
      { id: "acme", displayName: "Acme", namespaces: [{ id: "production" }] },
      { id: "globex", displayName: "Globex", namespaces: [{ id: "production" }] },
    ],
  })
  .apiKeys([process.env.ZORYA_API_KEY!])
  .build();
```

The registry stores the tenant roots `tenant:acme` and `tenant:globex`.
Both child namespaces display as `production`, with distinct IDs
`tenant:acme:production` and `tenant:globex:production`. Use the qualified ID
in Zorya API calls. Tenant and child IDs use namespace ID characters with the
colon reserved as a separator. Tenant records use the namespace registry and
carry a `tenantId` metadata field.

Zorya has no per-tenant default namespace. When a workflow trigger omits
`namespace`, Zorya uses the global namespace. The top-level `default`
namespace in the example is an ordinary namespace with that ID. To offer a
tenant default, the host should store the choice for each tenant and pass
its qualified namespace ID in every workflow trigger.

Bootstrap creates missing records before Zorya starts serving work. On a
retry or restart, existing records keep their labels, metadata, and archived
status. Keep the same IDs across replicas. A host can also call
`provisionZoryaBootstrap(registry, config)` when creating a workspace.
Tenant membership and access to each namespace are enforced separately
through authorization.

### Clustering

Several Zorya instances can share one set of stores. Pass the same
`cluster: { instanceId, leases }` to every workflows layer. Then every
background loop (scanners, recovery, maintenance, retention) runs on one
leader at a time, elected over the shared `LeaderLeaseStore`
(`PgLeaderLeaseStore`, `RedisLeaderLeaseStore`, or `SqliteLeaderLeaseStore`
on one host).

A clustered layer refuses in-memory stores (`ZoryaClusterConfigError`),
because each instance would hold its own copy. The server applies the same
check to its version registry, worker registry, scheduler storage and
namespace registry, and to everything agents read or write: the agent,
role, skill, fragment and DAG registries, agent memory, the approvals
store (which must be set), instances, the budget ledger, the turn gate's
lease store, secrets, remote deployments, the knowledge-base store, the
eval stores and gates, the workflow-builder store and a core channel
runtime's state store. The error names each field at fault. The
scheduler elects its own leader through its storage, so give each instance
a distinct `ZoryaScheduler.instanceId`.

Add `wakeups` (a `PgWakeups`, LISTEN/NOTIFY) to `cluster` so a start
queued on one instance reaches workers attached to another before their
next poll: starts no worker on the enqueuing instance has room for are
announced on it at once, and starts still unclaimed at their follow-up are
announced then; the other instances wake their workers that have room.
Without it, those workers find such starts at their poll.

In a cluster the agent, skill and fragment folder scans run on every
instance once at start and then on one leader at a time, and interrupted
agent turns are recovered by one leader (see
[DEPLOYMENT.md](./DEPLOYMENT.md#agents-on-several-instances)).

### Background services and lifecycle

`listen()` starts the background services (workflows, scheduler, agents,
skills, fragments, retention, and the one-shot namespace adoption) and the
worker WebSocket. A service whose
`start()` fails (storage down at boot, for example) is retried with backoff.
`/api/ready` answers 200 only once storage responds and every service has
started. `stop()` drains the server gracefully (see
[DEPLOYMENT.md](./DEPLOYMENT.md#graceful-shutdown)).

## Auth planes and keys

Every plane is authenticated. Keys travel only as `Authorization: Bearer
<key>`, including on the worker WebSocket upgrade, and are compared in
constant time.

| Plane          | Paths                                                                                                              | Credential                                                                                                                    |
| -------------- | ------------------------------------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------------------------- |
| Operator       | `/api/*`, and the dashboard's API calls                                                                            | `apiKeys`                                                                                                                     |
| Worker         | `/ws/worker`, `/rpc/worker`, `/api/advertisements`, `/api/worker-protocol/*`                                       | `remoteWorkers.credentials` (legacy unscoped keys: `remoteWorkers.apiKeys`)                                                   |
| Worker storage | `/rpc/storage`                                                                                                     | Worker credentials can call only runner methods, within their declared namespaces and capabilities. Operator keys are denied. |
| Public         | `GET /api/health`, `GET /api/ready`, `GET /api/signal-tokens/:id/describe`, `POST /api/signal-tokens/:id/complete` | None. The signal-token routes check the token bearer themselves.                                                              |
| Webhooks       | `POST /webhooks/:source/:agentId`                                                                                  | Per-source HMAC signature (`zorya-v1`)                                                                                        |

The constructor throws `ZoryaInsecureConfigError` when `apiKeys` is empty,
or when `remoteWorkers` has neither credentials nor legacy API keys. The only way
to run a plane open is `insecure: true` (`ZORYA_INSECURE=1` for the demo),
which logs a warning. Never expose an insecure server.

Use different keys for the two planes: a worker key cannot read or change
runs through `/api`, and cannot reach storage methods beyond what a runner
needs. Prefer scoped credentials; duplicate entries with the same `workerId`
allow zero-downtime key rotation:

```ts
remoteWorkers: {
  credentials: [{
    key: process.env.ZORYA_WORKER_API_KEY!,
    workerId: "worker-1",
    namespaces: ["acme"],
    capabilities: ["storage", "registry", "starts"],
  }],
}
```

Scoped mutations must carry the lock's fence token. The authenticated worker
id is also enforced on registration, advertisements, starts and WebSocket
identification; worker calls are written to the security audit sink.

### Enterprise security builder

The optional `@promin/zorya/security` module replaces operator API keys with
OIDC users, namespace access roles, rotatable service accounts, durable
sessions and a tamper-evident audit chain. PostgreSQL persistence is opt-in
through `@promin/zorya/security/postgres`:

```ts
import { ZoryaServer } from "@promin/zorya";
import {
  createZoryaSecurity,
  DurableSecurityAudit,
  oidcLoginProvider,
} from "@promin/zorya/security";
import { migrateSecurityStore, PostgresSecurityStore } from "@promin/zorya/security/postgres";

await migrateSecurityStore(db);
const securityStore = new PostgresSecurityStore({ db });
const audit = new DurableSecurityAudit({
  store: securityStore,
  activeKeyId: "2026-11",
  keys: { "2026-11": process.env.ZORYA_AUDIT_HMAC_KEY! },
  outbox: {},
});
const security = createZoryaSecurity({
  store: securityStore,
  loginProviders: [
    oidcLoginProvider({
      issuer: process.env.OIDC_ISSUER!,
      clientId: process.env.OIDC_CLIENT_ID!,
      clientSecret: process.env.OIDC_CLIENT_SECRET!,
      groupsClaim: "groups",
      revalidateIdentity: async (identity) => directoryClient.isActive(identity.subject),
    }),
  ],
  publicBaseUrl: "https://agents.example.com",
  allowedDomains: ["example.com"],
  adminEmails: ["platform-admin@example.com"],
  providerGroupRoleMappings: {
    oidc: {
      engineering: [{ namespaceId: "org", accessRole: "agent-manager" }],
    },
  },
  sessionRefreshIntervalMs: 5 * 60_000,
  linkedIdentities: channelStateStore,
  auditSink: audit,
  secret: process.env.ZORYA_SESSION_SECRET!,
});

const server = ZoryaServer.builder()
  .workflows(workflows)
  .agents(agents)
  .knowledgeBases(knowledgeBases)
  .security(security) // replaces .apiKeys(...)
  .build();
```

Use `googleLoginProvider(...)` for the Google OpenID Connect preset. Google does
not include Workspace groups in its ID token, so assign its roles in Zorya (or
provide a directory-backed `revalidateIdentity`). Generic providers can name a
string-array `groupsClaim`; only groups explicitly present in
`providerGroupRoleMappings` become provider-owned roles. Those roles are
replaced at every login without touching roles assigned by an administrator.
When `sessionRefreshIntervalMs` is configured, every provider must implement
`revalidateIdentity`; provider rejection or an unavailable provider fails
closed. Disabling a user invalidates its sessions and calls
`linkedIdentities.unlinkAllForUser` before the administration request succeeds.
`defaultAccessRole`, when set, can only be `member`; administrator access must
come from an explicit email, provider-group mapping, manual assignment, or the
host-local bootstrap below.

On the first deployment, create the first provider-backed administrator from a
trusted host before the identity provider is reachable. The command writes the
user, provider identity, org-wide administrator role, and signed audit record in
one PostgreSQL transaction. It makes no identity-provider network call; copy the
provider subject from its trusted directory or administration console:

```bash
export ZORYA_SECURITY_DATABASE_URL='postgres://...'
export ZORYA_AUDIT_KEY_ID='2026-11'
export ZORYA_AUDIT_HMAC_KEY='at-least-32-bytes-of-secret-key-material'

zorya-security bootstrap-admin \
  --provider-id oidc \
  --issuer 'https://identity.example.com' \
  --subject 'immutable-provider-subject' \
  --email platform-admin@example.com \
  --created-by on-call@example.com \
  --reason 'initial deployment'
```

For an identity-provider outage, the package also ships a host-local command.
It requires an existing active principal with the org-wide `admin` access role;
there is no HTTP mint endpoint. Install the PostgreSQL security peers alongside
the package (`postgres`, `drizzle-orm`, and `@spilne/perfect-postgres`) before
using the command. Choose one output mode: `bearer` prints only an Authorization
header; `browser` prints only the session and CSRF `Set-Cookie` headers. Capture
the single JSON response in an approved temporary secret channel. PostgreSQL
stores only hashes:

```bash
export ZORYA_SECURITY_DATABASE_URL='postgres://...'
export ZORYA_PUBLIC_BASE_URL='https://agents.example.com'
export ZORYA_AUDIT_KEY_ID='2026-11'
export ZORYA_AUDIT_HMAC_KEY='at-least-32-bytes-of-secret-key-material'

zorya-break-glass issue \
  --mode bearer \
  --principal-kind user \
  --principal-id emergency-admin \
  --reason 'identity provider outage INC-1234' \
  --created-by on-call@example.com \
  --ttl-seconds 900

zorya-break-glass revoke \
  --grant-id GRANT_ID \
  --revoked-by on-call@example.com
```

## Framework adapters and OpenAPI

Zorya's route core uses standard Web `Request` and `Response` objects. Use
`server.handle(request)` only when the host already enforces request limits and
shutdown accounting. For normal embedding, use the transport-safe adapter:

```ts
import { createZoryaFetchHandler, createZoryaNodeHandler } from "@promin/zorya";

const fetchZorya = createZoryaFetchHandler(server);
// Hono:   app.all("/api/*", (c) => fetchZorya(c.req.raw))
// Elysia: app.all("/api/*", ({ request }) => fetchZorya(request))

nodeHttpServer.on("request", createZoryaNodeHandler(server)); // Node 22+
server.start();
```

Both adapters preserve the same operator, worker, signal-token and signed
webhook authentication boundaries as `listen()`, apply route-specific body
limits, use the injected logger for crash-barrier errors, and participate in
graceful shutdown. The Node adapter covers HTTP; the remote-worker WebSocket
upgrade remains transport-owned, so use `listen()` or forward that upgrade in
the host when remote workers are enabled.

`server.openApiDocument({ serverUrl })` returns OpenAPI 3.1 generated from the
exact routes mounted in that configured instance, including path parameters
and each route's auth plane. Optional services therefore appear only when they
are actually mounted.

## Configuration reference

`new ZoryaServer(config: ZoryaServerConfig)`, or the same fields through
`ZoryaServer.builder()`: one setter per field, `build()` (or
`listen(options)`), and `buildConfig()` for the plain config. `build()`
throws when `workflows()` is missing; the constructor then applies the key
checks below.

```ts
const server = ZoryaServer.builder()
  .workflows(workflows)
  .scheduler(scheduler)
  .agents(agents)
  .secrets(stack.secretsStorage)
  .apiKeys([process.env.ZORYA_API_KEY!])
  .remoteWorkers({ apiKeys: [process.env.ZORYA_WORKER_API_KEY!] })
  .sampleInput((name) => sampleInputFor(name))
  .uiDir(uiDir)
  .build();
```

| Field                 | Default                 | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| --------------------- | ----------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `workflows`           | required                | The `ZoryaWorkflows` chain (`LocalWorkflows`, `QueuedWorkflows`). Its storage backs every run route. The version registry, advertisements, definitions and cluster are found on the chain.                                                                                                                                                                                                                                                                   |
| `apiKeys`             | none                    | Operator keys for `/api`. Required unless `insecure`.                                                                                                                                                                                                                                                                                                                                                                                                        |
| `security`            | none                    | Pluggable operator authentication, authorization and audit policy. Replaces `apiKeys`; use `createZoryaSecurity()` for OIDC/RBAC/service-account enterprise security.                                                                                                                                                                                                                                                                                        |
| `insecure`            | `false`                 | Allow planes without keys. Local development only.                                                                                                                                                                                                                                                                                                                                                                                                           |
| `remoteWorkers`       | not mounted             | Mounts the worker plane. `credentials`: worker-bound keys with namespace and capability scopes; duplicate a worker id during rotation. `apiKeys`: legacy unscoped worker keys. `workerRegistry`: the registry workers register into (default: the queued layer's, else in-memory). `wakeups`: "work available" messages to connected workers (`false` off; `{ coalesceMs, followUpMs, idlePollMs }`, defaults 20, 250 and 30 000).                           |
| `scheduler`           | none                    | `ZoryaScheduler`: schedule CRUD, tick loop, emit-now. Without it `GET /api/schedules` answers `configured: false`.                                                                                                                                                                                                                                                                                                                                           |
| `agents`              | none                    | `ZoryaAgents`: the agent gateway, plus memory, instances and roles when their stores are set.                                                                                                                                                                                                                                                                                                                                                                |
| `skills`, `fragments` | none                    | Registry services with CRUD routes.                                                                                                                                                                                                                                                                                                                                                                                                                          |
| `dags`                | none                    | `ZoryaDags`: versioned DAG CRUD and runs, including typed agent output, decision, transform and approval nodes, conditional routing, `forEach` fan-out and bounded `repeat`. Approval nodes and agent nodes with `approvals: "wait"` appear in the signals inbox. It defines the internal DAG workflow on `LocalWorkflows` (which must be in `workflows`); `POST /api/dags/:id/run` answers 202 with the run id, and each agent attempt runs as a child run. |
| `evals`               | none                    | `ZoryaEvals`: eval suites, durable eval runs, promotion gates and live scoring (`/api/evals/*`, the Evals page). Defines the eval-run workflow (internal) on its `LocalWorkflows`; the agent promote route enforces each agent's gate. See [Evals](#evals).                                                                                                                                                                                                  |
| `workflowBuilder`     | none                    | `ZoryaWorkflowBuilder`: the Builder page and `/api/workflow-builder/*`. Its `LocalWorkflows` layer must be in `workflows`. See [Workflow builder](#workflow-builder).                                                                                                                                                                                                                                                                                        |
| `secrets`             | none                    | `SecretsStorage` for `/api/secrets` and BYOK credential resolution.                                                                                                                                                                                                                                                                                                                                                                                          |
| `mcp`                 | none                    | `ZoryaMcpServers`: the MCP server allowlist recipes attach from, recipe http endpoints on or off, and the shared client pool. Without it recipes cannot attach MCP servers. See [Agent MCP servers](#agent-mcp-servers).                                                                                                                                                                                                                                     |
| `mcpEndpoints`        | none                    | `ZoryaMcpEndpoints`: the MCP endpoints this server publishes (its tools, agents and workflows) at `/ns/<namespace>/mcp/<id>` and `/mcp/<id>`, plus `/api/mcp-endpoints/*`. See [MCP endpoints](#mcp-endpoints).                                                                                                                                                                                                                                              |
| `namespaces`          | free-form namespaces    | `NamespaceRegistry` for `/api/namespaces`; new runs, schedules and agent state then need a registered, active namespace (see [Namespaces](#namespaces)).                                                                                                                                                                                                                                                                                                     |
| `blobs`               | none                    | `BlobStore` for chat attachments: `POST /api/blobs`, `GET`/`HEAD /api/blobs/:ref` (see [Chat attachments](#chat-attachments)). Pass the same store to `resolveLocalAgent({ blobs })`. Unset: those routes answer 404.                                                                                                                                                                                                                                        |
| `webhooks`            | none                    | `{ sources, deliveries?, recoveryIntervalMs? }`: signed webhook ingress into agents. Mounted only when `agents` is set. `deliveries` (replay dedup, durable delivery record) defaults to a store on the workflow storage, shared across instances. See [Agent threads, approvals and webhooks](#agent-threads-approvals-and-webhooks).                                                                                                                       |
| `remoteDeployments`   | none                    | `{ registry, endpointPolicy?, sweepIntervalMs? }`: other Zorya servers register their agents here (`InMemory…`, `SqliteRemoteDeploymentRegistry`, `PostgresRemoteDeploymentRegistry`). At start, recipes of deployments the registry no longer knows are removed. Mounted only when `agents` is set.                                                                                                                                                         |
| `retention`           | keep forever            | `{ maxAgeMs, intervalMs?, batchSize? }`: delete ended runs (completed, failed, tripwire) older than `maxAgeMs` with all their records, on one leader, every `intervalMs` (default 1 h, the first one interval after start), in batches of `batchSize` (default 500).                                                                                                                                                                                         |
| `metrics`             | storage-backed          | `MetricsProvider` for `/api/metrics`.                                                                                                                                                                                                                                                                                                                                                                                                                        |
| `workers`             | registry-backed         | `WorkersProvider` for the Workers page.                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `sampleInput`         | none                    | Sample input for the dashboard trigger form, by workflow name.                                                                                                                                                                                                                                                                                                                                                                                               |
| `uiDir`               | none                    | Directory of the built dashboard. Unset: no UI is served.                                                                                                                                                                                                                                                                                                                                                                                                    |
| `publicBaseUrl`       | none                    | Public URL used to build signal-token completion URLs.                                                                                                                                                                                                                                                                                                                                                                                                       |
| `signalTokenMaxTtlMs` | 90 days                 | Longest validity a signal token may request.                                                                                                                                                                                                                                                                                                                                                                                                                 |
| `sseIntervalMs`       | 1000                    | Poll interval behind run event streams.                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `readinessTimeoutMs`  | 2000                    | Bound on the `/api/ready` storage probe.                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `shutdownTimeoutMs`   | 10000                   | How long `stop()` waits for in-flight requests.                                                                                                                                                                                                                                                                                                                                                                                                              |
| `startRetry`          | 500 ms doubling to 30 s | Backoff for a service whose `start()` failed.                                                                                                                                                                                                                                                                                                                                                                                                                |
| `clock`               | `SystemWallClock`       | Time source for the server's own timers. Tests pass a `FakeWallClock`.                                                                                                                                                                                                                                                                                                                                                                                       |
| `logger`              | `console`               | `{ log, warn, error }`. `createJsonLogger()` writes JSON lines with trace, span and request ids.                                                                                                                                                                                                                                                                                                                                                             |
| `observability`       | off                     | OpenTelemetry tracing and metrics for requests, agents and workflows, and Prometheus `/metrics`: options or a built `createZoryaObservability(...)`. See [Observability](#observability).                                                                                                                                                                                                                                                                    |

`server.listen(options: ListenOptions)`:

| Field                  | Default   | Meaning                                                                                    |
| ---------------------- | --------- | ------------------------------------------------------------------------------------------ |
| `port`                 | 4000      | Port. `0` picks a free one.                                                                |
| `hostname`             | `0.0.0.0` | Interface to bind.                                                                         |
| `maxRequestBodySize`   | 1 MiB     | Largest body outside `/webhooks/*`. Larger bodies get a JSON 413.                          |
| `maxWebhookBodySize`   | 25 MiB    | Largest `/webhooks/*` body.                                                                |
| `maxAgentTaskBodySize` | 16 MiB    | Largest agent turn body (invoke, stream, thread send): room for attached images and files. |
| `maxBlobUploadBytes`   | 32 MiB    | Largest blob upload (`POST /api/blobs`).                                                   |
| `idleTimeout`          | 60 s      | Idle connection timeout (max 255).                                                         |
| `development`          | `false`   | Bun's development error pages.                                                             |

The workflows layers have their own options (scan intervals, orphan grace,
maintenance cadence, `cluster`, `clock`, `onError`). See
`LocalWorkflowsConfig` and `QueuedWorkflowsConfig`.

`ZoryaDags` has one additional option for decision nodes:

| Field            | Default | Meaning                                                                                                                                         |
| ---------------- | ------- | ----------------------------------------------------------------------------------------------------------------------------------------------- |
| `decisionModels` | none    | `InMemoryDecisionModelCatalog` used by `decide` nodes. Pass `secrets` alongside it when model references may use scoped `credentialRef` values. |

### SQLite stack

`createSqliteZoryaStack({ path, secretsPassphrase?, clock?, tracer? })` from
`@promin/zorya/sqlite` (needs `@promin/sqlite`) opens one Bun SQLite
database (WAL, foreign keys on; `":memory:"` for an ephemeral one) and
returns every store a single-process Zorya uses on it: workflow `storage`
and a `runner` over it, `schedulerStorage`, the worker protocol's
`workflowStarts`, `advertisements` and `workerRegistry`, the
`namespaceRegistry`, the agent
registries and stores, the builder's `workflowSchemaStore`, a `blobStore`
for chat attachments (`SqliteBlobStore`, a table in the same file), and `secretsStorage` — only when a
`secretsPassphrase` is given; there is no default passphrase. Larger
deployments build stores themselves, or replace some of these (the demo
moves agent state to Postgres with `ZORYA_PG_URL`).

### Demo server environment

`examples/demo.ts` (and the Docker image) read:

| Variable                                                                                             | Default                                             | Meaning                                                                                                             |
| ---------------------------------------------------------------------------------------------------- | --------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- |
| `ZORYA_API_KEY`                                                                                      | none                                                | Operator key. Required unless `ZORYA_INSECURE=1`.                                                                   |
| `ZORYA_WORKER_API_KEY`                                                                               | none                                                | Worker key. Required unless `ZORYA_INSECURE=1`.                                                                     |
| `ZORYA_INSECURE`                                                                                     | unset                                               | `1` runs without keys.                                                                                              |
| `PORT`                                                                                               | 4100                                                | HTTP port.                                                                                                          |
| `ZORYA_DB`                                                                                           | `./target/zorya.db` (`/data/zorya.db` in the image) | SQLite file for runs, schedules, the start queue and registries. `:memory:` for a throwaway database.               |
| `ZORYA_PG_URL`                                                                                       | unset                                               | Puts agent, skill, fragment and memory stores on Postgres (migrated on boot). Runs and schedules stay on SQLite.    |
| `ZORYA_UI_DIR`                                                                                       | `packages/zorya/dist/public`                        | Built dashboard assets.                                                                                             |
| `ZORYA_RETENTION_DAYS`                                                                               | 1                                                   | Ended runs older than this are deleted (`retention.maxAgeMs`).                                                      |
| `ZORYA_RETENTION_INTERVAL_MS`                                                                        | 3600000                                             | Delay between retention sweeps.                                                                                     |
| `PROMIN_SECRETS_PASSPHRASE`                                                                          | a demo value                                        | Encrypts the secrets vault. Set it for anything but a demo.                                                         |
| `ZORYA_MCP_SERVERS_FILE`                                                                             | unset                                               | JSON file with the MCP server allowlist (`parseMcpServersConfig`). Unset: recipes can attach no allowlisted server. |
| `ZORYA_MCP_RECIPE_HTTP`                                                                              | unset                                               | `1` lets recipes name their own http MCP endpoints (no credentials, always approval).                               |
| `ANTHROPIC_API_KEY`, `OLLAMA_URL`, `OLLAMA_MODEL`, `OLLAMA_CONSOLIDATOR_MODEL`, `ZORYA_CONSOLIDATOR` | unset                                               | LLM backends for the demo agents. Without them the agents fall back to Ollama or an echo model.                     |
| `OPENAI_API_KEY`, `OPENAI_MODEL`                                                                     | unset, `gpt-5-mini`                                 | Adds an OpenAI model (Responses API) to the demo's model catalog.                                                   |
| `ANTHROPIC_API_KEYS`, `OPENAI_API_KEYS`                                                              | unset                                               | Comma-separated keys rotated with `rotatingLLM`; with `ZORYA_PG_URL` their 429 cooldowns are shared in Postgres.    |

## Observability

One setting turns on OpenTelemetry tracing and metrics for the server, its
agents and its workflows, and optionally a Prometheus endpoint:

```ts
const server = ZoryaServer.builder()
  .workflows(workflows)
  .agents(agents)
  .apiKeys([process.env.ZORYA_API_KEY!])
  .observability({ tracing: true, metrics: { prometheus: true } })
  .build();
```

Zorya uses only `@opentelemetry/api`: spans and metrics go to the SDK the
host registered globally, and the SDK owns the OTLP endpoint, headers,
sampling and resource (the standard `OTEL_*` variables such as
`OTEL_SERVICE_NAME` and `OTEL_EXPORTER_OTLP_ENDPOINT`). Without a registered
SDK the API is a no-op; the Prometheus registry works without one.
[`examples/otel-host.ts`](./examples/otel-host.ts) registers the SDK with the
OTLP/HTTP exporters, so traces reach any OTLP backend: an OpenTelemetry
Collector, Grafana Tempo, Jaeger, or LLM observability tools with an OTLP
endpoint (for example Langfuse at `https://<host>/api/public/otel` with a
Basic auth header in `OTEL_EXPORTER_OTLP_HEADERS`, or Phoenix at
`http://<host>:6006`).

What it wires:

| Piece                      | What                                                                                                                                                                                                                |
| -------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Request spans              | A `SERVER` span per request, named `{method} {route}`, joined to the caller's trace through the global propagator (W3C `traceparent`), with `http.*` attributes and `promin.request.id`.                            |
| Request ids                | A well-formed incoming `x-request-id` (else a fresh UUID) is echoed on the response, set on the span and used as the `requestId` of a 500.                                                                          |
| Agent traces               | Every `LocalAgent` `ZoryaAgents` resolves gets a GenAI trace exporter (`invoke_agent` / `chat` / `execute_tool` spans, see the `@promin/agent` README) unless its config has its own.                               |
| Metrics                    | `http.server.request.duration`, the agents' `gen_ai.client.token.usage`, `gen_ai.client.operation.duration`, `llm.*` and `tool.*` metrics, and workflow metrics (`promin.workflow.*`) on the global meter provider. |
| `GET /metrics`             | With `metrics: { prometheus: true }`: the same metrics in Prometheus text format, on the operator plane (`usage:read`; scrape with `Authorization: Bearer <operator key>`).                                         |
| Workflow spans and metrics | `workflowTracer`: pass it as the runner's `tracer` (the runner is built before the server), e.g. `createSqliteZoryaStack({ tracer })`.                                                                              |
| Log correlation            | Log lines written inside a request carry `trace_id`, `span_id` and `request_id` (appended to `console`-style loggers; fields of `createJsonLogger()` lines). Needs an async context manager in the host SDK.        |

To share `workflowTracer` with the runner, build the observability first and
pass it to both:

```ts
import { createZoryaObservability } from "@promin/zorya";
import { createSqliteZoryaStack } from "@promin/zorya/sqlite";

const observability = createZoryaObservability({
  tracing: true,
  metrics: { prometheus: true },
  stepQueue, // optional: step-queue depth and wait gauges
});
const stack = createSqliteZoryaStack({ path, tracer: observability.workflowTracer });
// ... ZoryaServer.builder().observability(observability)
```

Captured by default: ids (thread and resource ids hashed unless
`includeIdentifiers`), timings, token counts, cost, finish reasons, tool
names, routes and status codes. Never by default: prompts, responses, tool
arguments and results. `captureContent: true` (or
`OTEL_INSTRUMENTATION_GENAI_CAPTURE_MESSAGE_CONTENT=true`) records them on
agent spans as `gen_ai.input.messages`, `gen_ai.output.messages`,
`gen_ai.system_instructions`, `gen_ai.tool.call.arguments` and
`gen_ai.tool.call.result`; pass `{ redact, maxLength, maxMessagesLength }`
to mask and size-limit them. Results of tools that read the secrets vault
are never recorded. `OTEL_SDK_DISABLED=true` turns tracing and metrics off.

## HTTP API overview

All JSON. Errors are `{ error, message?, issues? }` with a stable `error`
code. Unexpected failures answer 500 with a `requestId` that names the log
line; internal detail never reaches the caller.

| Area         | Routes                                                                                                                                                                                                                                                                                |
| ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Probes       | `GET /api/health` (liveness), `GET /api/ready` (readiness)                                                                                                                                                                                                                            |
| Runs         | `GET /api/runs`, `GET /api/runs/:id`, `.../signals`, `.../attempts`, `.../history`, `.../children`, `.../journal/:stepName`; `POST /api/runs/:id/{cancel,signal,rerun,resume,mark-success,mark-failed}`; updates: `POST /api/runs/:id/updates`, `GET /api/runs/:id/updates/:updateId` |
| Triggering   | `POST /api/workflows/:name/runs` (`{ input, workflowId?, version?, namespace?, metadata? }`); a repeated `workflowId` for the same workflow answers with the existing run; for another workflow, `409 workflow_id_conflict`                                                           |
| Workflows    | `GET /api/workflows`, `.../definitions`, `.../sparklines`, `/api/workflows/:name/{definition,grid,history}`                                                                                                                                                                           |
| Builder      | `/api/workflow-builder/*` (see [Workflow builder](#workflow-builder))                                                                                                                                                                                                                 |
| Versions     | `GET /api/workflows/:name/versions`, `.../versions/active`; `POST .../versions/:version/promote`, `POST .../rollback`                                                                                                                                                                 |
| Signals      | `GET /api/signals`; signal tokens: `POST /api/runs/:id/signals/:name/token`, `GET /api/runs/:id/signal-tokens`, public `describe` / `complete`                                                                                                                                        |
| Live data    | `GET /api/runs/:id/events` (SSE), `GET /api/runs/:id/streams/:streamId` (SSE), `.../chunks`, `POST /api/runs/:id/streams/:streamId`, `GET /api/runs/:id/agent-stream` (SSE), `POST /api/runs/:id/query`                                                                               |
| Fleet        | `GET /api/workers`, `GET /api/metrics`, `GET /api/metrics/starts` (start-queue depth per workflow and version, for autoscaling)                                                                                                                                                       |
| Schedules    | `GET/POST /api/schedules`, `GET/PATCH/DELETE /api/schedules/:id`, `.../history`, `.../upcoming`, `POST .../emit`                                                                                                                                                                      |
| Namespaces   | `GET/POST /api/namespaces` (`?status=active\|archived`), `GET/PATCH/DELETE /api/namespaces/:id`; without a registry only `GET`, with `configured: false`                                                                                                                              |
| Agents       | `/api/agents` CRUD, `/api/agents/_catalog/*`, `_sources`, `_draft`, `/api/agents/:id/{versions,promote,clone,extract-role,invoke,stream,chat,threads,...}`                                                                                                                            |
| Agent data   | `/api/memory/*`, `/api/instances`, `/api/agents/:id/instances/*`, `/api/roles/*`, `/api/skills/*`, `/api/fragments/*`, `/api/secrets/*`, `/api/dags/*`, `/api/remote-deployments/*`                                                                                                   |
| Attachments  | `POST /api/blobs?namespaceId=` (raw body, `Content-Type` = media type), `GET`/`HEAD /api/blobs/:ref?namespaceId=` (with `blobs` configured)                                                                                                                                           |
| Evals        | `/api/evals/suites` (versioned), `POST/GET /api/evals/runs`, `GET /api/evals/runs/:runId`, `POST .../cancel`, `GET /api/evals/compare`, `/api/evals/gates/:agentId` (GET/PUT/DELETE), `GET /api/evals/scorers`, `GET /api/evals/live/{scores,aggregates,summary}`                     |
| Worker plane | `/ws/worker`, `POST /rpc/storage`, `POST /rpc/worker`, `/api/advertisements`, `/api/worker-protocol/{claim-starts,heartbeat-start/:id,complete-start/:id,release-start/:id,starts}`                                                                                                   |
| Webhooks     | `POST /webhooks/:source/:agentId`                                                                                                                                                                                                                                                     |

`GET /api/runs/:id/agent-stream` relays a running agent's events from the
worker hosting the run: after `ready`, the client hears `hosted` once a
worker connected to this instance hosts the run, or `no-host` with a
`reason` — `no-workers` (none connected), `not-hosted` (each said no; the
run may be on a worker attached to another instance), `unanswered` (some
did not reply) — so it can fall back to `.../events` or reconnect;
`hosted` still follows if a host connects later. Each client may have
1 MiB unsent: one that reads slower gets a final `overflow` event and the
stream ends, to reconnect and reload what it missed from history.

Agents, roles, skills, fragments and DAGs are versioned: `POST` creates a
new id (409 when it exists); `PATCH /:id` publishes a new version built on
the active one (`version` names it, `publish: false` keeps a draft) and
must send `If-Match` with the active version's `etag` (`W/"<version>"`,
428 without it, 412 when another write moved the active version);
`POST /:id/promote { version }` makes any version active; `enabled` in a
PATCH flips the kill switch (in the same write as a new version, when the
PATCH has one). `DELETE /:id?version=` of the active version, while others
remain, needs `If-Match` and `&promote=<version>` naming the replacement
(409 `active_version` otherwise). File-managed entries (the active version
was written by a scan — stored, so every replica agrees) refuse content
edits and deletes; promoting another version is allowed and a scan never
undoes it.

The wire types live in `src/server/api-types.ts` and are exported from the
package root.

### Agent threads, approvals and webhooks

A thread turn is one durable unit (see
[Thread turns in `@promin/agent`](../agent/README.md#thread-turns)):

- **Threads.** A thread is created by its first message, or ahead of it
  with `POST /api/agents/:id/threads` (`{ namespaceId, resourceId | ownerId,
threadId?, title? }`; 201 with the new thread, 200 when the caller's thread
  with that id exists). `GET .../threads/:threadId` (query scope) returns
  its title, metadata and pending approvals, `PATCH` sets its title,
  `GET .../threads` lists the caller's threads and
  `GET .../messages?fromSeq=&limit=` pages its messages, numbered 1, 2, 3, …
  per thread. `@promin/zorya-client/chat` wraps these routes in a typed,
  browser-safe client (`ZoryaChatClient`).
- **Retried sends.** `POST /api/agents/:id/threads/:threadId` and `.../stream`
  take a `turnKey` in the body or an `Idempotency-Key` header. A send retried
  with the same key on the same thread is the same turn: it is answered from
  (or continues) the first attempt instead of running the model again; the
  same key with a different message answers 422 `idempotency_key_mismatch`.
- **Client context.** The invoke and thread send routes take an optional
  `clientContext` in the body: any JSON value naming what the caller's UI
  shows (a route, record ids, filters), up to 16,384 characters of JSON (413
  `client_context_too_large` beyond). It reaches the resolver the host passes
  as `resolveLocalAgent({ clientContext })`, which reads the records again as
  the caller and returns the text the model gets as reference data for that
  turn. Without a resolver it is ignored.
- **Tool search.** A local recipe's `backend.toolSearch`
  (`{ always, maxResults? }`) offers only the `always` tools up front and
  loads the others through `_search_tools`. The dashboard has no field for it
  yet: set it through the API.
- **Turn gate.** `ZoryaAgents` serializes turns per thread (409
  `turn_in_progress`, naming the instance that holds the thread) with a
  gate that is on by default over an in-process lease store. Several
  replicas sharing a durable memory store pass one gate over a shared lease
  store: `turnGate: new AgentTurnGate({ leaseStore: new PostgresLeaseStore({
db }) })` (`SqliteLeaseStore` for processes on one host). `turnGate:
false` turns it off. Scheduled and recovered turns take the same gate.
  The gate renews a turn's lease every third of its TTL (`defaultTtlMs`, 5
  minutes); a turn whose lease is lost — taken over, or not renewable twice
  in a row — is cancelled and writes nothing more to the thread, and the
  memory store refuses a transcript write that carries an older lease
  epoch than one it has seen. The default gate warns when the memory store
  is durable, and a clustered server refuses it (and every in-memory agent
  store; see [Clustering](#clustering)).
- **Interrupted turns and scheduled ticks.** A thread turn whose process
  stopped mid-turn (a crash, a kill, a restart) is found by
  `AgentTurnRecovery` and carried on from what it had recorded, under the
  same run, by whichever instance leads the sweep: the answer lands in the
  thread without the client sending anything again. A scheduled agent tick,
  with or without a thread, is redelivered through `ZoryaScheduler` under its
  original deterministic run id, so authorization, turn error reporting and
  later ticks keep their normal path; if that exact schedule incarnation was
  deleted or its agent, task, scope, thread, or principal assignment changed,
  its interrupted run is cancelled. Recovery waits for the dead process's run lock
  (`WorkflowRunnerConfig.lock.durationMs`, 2 minutes) and thread lease to
  run out, so lower both where a few minutes is too long. On by default;
  tune or turn off with `ZoryaAgents({ turnRecovery })`. A gateway one-shot
  `invoke` / `stream` has no connected caller and its per-call tool boundary
  is not durable, so recovery ends it as failed with error tag
  `AgentRunInterruptedError` instead of resuming it with broader tools. Its
  unrecorded spend is not added to the usage ledger. Sub-agent, DAG-node and
  other unstamped runs remain the responsibility of their parent or workflow
  recovery and are not touched here.
- **Streams.** A turn stream sends a `thread` frame (thread and turn ids),
  unnamed `{ delta }` text frames, `tool-call` (`toolCallId`, `toolName`,
  `input`) and `tool-result` (`content` as the model saw it, `failed`)
  frames, `step-end`, `guardrail-checked` (policy id, stage, action, safe
  reason and bounded scalar metadata—never inspected content),
  `approval-requested`, `retriever-failed` and `reset`,
  and ends with `finish` (text, finish reason, usage), `suspended` (waiting
  for approvals) or `error`. Every event carries `id: <turnId>:<seq>`;
  `turnId` is the turn's workflow id (also in the `thread` frame and the
  `x-turn-id` header). An idle stream sends a heartbeat comment every 15 s.
  A client that disconnects only detaches: the turn runs on and commits.
  `GET .../stream` (query scope) reattaches with `Last-Event-ID` (or
  `?turnId=&from=`) and resumes after that event; without either it attaches
  to the thread's latest turn. Sending the same `turnKey` again while that
  turn runs attaches to it too (with another task: 422
  `idempotency_key_mismatch`). `POST .../cancel` (body scope, optional
  `turnId`; required, 400 `turnId_required`, when there is no turn gate and
  several turns run on the thread) is the only way to cancel a running turn.
  It works through any replica: one that is not running the turn cancels
  its run in the shared storage, and the replica running it stops within
  `streaming.cancelWatchMs` (2 s).
  On a clustered server the frames are also persisted in the workflow
  stream store, so reattach, same-`turnKey` retry and approval resume work
  through any replica and after a restart. A recovered model call emits a
  `reset` frame telling the client which partial deltas to discard before
  its replacement text. Persistence batches at most every 250 ms (up to
  four inserts/s per active streaming turn) and stops retaining deltas past
  4 MiB while still retaining terminal frames. The first delta of each
  model step is checkpointed immediately so an acknowledged partial can
  always be reset after a crash. Tune it with
  `ZoryaAgents({ streaming: { persist: { flushMs, flushBytes, maxBytes } } })`.
  Set `persist: false` for the old process-local behaviour; then route the
  stream endpoints by thread id if cross-replica reattach is required.
  The local fast path still keeps frames for 5 minutes after the turn ends,
  up to 4 MiB per turn and 64 MiB across kept turns (the oldest finished
  turns go first; an unavailable cursor answers `replay_unavailable`, a
  local client behind the buffer `slow_consumer`). A single instance may
  set `persist: true` to make reattach survive its own restart.
- **Images and files.** `task` is a string or a list of up to 16 content
  parts: `{ type: "text", text }`, `{ type: "image", source, alt? }` and
  `{ type: "file", source, filename? }`, where `source` is
  `{ type: "base64", mediaType, data }` or `{ type: "url", url, mediaType? }`
  (`ContentPartSchema` from `@promin/agent`). Malformed parts answer 400
  `invalid_task`. The parts are stored in the thread and returned by
  `GET .../messages` as sent; the dashboard chat attaches images and PDFs
  and shows them in the history. Whether the agent's model accepts a part
  is up to its adapter, which fails the turn with `UnsupportedContentError`
  rather than drop it.

  ```json
  {
    "namespaceId": "acme",
    "resourceId": "alice",
    "task": [
      { "type": "text", "text": "What does this receipt total?" },
      {
        "type": "image",
        "source": { "type": "base64", "mediaType": "image/png", "data": "iVBORw0KGgo..." }
      }
    ]
  }
  ```

- **Input caps.** A `task` with more than 100,000 characters of text, or
  more than 10 MiB of inline image and file bytes, answers 413
  `task_too_large`; a thread title longer than 200 characters 400
  `title_too_long`. The turn routes (`/chat` included) accept bodies up to
  `maxAgentTaskBodySize` (16 MiB) to leave room for the base64. With a
  blob store, upload large attachments first and send `blob` parts (see
  [Chat attachments](#chat-attachments)).
- **Trace.** `GET .../trace` shows each turn the engine ran with its timing:
  think, approval and tool spans with durations, token usage and the finish
  reason (stamped on the turn's final assistant message). The response also
  includes branch ancestry when the thread was forked.
- **Branching.** `POST /api/agents/:id/threads/:threadId/fork` with
  `{ namespaceId, resourceId | ownerId, newThreadId, atSeq? }` snapshots an
  owned thread at a retained message sequence (`atSeq` defaults to its head).
  The new thread has its own transcript and lifecycle, with
  `branchParentThreadId`, `branchAtSeq` and `branchDepth` stored in durable
  metadata. `GET .../lineage` returns its parent and direct children within
  the caller's resource. A head fork copies working memory and thread
  facts whole, retired history, supersession chains, timestamps and confidence
  included (entity relations are resource-scoped and shared, not copied); an earlier fork clears these derived values because they may include
  later information. Compaction episodes whose source range ends by the
  branch point are copied. The fork holds the parent's turn lease and refuses
  a pending approval. `LocalAgent.forkThread` exposes the same operation to
  library callers with a configured `MemoryStore`.
- **Approvals.** A turn suspended on a tool approval is recorded in a
  `PendingApprovalStore`. Pass the same durable instance to both
  `new ZoryaAgents({ approvals })` and `resolveLocalAgent({ approvals })`
  in `resolve` — `createSqliteZoryaStack` provides `pendingApprovalStore`;
  `PostgresPendingApprovalStore` is the Postgres one.
  `GET /api/agents/:id/threads/:threadId/approvals` lists the thread's pending
  approvals (the chat shows the approval prompt again after a reload);
  `POST .../approve` decides one by exact thread and tool-call id (404
  `approval_not_found`), records the approver (the request's `ownerId`, else
  `resourceId`), and streams the resumed turn (an approval sent before the
  turn suspended waits for it; `approval_not_ready` asks to retry). A send on
  a thread whose turn waits for approval answers 409 `approval_pending`; a
  non-stream send whose turn suspends answers 202 `{ suspended: true,
approvals }`. An agent turn's approval is never delivered as a plain signal:
  `POST /api/runs/:id/signal` and signal-token minting answer 409
  `agent_approval` for it, and `/api/signals` marks it with `agentThread` —
  only the agent route records the approver, keeps the thread in order and
  resumes the turn.
- **Retained subagents.** Configure `RetainedSubagents({ agents, workflows,
memory, canDelegate })` and pass it to
  `ZoryaServer.builder().retainedSubagents(retained)`. `canDelegate` is the
  host's explicit parent-to-child capability policy; depth (default 3) and
  concurrent children per parent (default 8) are bounded. Spawn with
  `POST /api/agents/:id/threads/:threadId/children` and
  `{ namespaceId, resourceId | ownerId, agentId, task, childId? }`. The route
  returns a durable handle (202) after admission, while a workflow runs the
  child under a pinned recipe version. `GET .../children` lists handles;
  `GET .../children/:childId/messages` reads its inbox and transcript;
  `POST .../children/:childId/messages` delivers `{ task, mode?, messageId? }`;
  `POST .../stop` cancels and `DELETE .../:childId` removes its threads.
  `queued` and `follow-up` messages run in sequence after the current turn.
  `canDelegate(parentId, childId, { parent, scope })` also receives the
  caller's scope, and the spawn route runs `authorizeScope` for the child
  agent. The worker polls its inbox by sequence (`pollIntervalMs`, default
  60s), so a lost wake signal delays a message instead of stalling the
  mailbox. A failed turn is recorded under `outcomes` (as are `superseded`
  messages) and the child keeps running. A child with no message for
  `idleTtlMs` (default 1h), or after `maxIterations` journal iterations
  (default 1000), completes and stops counting against the child limit; spawn
  a new `childId` to continue. `DELETE` hides the child. The child limit is
  serialized per parent within a process; use `turnGate` across processes.
  `steer` supersedes pending queued messages and interrupts a turn that is
  already running: while a child turn runs, the worker checks its inbox every
  `steerPollMs` (default 250ms) and aborts the turn through the turn's abort
  signal when a later `steer` has arrived. The abandoned turn ends with
  `cancelled` (the in-flight model call is aborted; a tool call already
  running finishes unless the tool honors its `ctx.signal`), its outcome is
  recorded as `interrupted`, and the steer then runs as the next turn on the
  same thread, which keeps the partial transcript. `queued` and `follow-up`
  never interrupt; they wait for the running turn.
  **Budgets.** Pass `budgets` (the host's `AgentBudgets`: one `UsageLedger`,
  thread and namespace limits) so a child's spend counts toward its parent:
  each child turn is admitted with `admitTurn` against the parent thread's
  standing (a refused turn is a `failed` outcome and the child keeps
  running), and its spend (read from the turn workflow's `spend`, cost
  included) is recorded in the ledger under the parent thread, so it counts
  toward the parent's thread budget and the namespace window. Resolve child
  agents without their own ledger, or the namespace window counts the spend
  twice. A turn that fails is charged too: with no result, its spend is
  summed from the model calls its journal recorded (tool and sub-agent spend
  of a failed turn is not counted). A turn is capped only by its own recipe `budget`: admission is
  checked at turn start, so a thread budget can be overshot by the turns in
  flight. `childBudget` (a `WorkflowBudget`) caps each child's lifetime
  spend through `ctx.reportUsage`; crossing it fails the child run (status
  `failed`, later messages answer 409). `listChildAgents` returns each
  child's `usage` when the store lists step rows.
  **Model-callable tools.** `retainedSubagentTools(retained)` returns
  `spawn_subagent`, `message_subagent`, `list_subagents`, `read_subagent` and
  `stop_subagent` for `resolveLocalAgent({ tools })`; list
  `RETAINED_SUBAGENT_TOOL_NAMES` in the recipes that may delegate. Each call
  acts on the calling turn's own thread (`ctx.scope`: namespace, resource,
  thread and agent id, all required), so a model reaches only its own
  children, and spawning goes through `spawnAgent`: `canDelegate`, depth and
  child limits and the parent's `budgets` apply, and a refusal reaches the
  model as a tool error. `message_subagent` dedupes on the tool call id;
  `spawn_subagent` is not re-run after a crash (the model is told the
  outcome is unknown and checks `list_subagents`). `read_subagent` returns
  per-message outcomes and the last N transcript messages, truncated.
  `retained-subagents-postgres.test.ts` runs the whole path (spawn, steer,
  restart, list, read, delete) on a real Postgres container, where jsonb
  reorders keys; it needs Docker.
  The mailbox lives in `MemoryStore` and the worker in `WorkflowStorage`;
  startup reconciles mailbox writes whose wake signal was lost in a crash.
  Configure durable stores and the LocalWorkflows signal scanner for restart
  recovery. Child ids and thread ownership are checked within the caller's
  namespace and resource on every route.
- **Budgets.** A recipe's `backend.budget` caps what one turn spends, its
  sub-agents included (see [Budgets in `@promin/agent`](../agent/README.md#budgets));
  a turn that runs out ends with finishReason `budget_exceeded`. Cost limits
  price the recipe's model with `resolveLocalAgent({ costs })`
  (`catalogCostRegistry(models)` reads the catalog items' `pricing`).
  `ZoryaAgents({ budgets: { ledger, thread, namespace } })` adds a
  cumulative per-thread budget and a rolling per-namespace one: a turn on a
  thread or namespace that used a limit up answers 429 `budget_exceeded`
  (`scope`, `dimension`, `limit`, `used`) before it runs, and committed turns
  record their spend in `ledger` once per turn (`createSqliteZoryaStack`
  provides `usageLedger`; `PostgresUsageLedger` is the Postgres one).
  `GET /api/agents/:id/threads/:threadId/usage` shows the thread's and its
  namespace's spend against the limits (the chat header shows it), and
  `GET /api/agents/_usage?namespaceId=` the namespace's. A cost budget on a
  model with no price answers 400 `model_unpriced`. A DAG run takes a
  `budget` shared between its nodes (`POST /api/dags/:id/run`); with
  `budgets` it is admitted against its namespace's budget (429 when used up,
  else capped by what is left) and records its nodes' spend under the run id.
- **Webhooks.** A delivery's claim records its scope and task durably before
  the agent runs, and the agent turn runs under a run id derived from the
  delivery and its attempt (`webhookRunId`). The delivery is marked done after
  the turn finished. A dispatcher that dies mid-turn leaves the delivery
  unfinished; `WebhookDeliveryRecovery` (started with the server, every
  `recoveryIntervalMs`, default 60 s) or the sender's retry claims it once the
  dead claim lapses and runs it under the same run id, so the turn continues
  from its journal: a delivery is neither dropped nor run twice. A turn still
  locked by another dispatcher leaves the delivery unfinished (409
  `delivery_in_progress` to the sender) rather than failing it. A failed
  dispatch answers 500 and the sender's retry runs as the next attempt.

### Chat UIs

Two ways to put a chat UI on an agent:

- **The typed client.** `ZoryaChatClient` from `@promin/zorya-client/chat`
  wraps the thread routes above for browser, Node and Bun code: threads,
  paged messages, streamed turns as typed events with reconnect, approvals,
  cancel, and typed errors. See the `@promin/zorya-client` README.
- **The AI SDK.** `POST /api/agents/:id/chat` speaks the AI SDK UI message
  stream protocol (v1), so `useChat` and the framework-agnostic `Chat` work
  against it with `DefaultChatTransport`.

The chat endpoint takes the transport's body, `{ id, messages, trigger,
messageId }`, plus the scope fields (`namespaceId`, `resourceId | ownerId`)
that the transport's `body` option adds. The chat `id` is the thread id.
Zorya keeps the thread's history, so only the last message is read; a
transport can send it alone as `message` (`prepareSendMessagesRequest`).
A user message's text and file parts become the turn's task (a `data:` URL
is sent inline, an `http(s)` URL by reference), and its id becomes the turn
key, so a retried request attaches to the turn it started. The turn runs
through the same code path as `POST .../threads/:threadId/stream`: scope,
ownership, the turn gate, approval and budget refusals, detach and
cross-replica replay behave the same, and a refusal before the stream starts
is the same JSON error (`409 approval_pending`, `409 turn_in_progress`,
`429 budget_exceeded`, …).

The answer is SSE with the `x-vercel-ai-ui-message-stream: v1` header (and
`x-thread-id`, `x-turn-id`). Each turn frame becomes UI message chunks:

| Turn frame           | UI message chunks                                                                                               |
| -------------------- | --------------------------------------------------------------------------------------------------------------- |
| `thread`             | `start` (`messageId` is the turn id; `messageMetadata: { threadId, turnId }`)                                   |
| text delta           | `start-step` (first in a step), `text-start` (first in a text block), `text-delta`                              |
| `tool-call`          | `tool-input-available` (in the model call's step)                                                               |
| `approval-requested` | `tool-input-available` for the gated call                                                                       |
| `tool-result`        | `tool-output-available` (JSON results parsed), or `tool-output-error` when the tool failed                      |
| model step end       | `text-end`; the next text closes the step (`finish-step`) and opens a new one                                   |
| `reset`              | `reset-step`                                                                                                    |
| `suspended`          | `finish-step`, a `data-approval-required` part (`{ threadId, turnId, approvals }`), `finish` (`tool-calls`)     |
| `finish`             | `finish-step`, `finish` with the mapped reason and `messageMetadata: { threadId, turnId, finishReason, usage }` |
| `error`              | `error` (`errorText`), then `finish` (`error`)                                                                  |

Every stream ends with `data: [DONE]`. A turn's finish reason maps to the
protocol's: `stop` → `stop`, `tool_use` → `tool-calls`, `length` →
`length`, `cancelled` → `interrupted`, `error` → `error`, the rest →
`other` (the turn's own reason stays in the metadata).

**Approvals.** A turn that waits for a tool approval ends its stream with
the `data-approval-required` part. The app decides each approval through
`POST .../threads/:threadId/approve` (or `ZoryaChatClient.approve`), which
checks the approver's permission and resumes the turn, then calls
`sendMessage()` with no message: the request's last message is then the
assistant message, and the endpoint streams the resumed turn into it (same
message id; the approval part is cleared, the waiting tool part gets its
output). Before the decision the same request answers with the pending
approvals again; when nothing waits it answers an empty message.

**Limits.** `trigger: "regenerate-message"` answers 400
`regenerate_unsupported` (the history is on the server; send a new
message). The chat's `stop()` only detaches: the turn runs on and commits;
cancel it with `POST .../threads/:threadId/cancel`. There is no
stream-resume route for the transport (`resume: true`); after a reload,
read the thread's messages, or reattach with `ZoryaChatClient.resumeTurn`.

Runnable examples in `examples/chat/`: `chat-demo-server.ts` (an agent on a
scripted model with an approval-gated tool; `bun run demo:chat`),
`typed-client.ts` (`bun run demo:chat-client`) and `ai-sdk-chat.ts`, the AI
SDK's chat without a UI framework (`bun run demo:chat-ai-sdk`).

### Chat attachments

With `blobs` set, chat attachments live in a `BlobStore` instead of in the
thread's rows and the turn's workflow journal. Give the same store to the
server and to `resolveLocalAgent({ blobs })`:

```ts
const blobs = stack.blobStore; // or new FileSystemBlobStore({ root }), S3BlobStore, PostgresBlobStore
const agents = new ZoryaAgents({
  registry,
  memory,
  resolve: (recipe) => resolveLocalAgent(recipe, { runner, memory, llm, tools, blobs }),
});
const server = ZoryaServer.builder().workflows(workflows).agents(agents).blobs(blobs).build();
```

- **Upload.** `POST /api/blobs?namespaceId=<ns>` with the bytes as the raw
  body and their media type as `Content-Type` answers 201 with the blob's
  info, `{ ref, mediaType, size, createdAt }`. The ref is the SHA-256 of
  the bytes, so the same bytes give the same ref. Send it in a turn as a
  `blob` part: `{ type: "image", source: { type: "blob", ref, mediaType } }`.
  It needs the right to send a chat turn in the namespace (`thread:send`,
  plus the `authorizeScope` hook), and a registered, active namespace when
  `namespaces` is set. Bodies are capped by `maxBlobUploadBytes` (413).
- **Download.** `GET /api/blobs/:ref?namespaceId=<ns>` (and `HEAD`) needs
  `thread:read` in the namespace. A ref resolves only in the namespace it
  was stored in: another namespace's ref, like an unknown one, answers 404;
  a malformed ref 400. Responses carry `ETag: "<ref>"`, `Cache-Control:
private, max-age=31536000, immutable`, `X-Content-Type-Options: nosniff`
  and `Content-Security-Policy: sandbox; default-src 'none'`; anything but
  a PNG, JPEG, GIF or WebP image (SVG included) is sent with
  `Content-Disposition: attachment`.
- **Inline media.** A LocalAgent given `blobs` moves inline base64 images
  and files of 8 KiB or more (`blobOffloadMinBytes`) of a turn's task into
  the store, under the turn's namespace, before the turn starts; the thread
  keeps `blob` parts. So the `/chat` route's `data:` URLs and inline parts
  sent to the thread routes end up as blobs too. Blob parts are read back
  to bytes just before each model call.
- **Dashboard.** The chat composer uploads attachments to `/api/blobs` and
  sends `blob` parts (inline parts when the server has no store); images
  and files in a thread are fetched with the dashboard's credentials.

### Agent knowledge (RAG)

Local agent recipes bind retrievers by id in `backend.knowledge` (see
[Retrieval in `@promin/agent`](../agent/README.md#retrieval-rag)). The host
owns the retrievers: pass a `RetrieverRegistry` as `ZoryaAgents.retrievers`
and the same registry to `resolveLocalAgent({ retrievers })` in `resolve`.

```ts
const retrievers = new InMemoryRetrieverRegistry([
  {
    id: "docs",
    retriever: docsRetriever,
    description: "Product docs",
    tags: ["public"],
  },
]);
const agents = new ZoryaAgents({
  registry,
  approvals,
  retrievers,
  resolve: (recipe) => resolveLocalAgent(recipe, { runner, llm, tools, retrievers, approvals }),
});
```

`GET /api/agents/_catalog/retrievers?namespaceId=` lists the ids,
descriptions, tags and metadata (never the retriever) of the global rows plus
that namespace's knowledge bases (each with its `namespaceId`), asking
`authorizeScope` for the namespace; without `namespaceId` it lists the global
rows only, and without a registry an empty list. The agent editor's **Knowledge / RAG** section adds bindings from
that catalog (or by manual id), sets each binding's mode (`tool`, `context`,
`tool + context`), tool name and description, top K, chunk-size cap and
whether sources and scores are shown, and warns about ids the catalog does not
list. The search tools a binding adds appear among the agent's system tools.
Recipe writes validate `backend.knowledge`: unique ids, a known mode, and a
tool name of letters, digits, `_` or `-`.

### Agent MCP servers

The operator defines the MCP servers recipes may attach with
`ZoryaMcpServers` (`ZoryaServerConfig.mcp`, builder `.mcp()`); stdio servers
can come only from this allowlist, since their command, args, env and cwd run
on the host. Use the same instance's `loadTools` in `agents.resolve`:

```ts
import { ZoryaMcpServers, parseMcpServersConfig } from "@promin/zorya";

const mcp = new ZoryaMcpServers({
  servers: parseMcpServersConfig(JSON.parse(await Bun.file("mcp-servers.json").text())),
  recipeHttpServers: false, // default; true lets recipes name public http endpoints
  secrets, // allowlisted servers' credentialRefs resolve here, per tenant
  resolveOAuthProvider: async ({ providerRef, namespaceId, resourceId }) =>
    oauthProviders.forScope({ providerRef, namespaceId, resourceId }),
});
const agents = new ZoryaAgents({
  registry,
  approvals,
  resolve: async (recipe, scope) =>
    resolveLocalAgent(recipe, {
      runner,
      llm,
      tools,
      approvals,
      mcpTools: await mcp.loadTools({ recipe, scope }),
    }),
});
const server = ZoryaServer.builder().workflows(workflows).agents(agents).mcp(mcp).build();
```

A recipe's `backend.mcpServers` holds `{ server: "<allowlisted name>", tools? }`
or — when `recipeHttpServers` is on — `{ name, transport: "http", url, tools? }`
entries and nothing else: a command, env, header or credential is a 400
`invalid_backend`, a name outside the allowlist, a recipe http entry the host
doesn't accept (or any entry when `mcp` is not configured) a 400
`invalid_mcp_servers`. Only allowlisted servers get credentials: a recipe is
not owned by the tenants that invoke it, so a URL it chose never receives
their secrets. Every tool of an attached server joins the agent as
`<server>__<tool>`; `tools` narrows them. MCP tools ask for approval unless
the operator set `requireApproval: false` on that server (recipe http
endpoints always ask), and their output reaches the model as untrusted
reference data. Http servers go through the outbound policy (public addresses,
pinned DNS, capped responses). Clients are pooled per server config, tenant
namespace and credential, replaced when they die, and closed on `stop()`.
`loadTools` refuses a call without a scope and gives up after `loadTimeoutMs`
(default 30 s).

Allowlisted HTTP entries may use `oauthProviderRef` instead of
`credentialRef`. The host's `resolveOAuthProvider` callback returns an MCP SDK
OAuth provider for the complete caller scope, keeping tokens isolated between
namespaces and resources. `await mcp.serverHandle({ server, scope })` returns
the allowlisted, credential-resolved handle for non-tool use. It supports
`listResources`, `listResourceTemplates`, `readResource`, `listPrompts`, and
`getPrompt`; all use the same scoped connection, deadline, concurrency limit,
and outbound policy as tool calls.
After an interactive provider redirects back, call
`mcp.completeOAuth({ server, scope, authorizationCode })` with the exact scope
that began authorization, then retry the request. Zorya resolves the same
scoped provider and exchanges the code without exposing the transport.
The callback must validate OAuth `state` for that session before calling this
method. Exchange requests use the MCP outbound policy, response cap and load
timeout; pass `signal` to cancel a closing request.

`GET /api/agents/_catalog/tools` lists the allowlisted servers' tools (source,
MCP tool name, transport, approval, idempotency) and reports servers it could
not list in `errors` as a code and a fixed message (the detail goes to the
server log); the Tools page shows both. `GET /api/agents/_catalog/mcp-servers`
lists the allowlist for the agent editor's **MCP servers** section (name,
description, transport, trust, tools — never the command, args, env, url,
headers or credential name). See [DEPLOYMENT.md](./DEPLOYMENT.md#mcp-servers)
for the allowlist file.

### MCP endpoints

`ZoryaMcpEndpoints` (`ZoryaServerConfig.mcpEndpoints`, builder
`.mcpEndpoints()`) publishes this server's tools, agents and workflows to MCP
clients. A tenant connects at `/ns/<namespace>/mcp/<id>`, an operator at
`/mcp/<id>` (MCP Streamable HTTP, stateless, POST only). An endpoint's `tools`
are bindings (see the `@promin/agent` README for the shapes):

```ts
const mcpEndpoints = new ZoryaMcpEndpoints({
  registry, // InMemory…, SqliteMcpEndpointRegistry, PostgresMcpEndpointRegistry
  tools: [toolRegistry], // shared tools endpoints name
  endpoints: [
    McpEndpoint.builder("ops").tool("listWorkflows").agent("triage").workflow("etl").build(),
  ],
  scan: { root: "./mcp" }, // file-defined endpoints
  agentWaitMs: 300_000, // how long an agent tool waits for the turn's reply
  maxWorkflowWaitMs: 60_000, // cap on a workflow tool's waitMs
  workflowInputSchema: ({ workflow }) => schemas[workflow] ?? null,
});
const server = ZoryaServer.builder()
  .workflows(workflows)
  .agents(agents)
  .mcpEndpoints(mcpEndpoints)
  .build();
```

- **Agents**: an agent binding is one tool, `{ message, threadId? }`. Each
  call is a thread turn run the way `POST /api/agents/:id/threads/:threadId`
  runs it: the security policy's `thread:send`, `authorizeScope` with the
  agent id (so a tenant endpoint lists and runs only the agents its namespace
  may use), the kill switch, budgets and the turn lease. The thread lives in
  the endpoint's namespace and belongs to the `X-Zorya-Resource` caller;
  without that header, or on the global `/mcp/<id>` path, the call fails. A
  turn that stops on an approval answers `awaiting_approval` with the
  approval ids; decide them with `POST /api/agents/:id/threads/:threadId/approve`
  (approvals are not decided over MCP).
- **Workflows**: a workflow binding is two tools. `<name>` starts a run,
  checked against `run:trigger` in the endpoint's namespace, where the run
  lands; it is recorded with `runSource: "api"` and `runSourceId:
"mcp:<endpoint id>"`, and its starter is the caller. `<name>_status` reads a
  run (`run:read`), and only a run of that workflow in the caller's namespace:
  anything else reads as not found. The start tool's `input` follows the
  schema `workflowInputSchema` returns, else the workflow builder's input
  schema, else any JSON object, and is validated before the run starts.
- **Waiting**: `waitMs` (capped by `maxWorkflowWaitMs`) makes a workflow tool
  wait for the run to end; an agent tool waits up to `agentWaitMs` and then
  answers `running`. A wait ends when the MCP request is aborted or its time
  is up, and only the wait: the turn or run is durable and continues. Read it
  later with `<name>_status` or another message on the thread.

`GET /api/mcp-endpoints/_catalog` lists what an endpoint may expose: shared
tools, each endpoint's own tools, registered agents (id, version,
description, enabled) and workflows. `GET /api/mcp-endpoints/:id/tools`
previews the tools a version exposes (name, kind, the bound tool, agent or
workflow) and the bindings it skips, with a code. The dashboard's **MCP
endpoints** editor picks tools, agents and workflows from the catalog and sets
each binding's name, description and (for agents and workflows) a version pin.

### Managed knowledge bases

`ZoryaKnowledgeBases` lets operators create knowledge bases and fill them
from the dashboard's **Knowledge** page. A base lives in a namespace: ids are
unique per namespace, and an agent binds the bases of the namespace it runs
in. Each base is a retriever registered under its namespace and id in a
`RetrieverRegistry`; pass that registry to `ZoryaAgents` and the resolver
(with the request's `namespaceId`) so recipes bind the bases by id.

```ts
import { ZoryaKnowledgeBases, createUrlKnowledgeSourceAdapter } from "@promin/zorya";
import { SqliteKnowledgeBaseStore } from "@promin/sqlite/agent";

const knowledgeBases = new ZoryaKnowledgeBases({
  store: SqliteKnowledgeBaseStore.make({ db }), // or PostgresKnowledgeBaseStore
  embeddings, // optional: cosine ranking instead of keyword overlap
  sourceAdapters: [createUrlKnowledgeSourceAdapter()],
  seed: [
    {
      namespaceId: "acme",
      id: "handbook",
      description: "Org handbook",
      documents,
    },
  ],
});
const retrievers = knowledgeBases.registry;
const agents = new ZoryaAgents({
  registry,
  approvals,
  retrievers,
  // The registry re-reads the store for a base another replica created.
  resolve: (recipe, scope) =>
    resolveLocalAgent(recipe, {
      runner,
      llm,
      tools,
      approvals,
      retrievers,
      ...(scope?.namespaceId !== undefined && {
        namespaceId: scope.namespaceId,
      }),
    }),
});
const server = new ZoryaServer({ workflows, agents, knowledgeBases, apiKeys });
```

The store (`InMemoryKnowledgeBaseStore`, `SqliteKnowledgeBaseStore`,
`PostgresKnowledgeBaseStore`; conformance suite `knowledgeBaseStoreTestSuite`)
keeps each base and every source's text and ingestion state, so a base
survives restarts and the recipes binding it keep resolving. By default each
base is an `InMemoryRetriever` each process builds from the stored text.
For a durable index pass a factory, for example one pgvector table per base:

```ts
new ZoryaKnowledgeBases({
  store,
  retrievers: {
    durable: true, // chunks are shared; nothing is re-ingested at start
    create: async ({ base, chunker }) => {
      const retriever = new PgVectorRetriever({
        db,
        embeddings,
        dimensions: 1536,
        chunker,
        tableName: `kb_${`${base.namespaceId}_${base.id}`.replace(/[^A-Za-z0-9_]/g, "_")}`,
      });
      await retriever.ensureSchema({ createExtension: true });
      return retriever;
    },
  },
});
```

Ingestion (chunk, embed, store) runs in the background. Adding, importing or
re-indexing a source stores it as `pending` and answers `202` with the queued
source(s) and a `Location` of the base's source listing. A worker loop claims
pending sources from the store (`ingestion.concurrency`, default 2, per
process) and records each outcome: `ready`, or
`failed` with the reason (the base reports `degraded`) until it is re-indexed
from its stored text or removed; while sources wait the base reports
`ingesting`, and a re-ingested source keeps its previous chunks searchable
until the new version is indexed. The queue is the store's rows, so it
survives restarts: pending sources are picked up again, a worker restarting
under the same `ingestion.workerId` resumes its interrupted ingestions at once,
and any other worker takes over a claim older than `ingestion.staleAfterMs`
(default 10 minutes, measured on the store's clock — the database server's for
Postgres); a worker renews its claim every third of that while it embeds, so a
long ingestion is never taken over. Embedding runs outside the base's write
lock, so edits and resolves of the base go on meanwhile. Chunks carry their
source version: a new version is indexed beside the old one, and an ingestion
whose outcome the store refuses (the source was rewritten or removed meanwhile,
maybe on another replica) deletes exactly the chunks it wrote. The worker also polls every `ingestion.pollIntervalMs` (default
2 s) for sources other processes queued. `drain()` waits until every queued
source is ingested (tests, scripts). A source's text is bounded by the
server's request body limit and by `maxSourceCharacters` (default 2,000,000).

Source adapters load documents server-side and are opt-in.
`createUrlKnowledgeSourceAdapter` fetches public http(s) pages only by default
(an `OutboundPolicy` from `@promin/agent`, checked on every redirect hop, and the
connection goes to the address the check resolved, so DNS rebinding cannot
redirect it),
caps the body (2 MiB) and the time (15 s), refuses binary content and reduces
HTML to text. `createFileKnowledgeSourceAdapter({ root })` reads text files
under `root` only. Implement `KnowledgeSourceAdapter` for other sources.

| Route                                                          |                                                                                                                                 |
| -------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------- |
| `GET/POST /api/knowledge-bases`                                | list, create (409 when the id is taken, also by a host-wired retriever)                                                         |
| `GET /api/knowledge-bases/_adapters`                           | import kinds the server accepts                                                                                                 |
| `GET/PATCH/DELETE /api/knowledge-bases/:id`                    | read, edit description / tags / metadata, delete (409 `knowledge_base_in_use` while a recipe binds it; `?force=true` overrides) |
| `GET/POST /api/knowledge-bases/:id/sources`                    | list sources (without text) with their status; queue `{ id, text, title?, uri?, mimeType?, tags?, metadata? }` (202)            |
| `POST /api/knowledge-bases/:id/sources/import`                 | load through an adapter and queue: `{ kind, config }` (202)                                                                     |
| `POST /api/knowledge-bases/:id/sources/:sourceId/reindex`      | queue a stored source again (202)                                                                                               |
| `DELETE /api/knowledge-bases/:id/sources/:sourceId`            | drop a source and its chunks                                                                                                    |
| `GET /api/knowledge-bases/:id/chunks?sourceId=&limit=&offset=` | chunk inspection                                                                                                                |
| `POST /api/knowledge-bases/:id/search`                         | `{ query, topK?, tags?, metadata?, maxChunkCharacters? }`; 502 `search_failed` when the retriever throws                        |

Every route but `_adapters` takes `?namespaceId=` and acts on that
namespace's bases only. With the agents service's `authorizeScope` the caller
must be allowed the namespace (403 `scope_forbidden`); with a namespace
registry, writes need the namespace registered and active (404
`namespace_not_found`, 409 `namespace_archived`), while reads and deletes do
not, so an archived namespace's bases can be cleaned up.

Replicas may share one store. A base missing locally is re-read from the store
before answering not-found (and `registry.resolve`, which `resolveLocalAgent`
uses, does it for a resolve), reads
re-read the base they show, and every `refreshIntervalMs` (default 15 s; 0
turns it off) the whole store is re-read, so bases, sources and deletions
made on one replica reach the others' registries without a restart. With the
default in-memory retriever each replica indexes the ready sources itself;
a durable retriever shares one index.

### Evals

`ZoryaEvals` runs [`@promin/evals`](../evals/README.md) suites against agent
recipe versions from the dashboard's Evals page or `/api/evals/*`:

```ts
const evals = new ZoryaEvals({
  suites: stack.evalSuiteRegistry, // a VersionedRegistry of eval suites
  gates: stack.evalGateRegistry, // promotion gates, keyed by agent id
  runs: stack.evalRunStore, // run history, written case by case
  datasets: stack.evalDatasetStore,
  workflows, // the LocalWorkflows the server mounts
  agents,
  seed: [mySuite], // registered (and promoted) at start
});
ZoryaServer.builder().workflows(workflows).agents(agents).evals(evals);
```

- **Suites** are versioned like recipes: `POST /api/evals/suites` creates one,
  `PATCH` (with `If-Match`) adds a version (`publish: false` keeps a draft),
  `/:id/promote` makes a version active. A suite is a dataset (inline, or a
  stored dataset; `jsonl` paths are refused over HTTP) plus scorers
  (`exactMatch`, `regexMatch`, `jsonMatch`, `toolTrajectory`, `budget`,
  `retrievalRecall`, `setMatch`, `llmJudge` with `judges`) and run knobs
  (`samplesPerCase`, `concurrency` capped by `maxConcurrency`,
  `passThreshold`, `caseTimeoutMs`, `idempotentCases`, `allowedTools`). A
  `stored` dataset is read by name when a run starts: a suite version does
  not pin the stored cases, so editing the dataset changes what later runs
  of the same suite version measure.
- **Runs**: `POST /api/evals/runs { suiteId, agentId, agentVersion?,
namespaceId, resourceId? }` answers 202 with a `runId`. Any agent version
  can be measured, drafts included. A run is a run of the internal
  `eval-run` workflow: each case is journaled, so after a restart orphan
  recovery resumes the run without re-running finished cases. Case results
  land in the run store as each case finishes; poll
  `GET /api/evals/runs/:runId` for progress. A run whose workflow ended some
  other way (cancelled, marked failed, swept) is reconciled to `cancelled` /
  `failed` when read. `POST .../cancel` stops one.
- **What a run can touch.** Cases run as one-shot invocations of the agent in
  the run's scope: they read that namespace's facts, knowledge bases and
  BYOK credentials and spend its budget, and their tools run for real. The
  resource defaults to one of the run's own (`eval-<runId>`). Approval-gated
  tool calls are refused (nobody can approve inside a run), and a suite's
  `allowedTools` narrows the tools further. A case a restart cut short is
  recorded as failed (`interrupted`) rather than run a second time, unless
  the suite sets `idempotentCases: true`.
- **Compare**: `GET /api/evals/compare?baseline=<runId>&candidate=<runId>` diffs
  two runs case by case (e.g. the active version against a draft).
- **Operator feedback** (when `datasets` is configured; the Trace view hides
  its rating controls when the server answers 404): rate a completed turn with
  `POST /api/agents/:id/threads/:threadId/feedback`, body `{ namespaceId,
resourceId | ownerId, workflowId, rating: "positive" | "negative", comment?,
expected? }`. The gateway checks thread ownership and that the workflow id is
  in that thread's trace. A turn has one case: rating again replaces the earlier
  rating (the identical rating is a no-op 201), and the regression dataset
  follows the latest rating, holding a case only while it is negative with an
  `expected` answer. The two writes are separate; repeat the request to heal a
  failure between them. Each case keeps the earlier messages of the thread in
  `metadata.messages` (last 40 messages / 60k characters, cut at a user
  message; `historyTruncated` says so) and is tagged `depends-on-history`;
  `agentTarget` replays `metadata.messages` before the input, so a turn from
  mid-conversation runs with its context. Tool results from earlier turns are
  replayed as text, not re-executed. `DELETE
.../feedback?namespaceId=...&resourceId=...&workflowId=...` removes the
  turn's case from both datasets (idempotent). The POST response names both
  dataset ids; `GET .../feedback` lists this thread's ratings, and
  `GET /api/agents/:id/feedback?namespaceId=...&resourceId=...` gives daily
  counts and a rising negative-rate alert (at least five ratings in each of the
  last two seven-day windows and a rise of 20 points). Each dataset is one row
  rewritten per write and read whole for the trend, so it suits hundreds, not
  millions, of ratings per resource.
  Create a suite with `{ dataset: { kind: "stored", datasetId:
regressionDatasetId }, scorers: [{ kind: "exactMatch" }] }`, run it against
  active and candidate recipe versions, then use `/api/evals/compare` and a
  promotion gate. The stored regression dataset grows as operators add cases;
  snapshot it to a fixed dataset before using strict comparisons or gates.
  Writing and deleting feedback needs `{ kind: "operator", resource:
"agent-feedback" }` from `authorizeScope` (403 otherwise): `expected`
  answers come from the caller and become pass criteria, so grant it to
  operators, not end users. Without the hook any caller that passed server
  auth can write feedback. Feedback and regression dataset ids embed the
  namespace, and a run refuses (400 `invalid_suite`) a suite that reads a
  feedback dataset of another namespace.
  **Breaking for custom stores:** `EvalDatasetStore` gains required
  `appendCase` (resolves `false` when the id is taken), `replaceCase` and
  `deleteCase`; external implementers must add them (the Postgres, SQLite and
  in-memory stores do).
- **Authorization** (with `ZoryaAgents.authorizeScope`): starting a run checks
  the caller's scope for the agent like an invocation; reading, cancelling
  and comparing a run checks the scope it ran in (otherwise 404);
  `GET /api/evals/runs` needs `?namespaceId=` the caller may act in. Suite
  writes need `{ kind: "operator", resource: "eval-suite" }` and gate writes
  `{ kind: "operator", resource: "eval-gate" }`: either could weaken what a
  promotion must pass.
- **Promotion gates**: `PUT /api/evals/gates/:agentId { suiteId, minScore,
suiteVersion?, scorerId? }`. While an enabled gate is set, a version of that
  agent becomes active only if the NEWEST completed run of the gate's suite
  version on that agent version scored at least `minScore` (case pass rate,
  or the scorer's mean value). Without `suiteVersion` the suite's version
  that is active when the gate is checked counts (the version active when
  the gate was set is recorded as `suiteVersionAtSet`, for display only); a
  run of a never-promoted suite draft never satisfies a gate. A newer
  failing run overrides an older passing one, but nothing stops re-running a
  flaky suite until it passes — keep gating suites deterministic. A refused
  version answers 409 `eval_gate_failed` with the gate, the score and the
  latest run. `overrideEvalGate: true` (`?overrideEvalGate=true` on DELETE)
  lets it through; with `authorizeScope` it needs
  `{ kind: "operator", resource: "eval-gate" }`. A gate also blocks rolling
  back to an earlier version that has no passing run, short of an override.

  Gated paths (anything that would make a version of a gated agent active):
  - `POST /api/agents/:id/promote`;
  - a publishing `PATCH /api/agents/:id` (save it with `publish: false`, run
    the suite on the draft, then promote);
  - `DELETE /api/agents/:id?version=<active>&promote=<other>`;
  - `POST /api/agents` and `POST /api/agents/:id/clone` into a gated id (a
    gate outlives the agent's versions, so deleting an agent and creating it
    again is gated too);
  - `POST /api/agents/:id/extract-role`: the rebound version is stored as a
    draft (`published: false` in the answer);
  - the agent file scan and remote-deployment re-registration: a new version
    of a gated agent is stored as a draft (a scan warning; `drafts` in the
    registration answer). `ZoryaEvals` installs this check as
    `ZoryaAgents.canAutoPromote`.

  Not gated: writes straight to the `AgentRegistry` (library code, hosts'
  own seeding) — pass `canAutoPromote` to `applyDiscoveredAgents` yourself —
  and the registry's own fallback when an active version is removed without
  naming a replacement (a remote deployment expiring, `sweepOrphanedRemoteRecipes`),
  which activates the previous or latest remaining version.

The demo registers the demo agents' suites from `examples/evals/suites.ts`.
CI runs them all offline with scripted LLMs (`bun run evals:ci`) and fails on
a score below `examples/evals/thresholds.json`.

#### Live scoring

Live scoring scores a sample of agents' production turns with the same
scorers suites use. The **Live** tab on the Evals page shows the results.

```ts
const evals = new ZoryaEvals({
  // ...suites, runs, datasets, workflows, agents
  judges: { haiku: anthropic("claude-haiku") },
  live: {
    store: stack.liveScoreStore, // a LiveScoreStore (SQLite, Postgres, in memory)
    // Named live scorers recipes may reference (ScorerSpec JSON).
    scorers: {
      latency: { kind: "budget", maxLatencyMs: 10_000 },
      strictTone: { kind: "toxicity", judgeRef: "haiku", threshold: 0.9 },
    },
    // Offer the judge pack (faithfulness, hallucination, answerRelevancy,
    // toxicity, bias, toolCallAccuracy) under its kind names.
    judge: { judgeRef: "haiku" },
  },
});
```

- **Config lives on the agent recipe**: `backend.liveScoring = { scorerRefs,
sampling?: { rate }, maxConcurrent? }`. You edit it in the agent editor's
  **Live scoring** section, and it is versioned with the recipe. Each ref
  names a scorer in the host's catalog: `live.scorers` plus, with
  `live.judge`, the six judge-pack kinds. Only reference-free scorer kinds
  are accepted, because a production turn has no expected answer. Saving a
  recipe that names an unknown ref, or saving one with `liveScoring` on a
  server without live scoring, answers 400 `invalid_live_scoring`.
  `GET /api/evals/scorers` lists the catalog (`live.refs`) along with every
  scorer kind and the host's judges and models. Remote backends and
  Designer drafts are not scored.
- **Off the request path**: the agent routes hand each one-shot invoke,
  stream and thread turn to `ZoryaLiveScoring` once they have its run. The
  turn is sampled deterministically by its workflow id, so a retried or
  replayed turn samples the same way. A sampled turn is scored after it
  settles. At most `maxConcurrent` turns per agent version (default 4) are
  scored at once, and the rest are dropped. A scorer fault goes to
  `live.onError`, never to the turn. Turns resumed after an approval, and
  scheduled turns, are not scored.
- **Judge spend**: judge scorers name a host judge (`judgeRef`) or a model
  (`model: { provider, id }`, resolved and priced through the agents'
  `ModelCatalog`). Each judge call's tokens and cost go into the agents'
  budget ledger under turn id `live-score:<runId>` in the turn's namespace.
  Scoring therefore counts against namespace budgets, and the prefix tells
  it apart from agent turns.
- **Reading scores**: `GET /api/evals/live/scores` returns records newest
  first and takes these filters: `namespaceId`, `agentId`, `agentVersion`,
  `scorerId`, `threadId`, `runId`, `from` / `to`, `passed`, `maxValue`,
  `limit`, `cursor`. `GET /api/evals/live/aggregates` returns count, mean and
  pass rate per scorer; `bucketMs` with `from` and `to` splits them into at
  most 2,000 buckets. `GET /api/evals/live/summary` compares this week with
  last week per scorer. It raises a `fail-rate-rise` alert by the same rule
  as the operator feedback trend: at least five thresholded scores each week
  and a rise of 20 points. With `authorizeScope`, every read needs a
  `namespaceId` the caller may act in, and the agent when it names one, as
  for eval runs.
- **Live tab**: per agent, it shows the week-over-week summary next to the
  operator feedback trend, a per-scorer trend over 24 hours, 7 days or 30
  days, and the recent failing scores with links to the thread and the run.
  **Add to dataset** rates the turn negative through the operator feedback
  route above, with an optional expected answer. The turn joins the agent's
  feedback dataset, and with an expected answer its regression dataset, so
  candidate-version runs replay it. One-shot invokes have no thread to rate.
  The agent page shows a one-line 7-day summary that links to the tab.
- **Retention**: with `retention` set, each sweep also deletes live scores
  sampled more than `maxAgeMs` ago (`LiveScoreStore.purge`, in batches).

### Workflow builder

The dashboard's **Builder** page composes workflows on a canvas from
activities the host registers, publishes them as versions and runs them like
any other workflow. A builder workflow is a JSON `WorkflowSchema` (the
workflow package's visual-editor IR, compiled by `compileWorkflow`), so every
schema node kind is available: activity steps, branch (a boolean condition
activity picks one of two activities), parallel, map, sleep, signal and
approval.

```ts
import { succeed } from "@spilne/perfect-core";
import { MapActivityCatalog } from "@promin/workflow";
import { ZoryaWorkflowBuilder } from "@promin/zorya";

const activities = new MapActivityCatalog([
  {
    id: "text.uppercase",
    title: "Uppercase text",
    category: "Text",
    inputSchema: { type: "string" },
    outputSchema: { type: "string" },
    factory: () => (ctx) => succeed(String(ctx.prev).toUpperCase()),
  },
]);
const workflowBuilder = new ZoryaWorkflowBuilder({
  workflows, // the LocalWorkflows layer; it needs a versionRegistry
  activities,
  store: stack.workflowSchemaStore, // or PostgresWorkflowSchemaStore; default in memory
});
ZoryaServer.builder().workflows(workflows).workflowBuilder(workflowBuilder);
```

The catalog's metadata (title, category, description, JSON Schemas for
config, input and output, default config) feeds the palette, the config forms
and the input inference; activities with a boolean output are offered as
branch conditions. The demo's library is in `examples/workflow-steps/`.

How a workflow moves from the canvas to runs:

- **Draft.** Each workflow has one draft. Every save is validated with
  `validateWorkflowSchema` and compiled against the catalog, so cycles,
  dangling dependencies, unknown activities and config an activity factory
  rejects answer `400 invalid_workflow` with one issue per problem. A
  workflow has at most `maxSteps` steps (default 200); request bodies are
  bounded by `maxRequestBodySize`.
- **Publish.** Publishing compiles the draft as the next version (`1`, `2`,
  …), registers it in the `LocalWorkflows` layer's version registry, makes it
  the layer's in-process definition and promotes it (unless `promote:
false`). Publishing unchanged content (canvas positions do not count)
  creates nothing. New runs start on the promoted version through the
  ordinary trigger path (`POST /api/workflows/:name/runs`, schedules, the
  Workflows page — including its namespace checks); runs started on an older
  version resolve it through the registry and finish on it. Versions appear
  on the workflow's Versions panel, where they can be promoted or rolled
  back like any other.
- **Test run.** The builder publishes when the draft has unpublished changes,
  then starts a normal run with the test input and opens it.
- **Concurrent edits.** Saves and publishes carry the draft `revision` they
  were made from; a stale one answers `409 revision_conflict` with the
  current revision, and the editor offers to reload or overwrite. Edits are
  never merged silently.
- **Rename and delete.** A workflow's name is its identity (runs, schedules
  and versions refer to it), so renaming is "Save as": a new workflow, the
  old one and its runs untouched. Delete removes the draft and every version
  and stops serving the workflow; it answers `409 workflow_in_use` while any
  run of it has not ended. Names that a code-defined or host-registered
  workflow uses are refused (`409 workflow_name_reserved`).
- **Restarts.** `start()` recompiles every stored version, registers it again
  and defines the newest. A version that no longer compiles (an activity was
  removed) is skipped and reported as the workflow's `loadError`. Each
  replica defines what it loaded at start or published itself; in a cluster,
  publish from one replica or restart the others.

The trigger form of a builder workflow is pre-filled from its declared
`inputSchema`, else from the input schema of the activity its first root step
reads (`sampleInput` from the host still wins).

| Route                                                  |                                                                              |
| ------------------------------------------------------ | ---------------------------------------------------------------------------- |
| `GET /api/workflow-builder/activities`                 | the activity palette                                                         |
| `POST /api/workflow-builder/validate`                  | `{ schema }` → the issues a save would refuse it for                         |
| `GET/POST /api/workflow-builder/workflows`             | list; create `{ schema }` (409 `workflow_exists` / `workflow_name_reserved`) |
| `GET/PUT/DELETE /api/workflow-builder/workflows/:name` | draft and versions; save `{ schema, revision }`; delete                      |
| `POST /api/workflow-builder/workflows/:name/publish`   | `{ revision?, promote? }` → `{ workflow, version, created }` (201 when new)  |

Stores: `InMemoryWorkflowSchemaStore` (`@promin/workflow`),
`SqliteWorkflowSchemaStore` (`@promin/sqlite`, also `stack.workflowSchemaStore`)
and `PostgresWorkflowSchemaStore` (`@promin/postgres`, tables
`wf_workflow_schema_draft` and `wf_workflow_schema_version`) all pass
`workflowSchemaStoreTestSuite` from `@promin/workflow/testing`.

## Writing and running a worker

A worker hosts workflow code and drives runs for a `QueuedWorkflows`
layer. Mount the worker plane and a queued layer on the server:

```ts
import { QueuedWorkflows, ZoryaServer } from "@promin/zorya";

const workflows = new QueuedWorkflows({
  storage, // shared stores in production, see DEPLOYMENT.md
  workflowStarts,
  advertisements,
  workerRegistry,
});
const server = new ZoryaServer({
  workflows,
  apiKeys: [process.env.ZORYA_API_KEY!],
  remoteWorkers: {
    credentials: [
      {
        key: process.env.ZORYA_WORKER_API_KEY!,
        workerId: "worker-1",
        namespaces: ["acme"],
        capabilities: ["storage", "registry", "starts"],
      },
    ],
  },
});
```

Then run workers with `@promin/zorya-client`:

```ts
import { ZoryaClient, ZoryaWorker } from "@promin/zorya-client";
import { hello } from "./workflows.ts";

const worker = new ZoryaWorker({
  client: new ZoryaClient({
    url: process.env.ZORYA_URL!,
    apiKey: process.env.ZORYA_WORKER_API_KEY,
  }),
  workflows: [hello],
  workerId: process.env.WORKER_ID, // stable per process; default: random
  concurrency: 10, // most runs driven at once
  lock: { maxHoldMs: 30 * 60_000 }, // detach a run that never reaches a safe point
  defaultStepTimeoutMs: 5 * 60_000, // per step attempt; default 30 s, null disables
});
worker.start();
await worker.ready(); // registered and advertised

process.on("SIGTERM", async () => {
  await worker.stop({ timeoutMs: 10_000 }); // finish or hand back runs in flight
  process.exit(0);
});
```

What the worker does:

- registers and heartbeats in the worker registry (`/rpc/worker`), and
  advertises the workflows and versions it hosts;
- claims starts of those workflows as soon as Zorya makes them claimable:
  Zorya sends a small "work available" message over the `/ws/worker`
  control socket to connected workers with room for the new starts
  (round-robin among those that host the run's workflow and version, until
  their free slots cover the starts, plus one; a burst is coalesced into a
  few messages), and they claim at once. The worker reports its free slots
  when it connects and after each claim that changed them; one with every
  slot busy is not woken, since a freed slot claims anyway. A start still
  unclaimed 250 ms later (the woken workers were busy, a message was lost)
  wakes as many more matching workers, plus three. A claim takes at most
  as many starts as the worker has free slots and claims again at once
  while batches come back full. Polling stays the fallback for a lost message or a
  start queued on another Zorya instance: while the control socket is
  open, every 30 s (±20% jitter) when the server says its wake-ups reach
  every worker (a single instance, or a cluster with `cluster.wakeups`;
  `remoteWorkers.wakeups.idlePollMs`), otherwise every 5 s; every 1 s
  while the socket is not open (not yet
  connected, dropped, refused — reported once per outage) or with
  `controlSocket: false`;
- drives each claimed run with the engine against Zorya's storage, fenced
  by the run lock. A start names the run, not its input: the run is driven
  with the input stored on it, so a large input is stored and sent once;
- completes a claim when its run ended or suspended, and releases it when
  the run stopped short, so another worker picks it up;
- retries start-up and every protocol call with backoff, so it can start
  before Zorya and survives Zorya restarts, re-advertising on its own.

Step bodies are at-least-once: a run resumed after a crash re-runs the step
that was in flight. Make them idempotent.

`worker.stop({ timeoutMs })` uses one deadline for the whole drain. It stops
claiming, marks the registry row draining and withdraws advertisements before
waiting. At the deadline it aborts each remaining run, releases its lock under
the current fence, and releases its start with zero delay. A handler that
ignores abort can continue executing in the old process, but cannot commit
workflow state after a peer acquires a new fence. External effects already in
flight remain ambiguous, so keep them idempotent and normally set the process
termination grace period above the worker timeout plus a few seconds.

`lock.maxHoldMs` provides the same escape hatch for a handler that never
settles while the worker remains alive: the worker frees the slot and another
start can run. Set it above the longest legitimate run.

`defaultStepTimeoutMs` bounds each step attempt: 30 s by default
(`DEFAULT_WORKER_STEP_TIMEOUT_MS`). A step that runs past it fails with
`StepTimeoutError` and retries under its retry policy, so a hung call frees
its slot instead of pinning it. It covers steps whose body is user code
(normal, branch, match, map, parallel). Journaled steps such as agent turns,
sleeps, signal waits and child runs are exempt. A step that legitimately runs
longer sets its own `timeoutMs` (or `timeoutMs: null`); a workflow's
`defaultStepTimeoutMs` also wins, and `null` here disables the default.

`ZoryaWorker.builder()` builds the same `ZoryaWorkerConfig` fluently, one
setter per field; `.workflow()` and `.workflows(...)` add to the hosted
definitions across calls, and `build()` throws without a `client()` or a
workflow:

```ts
const worker = ZoryaWorker.builder()
  .client(new ZoryaClient({ url, apiKey: process.env.ZORYA_WORKER_API_KEY }))
  .workflows(hello, orderWorkflow)
  .workflow(paymentWorkflow)
  .capabilities(["payments"])
  .concurrency(4)
  .lock({ maxHoldMs: 30 * 60_000 })
  .defaultStepTimeoutMs(5 * 60_000)
  .sampleInput(sampleInputFor)
  .build();
```

Typed definitions (`Workflow<{ name: string }, string, MyError>`) are
accepted as they are, here and in `ZoryaWorkerConfig.workflows`; no cast is
needed.

Starting runs from application code:

```ts
const client = new ZoryaClient({
  url,
  apiKey: workerKey,
  operatorApiKey: operatorKey, // `start` uses the operator plane
});
const handle = await client.start(hello, { input: { name: "Ada" } });
const result = await handle.result();
```

To run a workflow inside your own process and only persist its state to
Zorya (no queue, no advertisement), use `ZoryaRunner` instead. Any worker key
may record such a run, for a workflow no worker advertises; the server's
security policy can refuse it, and a namespaced key must name one of its
namespaces. See
`examples/user-app.ts`. A worker can also serve query handlers and agent
streams over the `/ws/worker` control socket (`WorkerControlSocket`,
`runAgentTask`).

`runAgentTask` also batches its structured session events into the shared
workflow store, and so does an `agentAction` run triggered through the
operator API, a schedule or the queue: a worker claiming a run of an agent
workflow that never started negotiates the same stream. `GET /api/runs/:id/agent-stream` therefore replays and follows
the stream through any Zorya replica, even when that replica does not own the
worker socket. Event ids are `<workflowId>:<chunkIndex>:<eventIndex>`;
`Last-Event-ID` resumes after that event, while
`?from=<chunkIndex>:<eventIndex>` is inclusive. A disconnect only detaches the
viewer. Each model-call attempt starts with `stream.reset`; consumers clear
token text collected since the prior reset before applying later `token.delta`
events, so a recovered pending call replaces its partial attempt. Events are
fenced against stale workers, each event is capped at 64 KiB,
and serialized event JSON at 4 MiB per run (excluding small batch/storage
framing overhead); truncation is explicit in the stream. Run retention
removes the log with the run. Older or custom workers that did not negotiate
the durable protocol keep the process-local WebSocket relay.

An agent task outlives the worker that started it. List the task's
`agentAction(config)` in every worker's `workflows`: when a worker dies
mid-turn, its run lock expires (30 s by default), Zorya recovers the run
and another worker that hosts the task claims it and resumes the turn.
Recorded LLM calls and tool results replay from the journal; an
interrupted LLM call runs again (after a `stream.reset`), and an
interrupted tool runs again only when it is marked `idempotent`
(otherwise the model is told its outcome is unknown). The durable stream
carries both workers' events, so a viewer sees the turn continue. Run
state, the journal, approvals (signals) and the event log live in Zorya's
storage; what the agent's tools close over does not. Give every worker the
same durable stores for them (a `PostgresMemoryStore` rather than an
`InMemoryMemoryStore` for memory tools, for example) and the same
directory for file tools, or a resumed turn reads state the first
worker's tools left elsewhere. The same holds for an agent workflow
triggered through the operator API. A rerun, and an agent run as a child
workflow, get no event log: they stream only where their host registered a
stream (`worker.registerStream`).

## Source layout

```
src/server/
  server.ts            ZoryaServer: resolves the chain's stores, mounts, lifecycle
  server-config.ts     ZoryaServerConfig, ListenOptions, Logger, defaults
  server-builder.ts    ZoryaServerBuilder (ZoryaServer.builder())
  sqlite-stack.ts      createSqliteZoryaStack (the @promin/zorya/sqlite entry)
  mount/
    mount-auth.ts      auth planes: which credentials each path needs
    mount-lifecycle.ts probes, background services, in-flight and stream tracking
    mount-listener.ts  Bun.serve: worker WebSocket upgrade, body limits
    mount-runs.ts      runs, workflows, versions, signals, streams, workers, metrics
    mount-agents.ts    agent gateway, memory, instances, roles
    mount-registries.ts skills, fragments, secrets, DAGs
    mount-workflow-builder.ts the workflow builder API
    mount-ingress.ts   webhooks, remote deployments
    mount-schedules.ts schedules
    mount-rpc.ts       /rpc/storage, /rpc/worker, advertisements, start queue
    mount-static.ts    dashboard assets
  routes/              route handlers (routes/agents/ split by concern)
  services/            ZoryaWorkflows layers, scheduler, agents, worker socket
src/shared/            pure code the server and the dashboard share (input inference)
src/ui/                dashboard (Preact), built by scripts/build-ui.ts
examples/              the demo server, its workflows, agents and tools
e2e/                   multi-process Postgres end-to-end tests
```
