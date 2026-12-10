# Distributed Zorya with four workers and replicated agents

This stack is a runnable topology example:

```text
                       ┌──────────────┐
                       │ Zorya central│
                       │  :4100       │
                       └──────┬───────┘
            worker RPC / WS  │  remote-agent HTTP
          ┌────────┬─────────┼──────────┬─────────┐
          ▼        ▼         ▼          ▼         ▼
       worker-1 worker-2  worker-3  worker-4   service proxies
                                               ┌────┴────┐
                                         agent-one×2 agent-two×2
                                              shared Postgres
```

- `central` persists workflow state, worker registrations, and remote-agent
  recipes in SQLite and exposes the Zorya API on <http://localhost:4100>.
- Four workers advertise the same `distributed-job` workflow. Each accepts
  four runs concurrently by default, so the pool has 16 execution slots.
- Two stable service proxies expose `research-agent` and `support-agent`, with
  two Zorya replicas behind each proxy. Siblings share Postgres, a turn gate,
  and the `agent-shared` volume; they register the same proxy endpoint,
  heartbeat, and gracefully unregister independently. The explicit proxy is
  important: DNS with multiple container addresses does not rebalance an HTTP
  client connection that is kept alive.
- The coordinator validates remote endpoints at registration and on every
  call. Private-network access is limited to the two named Compose services.
- The agents use a deterministic local echo model. That makes the example and
  its load check reproducible without an OpenAI, Anthropic, or Ollama key.

## Run it

From this directory:

```bash
docker compose up --build -d
docker compose ps
```

Check the fleet and agents (the default keys are development-only):

```bash
curl -s http://localhost:4100/api/workers \
  -H 'Authorization: Bearer dev-operator-key-change-me'

curl -s http://localhost:4100/api/agents \
  -H 'Authorization: Bearer dev-operator-key-change-me'
```

Invoke an agent through the coordinator. The request is authenticated by the
coordinator, proxied to `agent-one`, and authenticated again there:

```bash
curl -s http://localhost:4100/api/agents/research-agent/invoke \
  -H 'Authorization: Bearer dev-operator-key-change-me' \
  -H 'Content-Type: application/json' \
  -d '{"task":"summarize the rollout","namespaceId":"demo","resourceId":"alice"}'
```

Trigger distributed work:

```bash
curl -s http://localhost:4100/api/workflows/distributed-job/runs \
  -H 'Authorization: Bearer dev-operator-key-change-me' \
  -H 'Content-Type: application/json' \
  -d '{"input":{"id":1,"delayMs":250}}'
```

## Deploy an invoice workflow

Start the coordinator and opt-in invoice worker from this directory:

```bash
docker compose up --build -d central invoice-worker
docker compose logs -f invoice-worker
```

Once the worker logs `registered review_invoice@1`, use Ctrl+C to exit the
log viewer. The coordinator seeds the `invoice-demo` tenant and its
`production` namespace before it becomes ready. The example explicitly
selects `tenant:invoice-demo:production` in each trigger. If you omit
`namespace`, Zorya uses the global namespace. An ERP integration or internal
tool can then start a run:

```bash
curl -fsS -X POST http://localhost:4100/api/workflows/review_invoice/runs \
  -H 'Authorization: Bearer dev-operator-key-change-me' \
  -H 'Content-Type: application/json' \
  -d '{"input":{"invoiceId":"inv_123"},"workflowId":"invoice-production-review-inv_123","namespace":"tenant:invoice-demo:production"}'
```

Fetch the run until its status is `completed`:

```bash
curl -fsS http://localhost:4100/api/runs/invoice-production-review-inv_123 \
  -H 'Authorization: Bearer dev-operator-key-change-me'
```

The result is `{"invoiceId":"inv_123","decision":"needs_review"}` because
the sample subtotal differs from the purchase order. The worker loads the
invoice record from its own environment. Only the invoice ID and review
summary are stored as workflow input and result. Reusing the run ID returns
the existing run. Use a fresh run ID to rerun after changing the sample.
`needs_review` is a review result. A human approval flow would add a durable
wait for a signal.

The worker image and entry point illustrate what a customer would deploy in
their own environment. A real worker would replace the fixture lookup with
a call to its private invoice service. It connects outbound to Zorya and
needs only the worker credential. Tools that trigger or read runs use a
separate API credential.

Use `docker compose --profile invoice down` to stop the stack and its
opt-in invoice worker while keeping the run data.

### Tenant isolation

This Compose project puts the invoice worker in its own container. The
coordinator, worker credentials, queue, and run database are shared with
the other workflow workers. The worker key authenticates the worker API
and limits which storage methods it can call. A workflow name, version, or
namespace does not bind that key to one tenant's runs. Use this stack with
trusted workers. For a tenant-isolated pilot, give each tenant its own
coordinator, credentials, and storage. A shared SaaS coordinator would
need server-enforced tenant scopes for registration, claims, and run data
access.

## Try the data-quality app

Open <http://localhost:4300> after starting the stack. Select **Orders** or
**Inventory**, then click **Profile dataset** or use the assistant to ask
“What’s wrong with this dataset?” Both calls start the same `profile-dataset`
workflow on the existing worker pool and show the resulting row count, duplicate
count, and missing values by column.

The browser calls the example app service. The service keeps the Zorya key
server-side and sends a validated sample dataset ID to the shared command or to
a registered agent served by the research-agent replicas. The agent uses that
same command as a tool. It streams its reply through Zorya while the page reads
the workflow status and report. Its scripted model handles profiling questions
locally without a model provider or API key.

This app uses fixed sample data and the stack’s local development credentials.
Set `DATA_QUALITY_PORT` to use a different localhost port.

## Smoke and performance check

The test verifies that the data-quality button and streamed chat produce the same report. It also waits for all services and all four agent registrations, invokes both
remote agents concurrently, and asserts that both replicas of each service
answered. It also runs one thread through the service, removes one registration
per service and verifies its live sibling keeps serving, submits 64 workflow
runs, and verifies all four workers handled work. It prints observed agent
p50/p95 latency and completed workflow throughput for the local machine:

```bash
docker compose --profile test run --rm smoke
```

These numbers are a topology smoke benchmark, not production capacity. Docker
Desktop CPU/memory limits, SQLite serialization, workflow duration, model
latency, tool calls, and network placement all materially affect capacity.

Tune the run without editing files:

```bash
SMOKE_WORKFLOW_RUNS=200 SMOKE_AGENT_INVOCATIONS=100 \
  docker compose --profile test run --rm smoke
```

## Production changes

The checked-in key defaults make a clone easy to run and are intentionally
unsafe outside local development. Set `ZORYA_API_KEY`,
`ZORYA_WORKER_API_KEY`, both agent API keys, both agent worker-plane keys, and
`PROMIN_SECRETS_PASSPHRASE` to secret-manager values before deployment.
Terminate TLS at an ingress or service mesh. The agent services intentionally
have no host-published ports: the coordinator reaches their stable Compose
proxy name, which balances requests across the replicas.

The example uses one Postgres database per replicated agent service. Every
agent store, workflow run and thread lease is shared inside that service; the
named volume is the corresponding shared directory for agents that add file or
shell tools. A different deployment can use one database with separate schemas,
but replicas of one service must see the same data. The stores, guarantees and
tuning are in
[Agents on several instances](../../../packages/zorya/DEPLOYMENT.md#agents-on-several-instances).

To observe process failover manually while the smoke load runs, kill one
container (not the whole service) and invoke again:

```bash
docker kill "$(docker compose ps -q agent-one-node | head -n 1)"
curl -s http://localhost:4100/api/agents/research-agent/invoke \
  -H 'Authorization: Bearer dev-operator-key-change-me' \
  -H 'Content-Type: application/json' \
  -d '{"task":"after-kill","namespaceId":"demo","resourceId":"alice"}'
```

Compose restarts the killed replica. The surviving sibling continues existing
threads from the shared database; interrupted turns are recovered after the
configured grace period.

Stop the stack and remove its example data with:

```bash
docker compose down -v
```
