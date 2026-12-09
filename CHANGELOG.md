## 0.1.1 (2026-04-13)

First version published to npm, as `@promin/workflow`, `@promin/core`,
`@promin/data`, `@promin/duckdb`, `@promin/postgres`, `@promin/redis`,
`@promin/container`, `@promin/http`, `@promin/kafka` and `@promin/topology`.

### Features

- **workflow:** schedules take `startAt` and `endAt` for a delayed start and automatic expiry

### Fixes

- **release:** every package has a publish target, so the release finds all of them

## 0.1.0 (2026-04-12)

Tagged but never published to npm: the release job did not find the packages
(fixed in 0.1.1).

### Features

- **workflow:** durable workflow engine with DAG steps, saga compensation, retries with predicates, step attempt history, idempotency (TTL, singleflight, `deriveId`), versioning, run history, retention (`purgeCompleted`), durable sleeps, signals, `WorkflowHandle` and dead-letter publishing
- **workflow:** distributed execution: coordinator, workers, step queue with priorities and fairness policies, hybrid local/remote dispatch, worker registry with dead-worker recovery, leader election, per-step timeouts and workflow deadlines
- **workflow:** cron and RRULE scheduler, `WorkflowVersionRegistry` for running several workflow versions side by side, and a visual-editor schema compiled from an activity registry
- **workflow:** durable state machines with typed per-state context, guards, hooks, middleware, retries, error routing, snapshots and loop protection
- **workflow:** portable conformance suites for workflow storage, step queues and concurrency primitives
- **postgres:** workflow storage, `SKIP LOCKED` step queue, durable scheduler, state machine storage, LISTEN/NOTIFY change stream and schema-derived `ensureTable`
- **redis:** workflow storage, step queue, state machine storage with TTLs, and distributed primitives (singleflight, throttle, rate limiter, semaphore, latch, barrier, pub/sub, cache)
- **core:** resilient pipelines and stream pipelines with operator fusion, backpressure, checkpointing, reactive operators, text/CSV/binary stream pipes, caching, and throttle/rate limiter primitives
- **data:** lazy DataFrame with an expression builder, predicate/projection pushdown, streaming execution and aggregation, windows, joins, data quality expectations, profiling, diffing, contracts and SQL models
- **duckdb:** DuckDB executor for DataFrame with file sources and Arrow IPC
- **container:** Docker and Kubernetes step execution
- **http**, **kafka**, **topology:** HTTP client pipelines, Kafka transports and stateful stream topologies with windows, joins and keyed state

### Fixes

- **redis:** `RedisStepQueue` keeps FIFO order with a monotonic counter instead of timestamps

### Performance

- **data:** `DataFrame.stream()` reads chunks natively (about 6x faster); single-pass `groupBy`, top-N sort+limit and faster full sorts
