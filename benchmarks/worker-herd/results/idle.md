Measured 2026-12-10 on commit `3d42c43e` with `bun run bench:herd`; PostgreSQL 17.11.
2 clustered Zorya instances with the PgWakeups wake channel, each worker hosting 10 workflows with the client's defaults (presence every 10 s, claim polls every 5 s ±20%); no work in the system; 20 s warm-up, 60 s window. Counts are pg_stat_database deltas for the whole database, so they include the instances' own background loops (scanners, maintenance, leases).

| Workers | Commits / s | Commits / worker / s | Marginal commits / worker / s | Inserts / s | Updates / s | Deletes / s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 30 (2026-12-07, before) | 41 | 1.37 | – | 23 | – | – |
| 0 | 11.2 | – | – | 0.17 | 4.8 | 0.02 |
| 30 | 23.0 | 0.768 | 0.396 | 0.07 | 36.1 | 0.00 |
| 200 | 91.9 | 0.460 | 0.404 | 0.27 | 227.1 | 0.00 |

Most frequent statements in the window (calls / s):

- 0 workers: 4.8 `INSERT INTO wf_leader_leases AS l (lease_key, holder, epoch,…`; 1.2 `SELECT floor(extract($1 FROM clock_timestamp()) * $2)::float…`; 1.0 `SELECT DISTINCT ON (s.workflow_id) s.workflow_id, w.workflow…`; 1.0 `SELECT DISTINCT ON (d.workflow_id) d.workflow_id, w.workflow…`; 1.0 `SELECT w.workflow_id, w.workflow_name, w.version, w.input::t…`; 0.2 `select "id", "workflow_id", "workflow_name", "version", "met…`
- 30 workers: 6.1 `select "id", "workflow_id", "workflow_name", "version", "met…`; 6.1 `SET LOCAL jit = off…`; 6.1 `WITH RECURSIVE lanes AS ( SELECT f.workflow_name, f.lane, f.…`; 6.1 `begin…`; 4.7 `INSERT INTO wf_leader_leases AS l (lease_key, holder, epoch,…`; 3.1 `update "wf_worker_registry" set "last_heartbeat_at" = NOW() …`
- 200 workers: 41.2 `begin…`; 41.2 `WITH RECURSIVE lanes AS ( SELECT f.workflow_name, f.lane, f.…`; 41.2 `SET LOCAL jit = off…`; 41.2 `select "id", "workflow_id", "workflow_name", "version", "met…`; 20.6 `update "wf_worker_registry" set "last_heartbeat_at" = NOW() …`; 20.6 `update "wf_workflow_advertisements" set "advertised_at" = NO…`
