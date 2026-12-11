Measured 2026-12-11 on commit `2ff4405b` with `bun run bench:herd`; PostgreSQL 17.11.
2 clustered Zorya instances with the PgWakeups wake channel, each worker hosting 10 workflows with the client's defaults (presence every 10 s; claim polls at the cadence the server names, 30 s ±20%); no work in the system; 20 s warm-up, 120 s window. Counts are pg_stat_database deltas for the whole database, so they include the instances' own background loops (scanners, maintenance, leases).

|                     Workers | Commits / s | Commits / worker / s | Marginal commits / worker / s | Inserts / s | Updates / s | Deletes / s |
| --------------------------: | ----------: | -------------------: | ----------------------------: | ----------: | ----------: | ----------: |
|     30 (2026-12-07, before) |          41 |                 1.37 |                             – |          23 |           – |           – |
| 200 (2026-12-10, 5 s polls) |        91.9 |                0.460 |                         0.404 |        0.27 |       227.1 |           – |
|                           0 |        11.0 |                    – |                             – |        0.08 |         3.6 |        0.01 |
|                          30 |        15.0 |                0.501 |                         0.133 |        0.03 |        35.8 |        0.00 |
|                         200 |        37.9 |                0.190 |                         0.135 |        0.22 |       224.2 |        0.02 |

Most frequent statements in the window (calls / s):

- 0 workers: 4.7 `INSERT INTO wf_leader_leases AS l (lease_key, holder, epoch,…`; 1.2 `SELECT floor(extract($1 FROM clock_timestamp()) * $2)::float…`; 1.0 `SELECT DISTINCT ON (s.workflow_id) s.workflow_id, w.workflow…`; 1.0 `SELECT DISTINCT ON (d.workflow_id) d.workflow_id, w.workflow…`; 1.0 `SELECT w.workflow_id, w.workflow_name, w.version, w.input::t…`; 0.2 `select "id", "workflow_id", "workflow_name", "version", "met…`
- 30 workers: 4.7 `INSERT INTO wf_leader_leases AS l (lease_key, holder, epoch,…`; 3.0 `WITH registered AS ( UPDATE "wf_worker_registry" SET last_he…`; 1.2 `SELECT floor(extract($1 FROM clock_timestamp()) * $2)::float…`; 1.0 `begin…`; 1.0 `SET LOCAL jit = off…`; 1.0 `WITH RECURSIVE lanes AS ( SELECT f.workflow_name, f.lane, f.…`
- 200 workers: 20.3 `WITH registered AS ( UPDATE "wf_worker_registry" SET last_he…`; 6.9 `begin…`; 6.9 `WITH RECURSIVE lanes AS ( SELECT f.workflow_name, f.lane, f.…`; 6.9 `select "id", "workflow_id", "workflow_name", "version", "met…`; 6.9 `SET LOCAL jit = off…`; 4.6 `INSERT INTO wf_leader_leases AS l (lease_key, holder, epoch,…`
