Measured 2026-12-09 on commit `33dd92cd` with `bun run bench:durability`. These numbers describe one machine; compare runs on the same hardware, not across machines.

| Environment |  |
| --- | --- |
| CPU | Apple M2 Max, 12 cores, 96 GB RAM |
| OS | Darwin 23.6.0 (arm64) |
| Runtime | Bun 1.4.4 |
| Docker | 27.4.0 |
| memory | Bun 1.4.4: InMemoryWorkflowStorage, single process |
| sqlite | SQLite 3.43.2 (bun:sqlite): file on local disk, journal_mode=WAL, synchronous=NORMAL |
| postgres | PostgreSQL 17.11: postgres:17-alpine in Docker, default fsync/synchronous_commit, pool 20 |
| redis | Redis 7.4.12: redis:7-alpine in Docker, image defaults (RDB snapshots, no AOF), one connection |

Each latency scenario runs 300 workflows one after another (after 20 warm-up runs) through `createWorkflowRunner` in one process; step bodies do no work. Cells are p50 / p95 / p99 in milliseconds.

| Scenario | memory | sqlite | postgres | redis |
| --- | ---: | ---: | ---: | ---: |
| linear workflow, 3 steps: start to complete | 0.04 / 0.07 / 0.12 | 0.47 / 1.60 / 5.30 | 11.8 / 15.2 / 21.4 | 3.86 / 5.51 / 7.16 |
| same, step-attempt rows off | 0.03 / 0.04 / 0.09 | 0.50 / 1.67 / 4.43 | 11.8 / 15.5 / 21.3 | 4.05 / 7.08 / 8.96 |
| wide DAG: 1 step + 10 parallel branches | 0.07 / 0.10 / 0.17 | 1.11 / 5.01 / 7.51 | 14.7 / 19.9 / 26.1 | 5.18 / 8.10 / 12.6 |
| mapOver, 100 elements | 0.28 / 0.40 / 1.70 | 6.54 / 11.3 / 14.2 | 25.7 / 36.6 / 45.1 | 8.41 / 14.4 / 19.5 |
| journaled step, 0 activities | 0.02 / 0.03 / 0.07 | 0.29 / 0.88 / 4.09 | 10.1 / 13.9 / 17.0 | 3.45 / 5.95 / 7.81 |
| journaled step, 10 activities | 0.04 / 0.05 / 0.10 | 0.71 / 3.86 / 4.64 | 33.4 / 47.8 / 56.8 | 10.4 / 14.8 / 20.7 |
| signal resume: deliver signal + resume to complete | 0.03 / 0.04 / 0.10 | 0.26 / 0.45 / 4.37 | 9.81 / 13.6 / 19.9 | 3.51 / 5.65 / 7.05 |
| sleep resume: resume a due sleep to complete | 0.05 / 0.23 / 0.35 | 0.31 / 1.24 / 4.07 | 8.61 / 15.0 / 25.3 | 2.93 / 4.62 / 5.94 |
| journaled activity overhead, per activity (p50) | 0.002 | 0.04 | 2.33 | 0.69 |
| throughput, 3-step runs/s (2000 runs, 50 in flight) | 42,183 | 1,927 | 630 | 3,238 |

Distributed workers (`bun run bench:zorya`): one in-process Zorya server on in-memory stores, `ZoryaWorker`s over real HTTP and WebSocket connections, trivial 2-step runs. Start latency is trigger request sent to first step running.

| Fleet | Mode | Start p50 ms | Start p99 ms | Runs/s | Claims/trigger |
| --- | ---: | ---: | ---: | ---: | ---: |
| 4 workers x 10 | polling | 533 | 990 | 3,183 | 0.5 |
| 4 workers x 10 | wakeups | 0.84 | 2.60 | 3,359 | 3.0 |
