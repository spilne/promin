Run 2026-12-09 with `bun run chaos:zorya` on Apple M2 Max (12 cores), Bun 1.4.4, PostgreSQL 17.11.

| | |
| --- | --- |
| Topology | 1 Zorya host (Postgres stores) + 2 worker processes, 20 runs in flight per worker |
| Runs started | 200 (50 two-step, 50 durable sleep, 50 signal wait, 50 parent + child) |
| Processes killed | worker chaos-w1 (SIGKILL after 101 triggers); zorya host (SIGKILL after 151 triggers) |
| Runs completed with the expected result | 200 / 200 |
| Lost runs (stuck or failed) | 0 |
| Runs restarted from scratch | 0 |
| Step bodies that ran more than once | 12 (in 12 runs) |
| Runs finished by the surviving worker after the kill | 26 |
| Consistency check | passed |
| Duration | 13.5 s |
