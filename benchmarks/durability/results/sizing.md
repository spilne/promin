Measured 2026-12-09 on commit `33dd92cd` with `bun run bench:durability`; PostgreSQL 17.11 and SQLite 3.43.2 (bun:sqlite). Payloads are a few bytes; add your own inputs and results (stored as JSON text) on top.

| Backend | Workload | Runs | Rows / run | Bytes / run, as written | Bytes / run, compacted | Rows left after retention |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| postgres | run of a 3-step linear workflow | 1,000 | 7 | 2,294 | 1,524 | 0 |
| postgres | run of one journaled step, 0 activities | 1,000 | 3 | 1,507 | 852 | 0 |
| postgres | run of one journaled step, 10 activities | 1,000 | 13 | 4,399 | 2,875 | 0 |
| postgres | agent turn: model -> 1 tool call -> model answer (agentAction) | 200 | 11 | 9,421 | 7,455 | 0 |
| sqlite | run of a 3-step linear workflow | 1,000 | 4 | 1,458 | 1,413 | 0 |
| sqlite | run of one journaled step, 0 activities | 1,000 | 2 | 782 | 717 | 0 |
| sqlite | run of one journaled step, 10 activities | 1,000 | 12 | 2,593 | 2,208 | 0 |
| sqlite | agent turn: model -> 1 tool call -> model answer (agentAction) | 200 | 10 | 9,175 | 8,888 | 0 |

| Backend | Bytes per journaled activity, as written | Compacted |
| --- | ---: | ---: |
| postgres | 289 | 202 |
| sqlite | 181 | 149 |

Where the postgres bytes go (per run, as written):

| Table | linear3 | journaled0 | journaled10 | agentTurn |
| --- | ---: | ---: | ---: | ---: |
| `wf_step_attempts` | 3.0 rows, 754 B | 1.0 rows, 344 B | 1.0 rows, 352 B | 1.0 rows, 1,638 B |
| `wf_workflows` | 1.0 rows, 745 B | 1.0 rows, 745 B | 1.0 rows, 721 B | 1.0 rows, 1,925 B |
| `wf_workflow_steps` | 3.0 rows, 623 B | 1.0 rows, 270 B | 1.0 rows, 287 B | 1.0 rows, 1,475 B |
| `wf_workflow_locks` | 0.0 rows, 172 B | 0.0 rows, 147 B | 0.0 rows, 123 B | 0.0 rows, 82 B |
| `wf_activity_journal` | - | - | 10.0 rows, 2,916 B | 8.0 rows, 4,301 B |

Where the sqlite bytes go (per run, as written):

| Table | linear3 | journaled0 | journaled10 | agentTurn |
| --- | ---: | ---: | ---: | ---: |
| `promin_wf` | 1.0 rows, 1,094 B | 1.0 rows, 635 B | 1.0 rows, 635 B | 1.0 rows, 4,219 B |
| `promin_wf_attempts` | 3.0 rows, 365 B | 1.0 rows, 147 B | 1.0 rows, 152 B | 1.0 rows, 2,130 B |
| `promin_wf_journal` | - | - | 10.0 rows, 1,806 B | 8.0 rows, 2,826 B |
