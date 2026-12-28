# Joined32

Integrated keeping, opening, sources, tpcds3 and probe through cb4d88df4.
Both deferred fan-in regressions passed. Directory projection carries the
file's retained bytes and object bindings. Empty Parquet files offer no
group zones. A declared block stays with its scope even when its first
page never decodes it. DuckDB seed 48 repeated zero bytes after the fix.
Two overlap tests now exercise both profitable and unprofitable reads.

## Gate

| Part | Passed | Skipped |
|---|---:|---:|
| Workspace | 2,553 | 49 |
| No default features | 1,059 | 21 |
| DuckDB parallel and serial | 334 + 71 | 3 |
| Doc tests | 14 | 0 |
| Loom and log checks | 8 + 1 + 19 | 0 |

Both workspaces passed formatting and Clippy. The renderer and 19 Python
tests passed. Five controls, ten replays and three corpus records passed.
Empty and missing replay inputs were rejected.

All 31 workspace generators passed in 121 shards plus four DuckDB
aggregate shards. Each optimized campaign covered 2,000 cases. Each
aggregate campaign used 40 inputs with 50 queries each. The mixed
differential also passed 2,000 cases each with and without page indexes.
Iceberg ran one random stream. Logs are in `bench/j15plan/j32`.

## Eight workers

At 20ba539f9 all 260 new answers matched stored hashes across 65 queries,
two hosts and two formats. Reused cand29’s 520 baseline samples. When
CPU or wall exceeded 1.10, three alternating rounds of `ab.py -w 8`
replaced both ratios with their medians. Both arms matched in all 20
pairs. Unpaired samples come from different runs, so machine load can
affect the geometric means, especially wall time.

Ratios are candidate over baseline, CPU / wall. Lower is better.

| Host | Format | Current Scandal | Reader |
|---|---|---:|---:|
| DataFusion | Parquet | 0.650 / 0.394 | 0.633 / 0.547 |
| DataFusion | Vortex | 0.632 / 0.452 | 0.548 / 0.469 |
| DuckDB | Parquet | 0.718 / 0.607 | 0.641 / 0.572 |
| DuckDB | Vortex | 0.664 / 0.537 | 0.678 / 0.525 |
| Both | Both | 0.665 / 0.491 | 0.623 / 0.527 |

Three losses stayed above 1.10, sorted by the larger ratio. The cand29
figures for these queries are also paired.

| Host | Format | Query | Against | Joined32 | Cand29 |
|---|---|---|---|---:|---:|
| DuckDB | Vortex | C6 | current Scandal | 1.333 / 1.030 | 1.359 / 0.986 |
| DuckDB | Vortex | T21 | current Scandal | 1.018 / 1.105 | 0.928 / 0.953 |
| DuckDB | Parquet | T15 | current Scandal | 1.104 / 1.007 | 1.057 / 1.083 |
