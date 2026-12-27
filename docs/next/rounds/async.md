# DuckDB async reads

**Remote hangs as shipped.** V-T6, cursor, eight workers, DuckDB httpfs on localhost. The saved joined9 binary timed out once in three at zero added delay. A repeat caught the pipeline in `keep_reading` and async threads in `FinishTask`, after GETs stopped. With the rebuilt host and external file caching off, timeouts at 0/1/30 ms per GET were 1/18, 0/18 and 0/3. The local trial hung with all eight workers submitting. No freeze overlapped those hangs.

DuckDB read `more_reads` once, then refilled to that count even when tasks ran and found nothing before submission returned. This could continue indefinitely. No parked worker, lost interrupt, missing seat, lost requeue or pool full of blocked reads was needed. Both hosts could also count a task after it saw `None`, consuming the only notification of new demand.

Both now reserve one finite batch after each step and completion. A queued call leaves the count before asking. Only Scandal counts flights. DuckDB tasks finish once, with no requeue. Restoring the two old orders in an isolated copy failed both deterministic tests. Loom checks the handoff. Repaired HTTP at 0/1/30 ms per GET completed 20/20, 20/20 and 5/5 with equal answers.

**Keep local reads on workers.** One Ohm release binary, eight workers, three alternating pairs per arm in quiet.sh. `SCANDAL_TEST_LOCAL_ASYNC=1` adds async tasks in the DuckDB harness. POSIX_FADV_DONTNEED and zero resident pages by mincore before cold, then warm. All 48 runs finished and answers matched by query. Warm CPU increased 33–74% while warm bytes changed by less than 1%. Median change with tasks and median reads (workers → with tasks).

| Query | Cold | Warm | Cold reads | Warm reads |
|---|---:|---:|---:|---:|
| V-C20 | −10% | +33% | 1420 → 2187 | 1954 → 2403 |
| V-T6 | flat | +27% | 66 → 117 | 81 → 125 |
| P-C24 | +16% | +43% | 392 → 402 | 396 → 396 |
| P-T1 | +22% | +23% | 137 → 147 | 167 → 150 |

Ohm checks passed. DuckDB workspace 382 (three existing ignores for S3 and generated hits fixtures), DataFusion 45, queue and pull 10, Loom 36 with all three log checks, generated_cases 2,000 seeds. No change to device admission.
