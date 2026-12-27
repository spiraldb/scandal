# DuckDB async reads

**Remote hangs as shipped.** V-T6, cursor, eight workers, DuckDB httpfs on localhost. The saved joined9 binary timed out once in three at zero added delay. A repeat caught the pipeline in `keep_reading` and async threads in `FinishTask`, after GETs stopped. The rebuilt trial hung locally with all eight workers submitting. No freeze overlapped those hangs.

One stale `more_reads` count kept the submission loop going as fast tasks left. No parked worker, lost interrupt, missing seat, lost requeue or pool full of blocked reads was needed. Both hosts could also count a task after it saw `None`, consuming the only notification of new demand.

Both now reserve one finite batch after each step and completion. A queued call leaves the count before asking. Only Scandal counts flights. DuckDB tasks finish once, with no requeue. Restoring the two old orders in an isolated copy failed both deterministic tests. Loom checks the handoff. Repaired HTTP at 0/1/30 ms per GET completed 20/20, 20/20 and 5/5 with equal answers.

**Keep local reads on workers.** One Ohm release binary, eight workers, three alternating pairs per arm in quiet.sh. `SCANDAL_TEST_LOCAL_ASYNC=1` adds async tasks in the DuckDB harness. POSIX_FADV_DONTNEED and zero resident pages by mincore before cold, then warm. All 48 answers matched by query. Median change with tasks and median reads (workers → with tasks).

| Query | Cold | Warm | Cold reads | Warm reads |
|---|---:|---:|---:|---:|
| V-C20 | −10% | +33% | 1420 → 2187 | 1954 → 2403 |
| V-T6 | flat | +27% | 66 → 117 | 81 → 125 |
| P-C24 | +16% | +43% | 392 → 402 | 396 → 396 |
| P-T1 | +22% | +23% | 137 → 147 | 167 → 150 |
