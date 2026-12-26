# Both hosts on the new engine

Branch `ngates/sn-switch`. The plan is `docs/next/switch.md`. The switch is `scan::Engine` in
`Scan::open`: `SCANDAL_NEXT_ENGINE=owner` for a process, `SET scandal_next_owner=true` in DuckDB.
No wall times: the machine is shared.

## What runs

| check | present engine | new engine |
|---|---|---|
| core tests, the judge's 17 scenario tests | | pass |
| judge, fresh seeds: scan 100,000; reference 100,000; parallel 3,000 each at 2, 8, 32 workers | | clean |
| core Loom model (`link`'s landing only) | | pass |
| `scandal-next` lib with `audit` | 482 pass | |
| DataFusion host tests | all pass | all but one (1) |
| DuckDB workspace tests | all pass | all but one (2) |
| DataFusion, 65 queries for rows, Parquet and Vortex, 1, 8, 32 partitions | | 390 of 390 equal, each scan with its own bank |
| DuckDB, 65 queries for rows, Parquet and Vortex, 8 threads | | 130 of 130 equal |

The 65 queries are ClickBench 0 to 42 and TPC-H 1 to 22, through
`crates/scandal-next-datafusion/examples/pairs.py count`, against DuckDB's own answer.

## What fails, by cause

1. `the_last_stream_cancels_the_scan` (DataFusion, `tests/end_to_end.rs`). `Stats.reads` and
   `Stats.bytes_read` are zero for a scan on a shared bank: the core counts neither where it issues
   a read. With a bank of its own the scan counts them and the test passes.
2. `next_returns_blocked_for_http` (DuckDB, `tests/table_scan_multi_file/next.rs`). It asserts that
   a remote read leaves the step as DuckDB tasks. With a device no step returns reads: the worker
   parks and the device reads through the query's file system. The assertion stops the test before
   it compares rows, so rows over HTTP are not checked on the new engine.

## Faults the judge found in the engine

A slot dropped outside the gate was forgotten only at the next exit, so an ask that entered first
took over its failed read. `Gate::enter` forgets dropped slots too. Seeds 3006645 and 3087091 are
pinned in `a_failed_read_goes_with_the_last_slot_that_asked_for_it`.

Parallel seed 2002289 at 32 workers fails with "debt outside head" in about one run of seven. It
fails the same way before the slot became its own owner. Not repaired here.

## Seen, not explained

On DuckDB Parquet the new engine makes more read calls than the present one at about equal bytes:
TPC-H 1 936 against 146, TPC-H 6 1025 against 311, ClickBench 9 435 against 246.

## Not run

Reader crates, `scandal-next` integration tests, `generated_cases` at 2,000, `gate.sh`, clippy,
remote files in the 65 queries, the audit columns of `pairs.py` (hosts print no recipes or held
bytes).
