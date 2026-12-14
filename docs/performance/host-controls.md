# SQL and resident controls after the merge

At `40949bf9` the highest warm local median paired ratio (2.51×) was DuckDB’s
Vortex mixed aggregate. At one worker Scandal took 6.55 ms and the native
reader took 2.62 ms. The result has one row in both cases. In
a separate `EXPLAIN ANALYZE` diagnostic the Scandal table function delivered one million rows
to DuckDB's aggregate while the native Vortex scan delivered one row.
The next experiment here would be to test eligibility for the existing
aggregate pushdown and check plans and results for supported and unsupported
expressions. This benchmark leaves optimizer behavior unchanged.

## Baseline

The [host queries and readers](evidence/hosts.md) use identical one-million-row
inputs with the [same fixture hashes](evidence/hosts-manifest.json).
All 2,304 timed SQL executions passed result comparison. Each cell below
covers four queries at 1, 2, 4 and 8 workers. The threshold counts warm
cases where the median paired Scandal/native completion ratio was at most
1.10, including cases where Scandal was faster. Each case has six trials
with alternating reader order. Screening ratios can move across this
threshold with ordinary timing variation.

| Host and store | Parquet within threshold | Vortex within threshold |
| --- | ---: | ---: |
| DataFusion local | 16/16 | 13/16 |
| DataFusion simulated 30 ms | 16/16 | 16/16 |
| DuckDB local | 14/16 | 5/16 |

One-worker Vortex ordered LIMIT in DuckDB took 6.98 ms against 2.90 ms.
DataFusion's selective Vortex query went from 10.58 ms against 6.26 ms
at one worker to 4.23 ms against 5.28 ms at eight. Local files lived on
NVMe with a warm OS cache. A fresh SQL session can read cached file pages.

## What the compute comparison measures

These are medians on 256 resident batches of 4,096 rows with a materialized
Vortex sink. Direct execution partitions input statically. Flat and lazy
scans include worker state, demand, scheduling and delivery. Total times
include binding and setup. The separate dispatch comparison excludes setup,
uses the same execution context per worker and includes submitting tasks,
materializing batches and collecting results. It rotates mode order across
12 rounds after two warmups. Each run checks every output ID.

| One fixed worker | Direct total | Flat total | Lazy total | Flat compute tasks | Flat step | Flat drive 1 | Flat drive 16 | Flat drive unlimited |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Project | 0.323 ms | 1.102 ms | 1.043 ms | 256 | 0.930 ms | 0.904 ms | 0.907 ms | 0.906 ms |
| Filter half | 3.742 ms | 9.078 ms | 9.264 ms | 1,024 | 8.690 ms | 8.478 ms | 8.443 ms | 8.462 ms |

Both modes create compute work. Step executes and completes it on the
calling thread. Drive handles it inline and the runner immediately polls
again on yield. Neither isolates the cost of creating work or crossing
a thread pool boundary. Changing only the calling convention would leave
most of the difference from direct execution unexplained.

## Reproduce

Build the DataFusion `datafusion_tpch_clickbench` benchmark, DuckDB
`duckdb_vtab_e2e` test and all-features `worker_matrix` test with the locked
dependencies. These measurements used the samply profile with 16 codegen
units, debug info off and frame pointers enabled. Pin to eight physical
cores on one NUMA node. Run from the workspace root with the fixture in
`target/bench-data/clickbench_sql`. The DataFusion diagnostic generates
missing files. The optional HTTP trials require DuckDB's matching httpfs
extension to be installed.

```sh
taskset -c 0-7 python3 -B scripts/evidence_hosts.py \
    --df "$df" --duck "$duck" --output target/host-controls --duck-http-trials 4
taskset -c 0-7 "$matrix" --ignored --exact perf::resident::resident_matrix --nocapture
taskset -c 0-7 "$matrix" --ignored --exact perf::resident::resident_dispatch --nocapture
```

Omit the HTTP option for the baseline matrix. The option adds 1,024
timed queries over DuckDB loopback HTTP with zero injected delay and
with 30 ms per request plus a shared 100 MiB/s rate and 3 MiB initial
credit per SQL execution. Both readers use the same server and paths.
Transport implementations, request granularity and metadata caches differ.
Compare SQL times within a host, format and store. HTTP process accounting
includes the Python server, resident fixtures and shutdown.

View creation and result checks are outside the SQL timer. Bytes count
requested ranges including abandoned responses. The end marker records
admitted handlers still active at the server and waits for them to drain.
Connections still queued in the OS are invisible to this counter. Peak
includes HEAD. It cannot establish whether a worker had more eligible reads.
The runner saves the file and binary hashes, process logs, pairs and
summaries under the selected output directory.
