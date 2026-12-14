# Earlier scan qualification

For the current measurements see [Scandal and Vortex v1](V1.md). This report preserves an earlier run with different data sizes, worker settings and simulated storage. To reproduce its commands and read its historical taxi CSVs, use the harness and scripts from [a95b38c](https://github.com/spiraldb/scandal/tree/a95b38c).

**Keep broad rollout on hold.** Scandal reduced elapsed time on several workloads, especially when requests were expensive. It still lost individual queries, and the gains depended on both the host and file format. This is a local development experiment. The results do not establish the release targets or production readiness.

## SQL results

Each cell is Scandal elapsed time divided by native time, using the geometric mean of per-query median ratios. Lower is better. Scandal optimizer rules were enabled in these columns. Parquet uses each host's native reader as the baseline. Vortex uses upstream V1 here. The reports also include Scandal without optimizer rules.

| Host and backend | Workload | Parquet | Vortex |
| --- | --- | ---: | ---: |
| DataFusion local | TPC-H SF1, 22 queries | 0.942 | 1.006 |
| DataFusion local | ClickBench, 100K synthetic rows, 9 queries | 0.465 | 0.752 |
| DuckDB local | TPC-H SF1, 22 queries | 0.981 | 0.867 |
| DataFusion simulated 50 ms | TPC-H SF1, 22 queries | 0.402 | 0.791 |
| DataFusion simulated 50 ms | ClickBench, 100K synthetic rows, 9 queries | 0.220 | 0.202 |

The faster ClickBench queries have a large effect on the combined DataFusion local result of 0.767 on Parquet and 0.924 on Vortex. On TPC-H alone, Scandal Vortex lost 13 of 22 queries. DataFusion Q13 went from 10.25 ms to 16.38 ms on Vortex. On Parquet, Q2 went from 10.31 ms to 13.54 ms and Q18 from 29.25 ms to 38.13 ms. DuckDB Parquet Q1 went from 30.81 ms to 32.72 ms. Q21 took 72.02 ms against 40.16 ms native, repeating a loss of 73.04 ms against 39.97 ms on the previous run. These are useful cases to profile.

- [DataFusion local, 31 queries](qualification/all-sql.md) and [558 timings](qualification/all-sql.txt) cover the first execution and two subsequent executions per variant.
- [DataFusion simulated storage, 31 queries](qualification/all-sim.md) and [558 timings](qualification/all-sim.txt) use the same settings.
- [Four-query comparison](qualification/sql.md) and [192 timings](qualification/sql.txt) use three warm executions per variant on each backend. Q6 took 1,590.7 ms on native Parquet and 446.1 ms with Scandal on simulated storage. The four-query Parquet ratio of 0.440 on this backend cannot stand in for the full suite.
- [DuckDB local, 22 queries](qualification/duckdb.txt) includes the warm medians and all 396 timings. The final two columns show speedup, the reciprocal of the ratios above. The [first corrected run](qualification/duckdb-first-fixed.txt) gave ratios of 0.968 and 0.882 before adding schema validation on rebind.

### Why checking row counts was insufficient

TPC-H Q22 returned the expected seven groups. The first group contained 989 customers where native DuckDB found 888. DuckDB had identified two scans of the same table as a common subplan because the serialized arguments omitted their different pushed filters. The resulting average included nonpositive balances. Disabling common subplans isolated the problem. The fix preserves bound semantics and verifies physical names and types on deserialization. A [101-row regression](../crates/scandal-duckdb/tests/table_scan_multi_file.rs) compares a filtered average and an unfiltered one. We discarded the cardinality-only sweep. Both subsequent runs checked the ordered warmup values for every reader against native Parquet, including Q22, with DuckDB optimizations enabled.

## Real S3 and local mirrors

[All taxi comparisons](qualification/taxi.md) include the first execution, warm medians, tails and same-round ratios. The [360 timing samples](qualification/taxi/) cover both hosts. All engines returned the same counts and tip checksums. Each cell below is the median paired warm ratio, with the native reader of the same format as denominator. The upstream Vortex baseline here is V2.

| Host and format | Backend | Selective | Dense | Limit |
| --- | --- | ---: | ---: | ---: |
| DataFusion Parquet | Local | 0.353 | 0.619 | 0.963 |
| DataFusion Parquet | S3 | 0.509 | 0.728 | 0.454 |
| DataFusion Vortex | Local | 1.053 | 0.872 | 0.634 |
| DataFusion Vortex | S3 | 0.874 | 1.342 | 0.342 |
| DuckDB Parquet | Local | 0.467 | 0.485 | 0.972 |
| DuckDB Parquet | S3 | 0.845 | 1.022 | 1.198 |
| DuckDB Parquet | S3, external file cache off | 0.906 | 1.162 | 0.816 |
| DuckDB Vortex | Local | 1.056 | 1.050 | 0.301 |

### A host integration issue the first run caught

In the [initial S3 runs](qualification/before-cache/), DuckDB's native Parquet reader reused remote data across queries. Scandal opened DuckDB handles with the default `NO_CACHING` file flag. The selective warm medians were 42.7 ms native and 439.6 ms Scandal. The [bridge](../crates/scandal-duckdb/adapter/cpp/file_system.cpp) now requests DuckDB's remote file cache and passes through Scandal's coalesced ranges, subject to DuckDB settings. The engine owns validation, eviction and the opt-out. The change affects remote opens only.

In the rerun, the first post-registration selective query took 416 ms native and 478 ms Scandal. Warm medians were 38.2 and 32.6 ms respectively. Disabling DuckDB's external file cache for both readers produced 431.0 and 395.8 ms. The uncached dense scan still lost. These sequential runs saw different network conditions. The [loopback HTTP test](../crates/scandal-duckdb/tests/table_scan_multi_file.rs) isolates cache behavior by counting GETs across scans and replacing a file with a same-size object with a different ETag. The S3 timings themselves have no request trace.

## Time to first row in a skewed directory

The [test](../crates/scandal-datafusion/tests/io_budget_e2e/skew.rs) runs `SELECT payload FROM events WHERE k = 42 LIMIT 1` on 2,048 one-row Parquet files. The only match is in file two. Four workers can admit four files. The in-memory object store holds the first, third and fourth files for 100 ms after the first slow request. File two waits until all four have issued reads or the timer expires. A separate deterministic test withholds the slow requests indefinitely and fails if the scan reads outside the first four files before producing payload 420.

| Version | Median first row | Submitted GETs | Bytes returned | Unreleased slow requests |
| --- | ---: | ---: | ---: | ---: |
| [Original develop at 90f4197](qualification/skew-90f4197.csv) | 329.486 ms | 2,049 | 1,531,994 | 0 |
| [Earlier eager control](qualification/skew.csv) | 311.006 ms | 2,049 | 1,531,994 | 0 |
| [Earlier exact directory](qualification/skew.csv) | 10.032 ms | 5 | 838 | 3 |
| [Parent fac718c, default, sizes only](qualification/skew-fac718c.csv) | 325.908 ms | 2,049 | 1,531,994 | 0 |
| [Parent fac718c, exact, sizes only](qualification/skew-fac718c.csv) | 10.674 ms | 5 | 838 | 3 |
| [Resolved directory, default, sizes only](qualification/skew-resolved.csv) | 10.243 ms | 5 | 838 | 3 |
| [Resolved directory, default, pinned](qualification/skew-resolved.csv) | 10.062 ms | 5 | 838 | 3 |
| [Exact directory, pinned](qualification/skew-resolved.csv) | 10.148 ms | 5 | 838 | 3 |
| [Nullable table over required fields, pinned](qualification/skew-resolved.csv) | 10.057 ms | 5 | 838 | 3 |
| [Iceberg manifest, pinned](qualification/skew-resolved.csv) | 10.413 ms | 5 | 838 | 3 |
| [Demand binding · Directory, sizes only](qualification/skew-demand.csv) | 1.881 ms | 5 | 838 | 3 |
| [Demand binding · Directory, pinned](qualification/skew-demand.csv) | 1.870 ms | 5 | 838 | 3 |
| [Demand binding · Exact, pinned](qualification/skew-demand.csv) | 1.836 ms | 5 | 838 | 3 |
| [Demand binding · Nullable, pinned](qualification/skew-demand.csv) | 1.717 ms | 5 | 838 | 3 |
| [Demand binding · Iceberg, pinned](qualification/skew-demand.csv) | 1.930 ms | 5 | 838 | 3 |

The size-only default path previously waited for every footer. Now it returns a row with three slow requests still in flight. Every new run issued five GETs. The matching file's footer and data contributed the 838 returned bytes. Strict schema checking and resolving a nullability difference had the same physical work on this query.

Demand binding reports the median of 15 trials per mode across three development runs. Earlier rows each use five trials. All use the unoptimized `ci` profile. The resolved-directory trials rotated registration modes. The timer includes SQL planning and stops before cancellation and drain. Registration was outside the timer and issued no requests. Pinned entries carry immutable revisions as well as sizes. Iceberg registration still issues a bounded set of concurrent HEAD requests for entries missing a size or revision, even for files that a later query prunes.

These simulated delays use an in-memory store. At `6020ee1`, opening a scan registered every host route even when it only submitted five reads. Demand binding kept the same five reads in all 75 trials. The [shared runtime tests](../crates/scandal-datafusion/tests/io_budget_e2e/bindings.rs) separately check zero initial routes and at most eight live routes after two selective queries on 256 files, with route reuse and cleanup. These measurements include changes to both descriptor discovery and route registration. They do not isolate either cost.

The DataFusion provider still accepts a resident list of entries. Registration visits those entries, local snapshots hold open handles, and Iceberg constructs file metadata from the manifest. Scans can reuse those structures. Operations that request all file plans still pay for all of them. A shared runtime retains visited routes for the lifetime of its table binding.

### Discovery and physical ownership

The [scan frontier](../crates/scandal/src/scan/frontier/discovery.rs) owns the next unadmitted file in each source. A worker takes a expansion permit and one ordinal in a single operation, then materializes the child outside the lock. A delayed worker cannot strand half a directory. Ready children of mixed layouts remain eligible when the file pool is full. The planner supplies the order, and the ordered prefix queue enforces row order when required. Already admitted chunks can split and move between workers. A single polling DataFusion partition can borrow the idle expansion slots. Iceberg tables expose their resident file layout to streaming scans. Callers explicitly collecting all parts retain the separate bulk path.

A [read reservation](../crates/scandal/src/io/scheduler/reservation.rs) survives the last interested consumer. A retired registration can release its waiters while the host still owns a read. The physical byte, read and per-object charges remain until completion or acknowledged cancellation, even across a new registration of the same storage identity. Scoped leases and persistent runtime registrations have separate lifetimes.

Run both commands below for the five registration modes. At `fac718c` the same ignored test measures the two size-only controls using that revision's test fixture. Use the toolchain and trusted local environment described in the development instructions.

```sh
cargo +ohm test --profile ci --locked -p scandal-datafusion --features iceberg,probe --test io_budget_e2e skew::
cargo +ohm test --profile ci --locked -p scandal-datafusion --features iceberg,probe --test io_budget_e2e \
  skewed_footer_first_row_trials -- --ignored --nocapture
```

## Ordered merge input accounting

The local file backing simulated storage can return a file descriptor with a range response. Vortex retained that descriptor and read subsequent ranges directly, bypassing simulated latency and byte accounting. In the eight-run decode-all benchmark, the simulator counted only 524,280 bytes across 16 requests for a 44,028,632-byte input. Returning a stream for every simulated GET brought the count to 44,448,224 bytes across 24 requests, including overlapping reads. The DataFusion TPC-H harness already applied this conversion separately. These observations do not establish that its historical Q6 timings were affected.

One run of `cargo +ohm bench --profile ci --locked -p scandal-bench --bench drivers_bench -- --only merge --iters 1` on simulated 50 ms storage produced the following counts after the correction.

| Policy | Output rows | Decode-all requests | Decode-all bytes | Scandal requests | Scandal bytes |
| --- | ---: | ---: | ---: | ---: | ---: |
| Keep all | 1,048,576 | 24 | 44,448,224 | 48 | 15,013,656 |
| Last write wins | 761,856 | 24 | 44,448,224 | 27 | 3,090,736 |

Scandal returned 87 of 128 zones as passthrough references in each case. The driver counts those rows without copying them into a destination file. This measures input work only. It excludes the cost of moving passthrough data, encoding output and writing a compacted file. The unoptimized run checks row counts and request accounting. Use the writer round-trip tests for value comparisons.

### Ordered page size and time to the first materialized batch

The eight-run workload above has 335,872 rows in its overlapping region. I ran the same command with `--iters 3`, then repeated it with `--merge-window-rows 8192`. Each run discards one warmup. Times are medians in milliseconds on the unoptimized CI profile. The first batch includes setup, key reads, winner selection and conversion to Arrow. Passthrough references can arrive earlier. Peak rows count visible keys held in resident pages, including consumed prefixes whose backing arrays are still live. They do not measure bytes or process memory.

| Policy | Page cap per run | Peak key rows | Output batches | Local first / total ms | Simulated 50 ms first / total ms | Simulated GETs | Simulated bytes |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Keep all | 65,536 | 335,872 | 1 | 237 / 237 | 480 / 480 | 48 | 15,013,656 |
| Keep all | 8,192 | 65,536 | 34 | 58 / 394 | 277 / 4,070 | 253 | 23,729,704 |
| Last write wins | 65,536 | 335,872 | 1 | 46 / 46 | 284 / 284 | 27 | 3,090,736 |
| Last write wins | 8,192 | 65,536 | 10 | 13 / 63 | 224 / 1,016 | 75 | 3,143,972 |
| Combine | 65,536 | 335,872 | 1 | 209 / 209 | 458 / 458 | 48 | 15,013,656 |
| Combine | 8,192 | 65,536 | 10 | 49 / 316 | 262 / 1,503 | 187 | 15,337,176 |

All six cases preserved 87 passthrough zones and the expected row counts. The smaller pages delivered a first batch earlier at the cost of more dependent reads. Keep-all must preserve source order across equal keys. A page ending in a tie can force a cut before later sources contribute. Reads shared across consecutive pages can hit retained buffers, but a source that sits out a wave can pay for the same bytes again. The default of 65,536 rows per participating source keeps the previous request counts on this workload. Real object storage, writer throughput and larger overlapping runs need separate measurements.

## Correctness and rollout criteria

- The core, format and Tokio suites passed 465 tests. The production worker tests cover fixed threads and Tokio, a flat plan and a million-child virtual table, early and late evidence, and both always-wait and always-read controls. The late matching case took one dependency round instead of two. A late negative result could waste one 4 KiB read and still avoid decode. The structured case resolves a filter by physical name and checks that a negative probe never lowers the projected payload.
- A 10,000-seed replay and seven gated Loom tests passed. A sparse virtual directory test exercises file ordinals 0 and 2³² in one selection. This covers unordered discovery. The bisectable execution cursor still uses 32-bit indices. The adapter runs covered DataFusion and DuckDB, including reordered same-type columns, estimated empty inputs, incompatible coverage, deletion coordinates and native float semantics. A build-side NaN uses DataFusion's hash join over the already evaluated keys. Finite sorted probes keep their existing path.
- The [worker study](WORKER_PERFORMANCE.md) found a repeatable regression above 5% with four fixed workers and a copying sink. Retaining Vortex batches improved that case. A full comparison against the original safe baseline across dense layouts, contention levels and memory budgets is still required.
- The target of 20% lower time per relevant native baseline and backend remains unproven. The 31 queries and the public taxi runs are exploratory. The latter use small files, differing storage clients and no matched request or resident memory limits. Release builds, cold NVMe, large multi-file S3 workloads, randomized repetitions and full CPU, request, memory and cancellation traces remain outstanding. Keep publishing slower queries alongside the wins.
- The evidence scheduler currently overlaps at most one eligible remote filter read per pending subtree. It can use a direct leaf or a resident top-level field. It cannot yet race arbitrary nested fields or all format-specific footer and index requests. Costs still use priors. Fact reuse is scoped to available metadata and evaluation windows. Sparse winner hydration avoids unrelated files, while discovering the winners can still visit the table. These limits matter when interpreting the SQL results.

## What the comparisons measure

These are development measurements collected during this milestone. The DataFusion SQL sweeps and taxi runs preceded the final discovery, read-reservation and query-binding changes. The DuckDB SQL sweeps were repeated after the common-subplan fix. The skew experiment used the new frontier. Both preceded the final widening of sparse discovery ordinals, which these workloads do not exercise. Retest on release binaries before making rollout decisions.

The development machine was an Apple M5 Max running macOS 27.0.1. The binaries used Ohm 1.100.0-16 and the optimized `samply` development profile, DataFusion 56, Arrow and parquet-rs 60.2, the repository's DuckDB integration, and Vortex at `f76caba`. The local runs use the filesystem with normal OS caching. The benchmark calls this path `NVMe`. We did not evict the page cache. No measurements here establish cold-device performance.

### Public taxi files

One process per host, backend and workload runs six rounds, rotating the starting reader each round. Connections, providers and caches survive between rounds. Table setup is timed once per provider and repeated as a column for context. It is excluded from query time. DataFusion uses eight target partitions, native Parquet page indexes, pruning, filter pushdown and reordering, and Scandal optimizer rules for both Scandal providers. It shares an unsigned S3 client. DuckDB uses eight threads, `read_parquet`, `scandal_parquet`, `scandal_vortex` and local `read_vortex` V2. The remote path uses HTTPS and a preinstalled httpfs extension. The stock Vortex DuckDB integration requires a separate remote filesystem registration. It has no remote pair here.

Each query returns the count and the sum of floored tips in cents. Dense reads all tips. Selective keeps trips of at least five miles with a fare between 20 and 100 and a positive tip. Limit stops at 1,024 tips of exactly two dollars so unordered execution cannot change the checksum. This checks the aggregate result only. All three end with blocking aggregates. DuckDB materializes before returning a chunk. Use total time for comparisons. The first column in the report is round one's total time. Each warm ratio divides a reader by its native baseline in the same round. With five warm observations, nearest-rank p95 is just the maximum. The order rotation is deterministic and unbalanced for some group sizes.

The fixture is the public November 2023 NYC taxi dataset in `us-east-1`. Local copies matched the public objects' single-part ETags.

| Object | Bytes | MD5 |
| --- | ---: | --- |
| [Parquet](https://vortex-public-benchmark-fixtures.s3.us-east-1.amazonaws.com/random-access/v1/random_access/taxi/taxi.parquet) | 52,653,711 | `102d2679896dd0155d80b6d208597842` |
| [Vortex](https://vortex-public-benchmark-fixtures.s3.us-east-1.amazonaws.com/random-access/v1/taxi/taxi.vortex) | 48,083,876 | `06d62fd71a86c81f9661ea1b40810cd7` |

### Generated SQL workloads

The DataFusion benchmark creates a registered session per query and reader. Each iteration replans SQL. Times run from submission to physical plan creation, first nonempty output and stream exhaustion. They exclude registration and result comparison. The harness checks each measured result against native Parquet outside the timer using the existing column comparator. The first iteration uses a fresh session, with possible warm OS pages. The following iterations reuse the session. Variants run in fixed order. The Vortex provider uses its pinned default V1. The taxi comparison separately covers V2.

The `s3_50ms` backend uses local data, 50 ms request latency and a 100 MiB/s token bucket reset before each iteration. Registration is unthrottled. Metadata-only HEAD requests pay latency with zero payload. Older summaries predate this fix. The original request traces would be needed to attribute an old timing difference to this bug. This run uses 122,880-row Parquet groups and enables DataFusion filter pushdown.

DuckDB runs its existing SF1 harness with one warmup and three measured iterations per reader. Its table reports median milliseconds and **native divided by Scandal** in the last two columns. That direction is the inverse of the other reports. The untimed warmup compares every cell in order with native DuckDB, using tolerance for floating-point values. Timed repetitions check cardinality. The ratios use the unrounded samples.

## How to reproduce

From the repository root on a trusted developer machine with the matching Ohm toolchain, use the normal per-worktree targets. Set the following variables in the local benchmark shell.

```sh
export CARGO_PROFILE_SAMPLY_CODEGEN_UNITS=16
export CARGO_PROFILE_SAMPLY_DEBUG=line-tables-only
export CARGO_PROFILE_SAMPLY_INCREMENTAL=false
cargo +ohm build --profile samply -p scandal-bench --features taxi-s3 \
  --example taxi_df --bench datafusion_tpch_clickbench
cargo +ohm build --manifest-path crates/scandal-duckdb/Cargo.toml --profile samply \
  --example taxi_duck --example duckdb_tpch_clickbench
```

Use an empty output directory and a local mirror containing the two files above. The `s3` iterations read the public bucket again.

```sh
set -eu
mkdir -p results/taxi
for source in "$MIRROR" s3; do
  backend=local
  if [ "$source" = s3 ]; then backend=s3; fi
  for workload in selective dense limit; do
    crates/scandal-duckdb/target/samply/examples/taxi_duck 6 "$source" "$workload" \
      > "results/taxi/$backend-duck-$workload.csv"
    target/samply/examples/taxi_df 6 "$source" "$workload" \
      > "results/taxi/$backend-df-$workload.csv"
  done
done
for workload in selective dense limit; do
  crates/scandal-duckdb/target/samply/examples/taxi_duck 6 s3-no-file-cache "$workload" \
    > "results/taxi/s3-no-file-cache-duck-$workload.csv"
done
python3 crates/scandal-bench/taxi_report.py --full --rounds 6 results/taxi/*.csv
```

For the SQL runs, set `DF_BENCH` to the executable Cargo built for `datafusion_tpch_clickbench`. Use an empty dataset cache on first execution. The DuckDB run reuses the SF1 files generated by DataFusion.

```sh
"$DF_BENCH" --sf 1 --cb-rows 100000 --query Q1,Q6,CB-Q1,CB-Q20 \
  --store all --iters 3 --partitions 8 --df-pushdown-filters true --first-batch > results/sql.txt
python3 crates/scandal-bench/latency_report.py --rounds 3 results/sql.txt
SCANDAL_RAW_SAMPLES=1 crates/scandal-duckdb/target/samply/examples/duckdb_tpch_clickbench \
  --data-dir target/bench-data --suite tpch --threads 8 --iters 3
"$DF_BENCH" --sf 1 --cb-rows 100000 --store nvme --iters 2 --partitions 8 \
  --df-pushdown-filters true --first-batch > results/all-sql.txt
python3 crates/scandal-bench/latency_report.py --rounds 2 results/all-sql.txt
"$DF_BENCH" --sf 1 --cb-rows 100000 --store s3 --iters 2 --partitions 8 \
  --df-pushdown-filters true --first-batch > results/all-sim.txt
python3 crates/scandal-bench/latency_report.py --rounds 2 results/all-sim.txt
```
