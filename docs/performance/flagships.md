# Flagship scan benchmarks

These cases exercise five different costs. Run them individually as well as together so that improvements on long scans cannot hide startup regressions.

| Case | Work to account for | Correctness check |
| --- | --- | --- |
| ClickBench Q1 | Static proof batches, page reads, and surviving filter rows | Exact count with mixed and all-matching groups |
| ClickBench Q24 | Time to first useful cutoff, search-phrase segments and URL segments | Full ordered rows, ties, and offsets |
| ClickBench Q0 and Q6 | File opens, payload reads, and number of partials | Live cardinality and exact extrema after a new query binds |
| Random probes | Opening requests, seven warm waves and ten-wave total | Every requested row in request order |
| ClickBench Q23 | Time in byte-string extrema and total grouped query time | Group keys, counts, minima and final ordering |

## Results on 16 December 2026

These are [paired warm samples](flagships.csv) on the same Xeon GCP node with local NVMe storage, eight CPUs and 10 million rows. The baseline is develop at `3bdf14bf`. The stack includes the [scan changes](https://github.com/spiraldb/scandal/pull/280), [DuckDB integration](https://github.com/spiraldb/scandal/pull/281) and probe changes. Native times come from the stack runs. Use the median of 15 executions per cell, in three pairs of five runs each, with the stack first in the second pair. Treat small differences cautiously. The two hosts measure latency differently, so compare within a row.

| Host | Storage | Query | Scandal baseline ms | Scandal stack ms | Native ms |
| --- | --- | --- | ---: | ---: | ---: |
| DataFusion + rules | Parquet | Q1 | 12.98 | 8.02 | 7.10 |
| DataFusion + rules | Vortex | Q1 | 8.78 | 4.21 | 4.76 |
| DuckDB | Parquet | Q1 | 9.72 | 9.07 | 8.44 |
| DuckDB | Vortex | Q1 | 9.40 | 5.25 | 4.83 |
| DuckDB | Vortex | Q24 | 26.57 | 12.68 | 7.77 |
| DuckDB | Parquet | Q24 | 14.90 | 17.13 | 17.49 |
| DataFusion + rules | Vortex | Q24 | 13.15 | 8.12 | 59.67 |
| DataFusion + rules | Parquet | Q24 | 12.85 | 11.41 | 74.55 |
| DuckDB | Vortex | Q0 | 3.01 | 1.12 | 0.89 |
| DuckDB | Vortex | Q6 | 1.54 | 1.32 | 0.92 |
| DataFusion + rules | Vortex | Q23 | 97.12 | 85.38 | 80.92 |

### Where the work went

Physical counts below are separate diagnostic runs. Timing and the exact amount of work before a concurrent cutoff can vary.

- **Filtered count.** The DataFusion aggregate path marked a static predicate as dynamic. Both Parquet scans made 166 reads, but the pushed plan ran about 400 extra single-zone proofs. Derive dynamic columns from the compiled filter, reuse whole-group proofs in both directions and let Vortex supply its comparison rules once. The ordinary Parquet scan went from 9.31 to 8.16 ms. The optimized plan now takes 8.02 ms. Vortex previously repeated local checks across 153 windows after testing 1,221 zones at open. Keeping natural windows over the surviving physical rows reduced that to 39 windows.
- **Top-N.** Early traces showed an initial DuckDB cutoff around 3.3 ms with multiple workers already reading phrases and URLs. Deferring URL retrieval alone still touched 14–19 phrase segments. Ranking by the live key cut phrase work to one segment, but independently checking the same cutoff on each sibling erased the gain. A single bound source now covers the ranked children. Its mask can be reused across siblings for the same generation. A warm Vortex trace went from 105 file reads (5,105,624 bytes) to 13 (1,003,072 bytes), including two footer reads, six key-phase reads and five fetch reads. Only one URL segment was needed. Native made 11 reads across the two phases after binding. The remaining latency gap warrants further CPU and startup work.
- **Parquet tradeoff.** In one warm DuckDB trace Q24 fell from 5,025,862 to 3,246,808 bytes, but rose from 38 to 49 reads, including six in a second scan. This is a 15% wall-time regression. Requesting fine page indexes for every sparse fetch pushed this to about 20 ms. Reducing workers to match the output count also failed to improve it. Neither experiment shipped.
- **Metadata.** DuckDB's constant projection blocked a count-only reduction. Q0 produced 100 batches of 100,000 rows before the change. A bound single-file snapshot with exact live cardinality can answer the reduction. Required filters still apply. Q6 already used extrema from metadata, but scheduled eight workers for one answer. It now requests one. Both queries still incur binding and file-opening costs.
- **String grouping.** In a Q23 CPU profile, list aggregation underneath grouped reduction accounted for about 22% of samples. Byte-string extrema now compare borrowed views and retain one winning index per group. The ordinary Vortex scan went from 83.93 to 80.47 ms. The pushed path still costs about 5 ms more.

### Repeated point lookups at 30 ms

The benchmark selects the trial with median ten-wave time across three trials. Baseline warm bytes and GETs come from a separate trace. Warm GETs cover seven waves. Ten-wave totals include the first wave and both cold bursts. They exclude plan open. The before and after paths differ in physical access granularity. Compare cached and uncached on the **same** revision to isolate caching.

| Reader | Warm median ms | Warm hit rate | Warm GETs | Warm bytes | 10-wave GETs | 10-wave MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Parquet baseline cached | 175.51 | 66.7% | 243 | 71,011,520 | 400 | 110.63 |
| Parquet stack uncached | 48.75 | 0% | 353 | 8,856,428 | 704 | 24.54 |
| Parquet stack cached | 46.33 | 98.4% | 13 | 175,288 | 342 | 13.09 |
| Vortex stack cached | 1.19 | 99.7% | 2 | 8,592 | 142 | 7.75 |

The old benchmark opened Parquet as a sequential scan. Two small columns hit the cache, but the roughly 290 KiB order-key chunks exceeded a 192 KiB data shard. The probe harness now requests the random-access layout used by production callers. That alone reached 46.75 ms and 387 total GETs. Sizing shards for physical reads brought that to 352. Keeping the first sparse data page's cache key stable once the dictionary is decoded brought it to 342. The budget stayed fixed. A separate open took 32.61 ms and one 524,288-byte read.

A warm miss still costs a network round trip. The cache removes 340 of 353 warm requests, but several waves contain a first access to at least one page. The 3.8× reduction in warm latency versus baseline comes mostly from avoiding whole chunks. The incremental benefit of caching on the new layout is mainly in requests and bytes.

## Reproduce

The SQL drivers use the same synthetic 10-million-row ClickBench files. Generate the files with the DataFusion driver first. Use eight cores on an otherwise idle host with local NVMe storage. Compare both revisions with the same compiler options, dataset and CPU affinity. The measurements used the samply profile with 16 codegen units, debug information disabled and affinity to CPUs 0–7. The harness checks returned values. Include the ordinary DataFusion scan as well as the native and optimized readers.

```sh
export VORTEX_SCAN=v1
queries=CB-Q1,CB-Q23,CB-Q24
cargo bench --locked --profile samply -p scandal-bench --bench datafusion_tpch_clickbench -- \
  --store nvme --sf 1 --cb-rows 10000000 --df-pushdown-filters true --first-batch \
  --partitions 8 --iters 5 --only clickbench --query "$queries" \
  --engine df-parquet,vortex-datafusion,scandal-df-pq,scandal-df-pq+opt,scandal-df-vx,scandal-df-vx+opt
cargo run --locked --manifest-path crates/scandal-duckdb/Cargo.toml --profile samply \
  --example duckdb_tpch_clickbench -- --data-dir "$PWD/target/bench-data" \
  --threads 8 --iters 5 --suite clickbench --query CB-Q0,CB-Q1,CB-Q6,CB-Q23,CB-Q24
cargo bench --locked --profile samply -p scandal-bench --bench probe_bench -- \
  --only random --store s3_30ms --iters 3
```

Set `SCANDAL_BENCH_PHASES=1` on a separate run for plans. Omit `--first-batch` for DataFusion's physical read counters. The random-probe fixture uses 6 million rows, ten waves of 1,000 addresses and the same 6 MiB data and 2 MiB pinned budgets for each format. The first wave and cold bursts in waves four and eight contribute to total requests, but are excluded from warm latency. The maximum of seven observations carries little information about tail latency.
