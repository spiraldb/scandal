# Scaling by physical core, 17 December 2026

[Interactive chart](../../benchmarks.html#scaling) · [Warm samples in milliseconds](samples.csv)

We used one logical CPU per physical core on a 2.80 GHz Xeon guest. We excluded the SMT siblings on CPUs 16–31. For each point we pinned the process with Linux `taskset` to CPUs 0 through N−1 and set DuckDB threads or DataFusion target partitions to N. We measured 1, 2, 4, 6, 8, 12 and 16 cores. CPUs 0–7 share NUMA node 0 and CPUs 8–15 share node 1. Memory placement followed OS policy. The chart excludes separate placement and allocator experiments.

## Inputs and readers

- DuckDB 2.0 (`duck`) read single files. Its example prints SF1 unconditionally. The directory named `tpchgen_sf1` pointed to the SF10 fixtures with 59,986,052 line items and 15,000,000 orders. DataFusion 56 (`df`) used 16 shards for SF10. Compare readers within one host and format.
- Q1, Q6 and Q12 are a TPC-H-derived subset. ClickBench uses 10 million synthetic rows. CB-Q2 combines SUM, COUNT and AVG. CB-SUM and CB-AVG isolate two aggregates. CB-Q23 filters strings, groups and ranks. Only DuckDB has matched CB-Q23 measurements, at 1, 4, 8 and 16 cores.
- `bcf54763` identifies [the original ScanDAL revision](https://github.com/spiraldb/scandal/commit/bcf54763b1983e94ef0edefba38421a851dcce6b). `combined` identifies a local DuckDB build combining [columnar zone statistics in #329](https://github.com/spiraldb/scandal/pull/329) at `75785237` and [DuckDB read allocation in #330](https://github.com/spiraldb/scandal/pull/330) at `df999d43`.
- `native` denotes the host’s Parquet reader (`pq`) or upstream Vortex v1 (`vx`). The DuckDB native samples came from the combined run. All DataFusion samples came from the original run.

## Reading the measurements

The SQL examples ran on local NVMe with one warmup and three measured executions per reader and query. We kept DuckDB’s `samples_ms` and DataFusion’s warm `final_ms` values. DuckDB checked answers against native Parquet. The combined run and the separate original CB-Q23 run collected process counters outside the timed interval.

Each point uses the median of the three samples. The SF10 total adds the three query medians at each core count. Speedup divides each series’ own one-core time by its time at N cores. A steeper curve can still correspond to a slower query, so compare elapsed times too.

Short queries are sensitive to scheduling and run order. Three warm samples give limited precision. Results above eight cores also reflect placement across two NUMA nodes. These timings cannot establish cold-storage or network throughput.

Run `python3 benchmarks/bench.py render --check` from the repository root to validate coverage and check the chart data against the CSV.
