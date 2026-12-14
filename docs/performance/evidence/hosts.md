# SQL host qualification

[The four queries](../../../scripts/evidence_hosts.tsv) use one generated
ClickBench-style `hits` table. The selective two-column predicate projects
three fields and sorts by unique watch ID for exact comparison. Ordered LIMIT
returns the first 100 qualifying IDs and their user IDs. Top-K asks for the
32 largest event times and their watch IDs, with unique times and no static
filter. The aggregate mixes COUNT, MIN, MAX and an integer SUM. These are
end-to-end SQL workloads, including sorting and planning.

| Host | Native Parquet | Native Vortex | Scandal |
| --- | --- | --- | --- |
| DataFusion 56.0.0 | parquet-rs 60.2.0 with filter pushdown, reordering and page index | vortex-datafusion v1 with `scan_v2=false` | Parquet and Vortex providers with optimizer rules |
| DuckDB 2.0.0 | built-in `read_parquet` | `read_vortex` in v1 mode | `scandal_parquet` and `scandal_vortex` table functions |

Both workspaces pin Vortex to `f76cabae2ba99fb8d7291ffa7b9dd59b1b2e712f`.
The DuckDB test links libduckdb. The version of a standalone CLI does not
determine the version under test.

## Measured results

All **2,304 timed SQL executions** passed full result comparisons, with
**one million input rows per execution**. The four result sizes were
6,135, 100, 32 and 1. See the [1,152 matched pairs](hosts-pairs.csv),
[192 summaries](hosts-summary.csv), [process samples](hosts-processes.csv)
and [fixture and executable hashes](hosts-manifest.json). The shared
Scandal sources matched `d17a1857`, including the default-off setting for
partial dictionary evaluation. The machine was a shared Xeon VM.

Warm median completion in milliseconds at four workers, **Scandal / native**
in each cell. The six trials reverse reader order on alternate runs.

| Host and storage | Format | Selective | Ordered LIMIT | Top-K | Mixed aggregate |
| --- | --- | ---: | ---: | ---: | ---: |
| DataFusion local | Parquet | 7.68 / 8.02 | 4.65 / 5.94 | 13.21 / 13.17 | 4.24 / 13.07 |
| DataFusion local | Vortex | 5.45 / 6.08 | 4.04 / 4.18 | 5.22 / 8.75 | 2.26 / 3.95 |
| DuckDB local | Parquet | 8.96 / 9.51 | 5.21 / 5.15 | 11.80 / 22.05 | 14.58 / 14.91 |
| DuckDB local | Vortex | 7.85 / 6.68 | 4.68 / 3.07 | 13.24 / 17.85 | 3.93 / 2.43 |
| DataFusion delayed | Parquet | 132.52 / 321.13 | 67.02 / 257.54 | 70.63 / 107.68 | 66.53 / 139.92 |
| DataFusion delayed | Vortex | 40.31 / 137.09 | 68.02 / 100.87 | 68.76 / 71.92 | 34.10 / 68.07 |

The largest median paired slowdown was the **DuckDB Vortex mixed
aggregate** at one worker, warm. Scandal took 7.07 ms versus 2.77 ms.
Individual ratios ranged from 1.63 to 3.37 with a median of 2.49. On
DataFusion the warm Vortex selective scan also trailed locally at one
worker (10.80 versus 6.64 ms). At eight workers it took 5.25 versus
6.11 ms. That corresponds to 93 to 190 million logical input rows/s
for Scandal and 151 to 164 million for native. The input rate includes
pruned rows. The slowest individual Scandal query was the delayed
one-worker Parquet selective scan at 168.44 ms.

### Physical checks

* DataFusion used ScandalAggExec for the mixed aggregate. Both ordered
  queries used ScandalExec with dynamic filters and zone ordering in the
  diagnostic plans. In particular, H-LIMIT also runs as a dynamic Top-K
  and cannot establish early cancellation on a plain LIMIT. All 192 timed Scandal Top-K executions had a published
  event-time bound, at least one dynamically pruned zone and fewer than
  one million scan output rows. On delayed Parquet the median number of
  rows emitted by the scan grew from 100,000 to 800,000 as workers rose
  from one to eight. The final SQL result always had 32 rows.
* DuckDB's separate Top-K diagnostics showed the optional event-time
  filter on both Scandal scans. With one worker each scan still emitted
  all one million rows. At 2, 4 and 8 workers the respective Parquet scan
  counts were 400,000, 396,608 and 296,608. Vortex emitted 344,640,
  606,784 and 328,256. These diagnostic counts cannot establish how
  often the filter removed rows in the timed DuckDB runs. DuckDB's native
  Top-K plans used a separate semi-join and row-address fetch. The
  timings include this difference in physical plans.
* Warm delayed Parquet Top-K at four workers reached first SQL output in
  70.61 versus 107.68 ms. Scandal requested 1,989,699 bytes in 16 GETs
  versus 994,855 bytes in eight, with peak concurrency eight versus four.
  The native path also paid for one HEAD during planning. Median planning
  took 0.96 versus 32.81 ms, accounting for much of the elapsed gap.
  Sorting and aggregation can hold SQL output until near completion.
* The 72 timed processes took 148.64 seconds combined and consumed 82.53
  CPU seconds. Maximum process RSS was 179.73 MiB. This shared-host
  qualification does not isolate a policy change or establish a rollout
  threshold.

## Reproduction

From the workspace root on Linux, build both binaries with the same
optimization settings. This run used Ohm 1.100.0-16. Keep local Ohm
configuration scoped to each build.
Use the `executable` field for the named target in each JSON log. Running
the script requires Python 3.11 or later and GNU timeout. The example uses
`jq` to select each executable and `taskset` for affinity.

```sh
logs=$(mktemp -d)
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
    build --profile samply --locked -p scandal-bench --bench datafusion_tpch_clickbench \
    --message-format=json > "$logs/df-host.jsonl"
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
    test --profile samply --locked --manifest-path crates/scandal-duckdb/Cargo.toml \
    -p scandal-duckdb --test duckdb_vtab_e2e --no-run --message-format=json > "$logs/duck-host.jsonl"
df=$(jq -r 'select(.target.name == "datafusion_tpch_clickbench" and .executable) | .executable' "$logs/df-host.jsonl")
duck=$(jq -r 'select(.target.name == "duckdb_vtab_e2e" and .executable) | .executable' "$logs/duck-host.jsonl")
taskset -c 0-2,4-8 python3 -B scripts/evidence_hosts.py \
    --df "$df" --duck "$duck" --output target/host-run
```

Adjust CPU affinity for the machine. For a quick correctness run use the
`ci` profile and append `--rows 100000 --workers 2 --trials 2`. The full
run uses one million input rows and six trials each at 1, 2, 4 and 8 target
partitions and Tokio workers or DuckDB threads. Every even trial reverses
both reader order and worker-count order. Each host compares every value
in order from all four readers, including every timed repetition, against
the first result for that query in the same process. DataFusion compares its retained batches
after end of stream. DuckDB compares extracted integer values after
`duckdb_query` materializes the result. The script rejects missing,
duplicated or reordered samples and aborts on a failed process.

## Interpreting results

* `fresh-session` starts with a new catalog after table registration or view
  creation. `warm` replans the same SQL in that session. OS caches and
  process-wide state can persist. Neither measurement represents cold
  storage. The benchmark's `NVMe` label selects the local file path.
  Here `target/bench-data` was on the VM's ext4 root volume.
* DataFusion also uses a throttled local store at 30 ms, 100 MiB/s and a
  3 MiB burst. The store resets per execution. Registration is unthrottled.
  Native listing tables can issue HEAD during planning. Scandal starts
  with object sizes. Report that difference when comparing times. Store
  GETs, HEADs, requested bytes and peak concurrent requests are sampled at
  SQL completion. Byte counters charge ranges before the simulated wait.
  They can include requests abandoned before delivery. No remote bucket is accessed.
* `pairs.csv` holds both readers' times for each trial. DataFusion reports
  planning, first nonempty SQL batch and end of stream from submission.
  DuckDB reports materialized completion only. Blank cells indicate
  unavailable measurements. `summary.csv` gives median and nearest-rank
  p95 completion, plus the median and range of paired Scandal/native
  completion ratios. At six trials p95 is the maximum. The range describes
  observed variation, without implying a confidence interval.
* The DataFusion check requires ScandalAggExec for the aggregate and
  ScandalExec for the other queries. On Top-K, `published` means the final
  filter snapshot references event time. Inspect `scan_rows` and
  `dynamic_zones` separately to see whether the scan avoided work.
  DuckDB's separate `EXPLAIN ANALYZE` checks each Scandal function and its
  dynamic event-time filter. The diagnostic row counts describe those
  executions only. Trial zero captures plans outside the timing matrix.
* `manifest.json` records affinity and hashes of binaries and inputs.
  `processes.csv` records CPU, wall time and peak RSS for each process,
  including setup, validation and both reader pairs. These numbers cannot
  isolate per-query CPU, retained memory or cancellation waste.
