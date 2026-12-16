# Eight-worker SQL on local NVMe

## Scandal versus native readers

This study records the earlier Xeon run. See the [current results](../../results.md) for the measurements used in the [README](../../../README.md#benchmark-results). The [archived samples](warm.csv) contain five timings in milliseconds for each side of all 124 comparisons. In the table below, each cell counts queries where Scandal took **longer** than the corresponding reader.

| Suite | DataFusion Parquet | DataFusion Vortex | DuckDB Parquet | DuckDB Vortex |
| --- | ---: | ---: | ---: | ---: |
| TPC-H SF1 | 6/22 | 16/22 | 18/22 | 13/22 |
| Synthetic ClickBench, 10M rows | 4/9 | 2/9 | 7/9 | 2/9 |

A few queries have a large effect. DataFusion Vortex Q17 took 60.70 ms with Scandal and 138.44 ms with upstream v1. DuckDB Vortex CB-Q24 went the other way at 14.44 ms with Scandal and 7.69 ms with v1. Small differences can be run-to-run noise.

We ran DataFusion 56 and DuckDB 2.0 on a GCP Intel Xeon VM at 2.80 GHz, pinned to CPUs 0–7. DataFusion used eight partitions and eight Tokio threads. DuckDB used eight threads. The hosts ran separately. Within each host the readers used the same files. These development workloads use host-specific SQL.

Both harnesses ran all six reader modes. We compare the optimizer-enabled Scandal modes with the host’s built-in Parquet reader and upstream Vortex v1. Each timed run includes SQL planning and execution through final output, excluding registration and answer checks. Each variant warmed up once. Both harnesses checked results against native Parquet. The filesystem cache stayed warm.

## Effect of shorter Tokio turns

We compared DataFusion on the parent revision (`adf972da`) with this change on the same node. Each cell shows the median elapsed time in milliseconds before → after and the change in elapsed time. [Paired samples](pair.csv) include four warm runs per revision on each of two CPU sets. We pooled all eight samples for each median. Native Parquet is the unchanged control.

| Query | Native Parquet | Scandal Parquet | Scandal Vortex |
| --- | ---: | ---: | ---: |
| TPC-H SF10 Q12 | 513.94 → 522.12 (+1.6%) | 434.18 → 404.70 (−6.8%) | 290.89 → 282.58 (−2.9%) |
| TPC-H SF10 Q17 | 810.24 → 812.08 (+0.2%) | 1019.27 → 849.69 (−16.6%) | 433.99 → 391.50 (−9.8%) |
| CB-Q1 | 7.15 → 7.46 (+4.3%) | 9.00 → 10.01 (+11.3%) | 7.78 → 8.32 (+6.9%) |
| CB-Q20 | 83.26 → 83.64 (+0.5%) | 95.99 → 91.40 (−4.8%) | 25.21 → 26.60 (+5.5%) |

The largest gain was Q17. Scandal Parquet still trailed native by about 38 ms. Shorter turns cost around 1 ms on Parquet CB-Q1, where the native control also varied. CB-Q20 moved in opposite directions for the two formats. These four queries do not establish a suite-wide improvement.

The measured Tokio driver returns control after one inline compute operation. It can publish smaller batches so a dropped stream never strands claimed rows. Scans with an explicit host memory accountant retain the previous budget of up to 16 operations. A pause between a filter and a reduction can otherwise leave the only input grant unavailable to a peer. This comparison used the default runtime without that accountant. DuckDB drives its own workers and its scheduling policy is unchanged.

## Reproduce

Use the [local build instructions](../../V1.md#reproduce) with Ohm, 16 codegen units and `CARGO_PROFILE_SAMPLY_DEBUG=false`. Build the locked `datafusion_tpch_clickbench` benchmark and the DuckDB workspace’s `duckdb_tpch_clickbench` example separately. Set `DF` and `DUCK` to the resulting binaries. Use a shared `target/bench-data` on NVMe. The DataFusion harness generates the inputs if needed.

```sh
export VORTEX_SCAN=v1
taskset -c 0-7 "$DF" --sf 1 --cb-rows 10000000 --df-pushdown-filters true \
  --first-batch --store nvme --partitions 8 --iters 5
taskset -c 0-7 "$DUCK" --suite all --threads 8 --iters 5
```

For the scheduling comparison build the same benchmark at `adf972da` and at the revision containing this report. Set `BASE` to the first binary and `DF` to the second. Generate the SF10 fixture before timing either side. Run both binaries concurrently on separate physical cores and swap CPU sets for the second pass.

```sh
run_pair_member() {
  taskset -c "$1" "$2" --sf 10 --cb-rows 10000000 --df-pushdown-filters true \
    --first-batch --store nvme --partitions 8 --iters 4 \
    --engine df-parquet,scandal-df-pq+opt,scandal-df-vx+opt --query Q12,Q17,CB-Q1,CB-Q20
}
for cpu in 0 8; do
  other=$((8 - cpu))
  run_pair_member "$cpu-$((cpu + 7))" "$BASE" > "base-$cpu.txt" &
  pid=$!
  run_pair_member "$other-$((other + 7))" "$DF" > "candidate-$other.txt"
  wait "$pid"
done
```
