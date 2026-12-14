# Public S3 and buffered NVMe

The [DataFusion taxi example](../../../crates/scandal-bench/examples/taxi_df.rs)
scanned the public November 2023 NYC taxi data through native and Scandal
readers. All 224 SQL executions agreed on both output values, including
across formats, storage paths and process restarts. These are checks of
the complete aggregate output. They do not compare every input record.

| Workload | Trips | Sum of floored tips in cents |
| --- | ---: | ---: |
| Selective | 414,513 | 447,249,131 |
| Dense | 3,339,715 | 1,208,332,780 |
| Limit | 1,024 | 204,800 |

The selective query filters distance, fare and positive tips. Dense reads
every tip. Limit takes 1,024 tips of exactly two dollars before aggregation,
so arbitrary row order does not affect the result. A blocking aggregate
makes first batch very close to completion. The ordered prefix and dynamic
Top-K checks are separate [SQL host tests](hosts.md).

## Serial comparison

Each entry is native → Scandal in ms. Four rounds rotate the starting
reader, reusing per-reader contexts and a shared S3 client. Within each
format native ran first in three of the four rounds. This leaves potential
order bias in the presence of caches and changing load. p95 is the
largest observation with so few trials. The paired percent is the median
of within-round changes. A ratio of the two medians may differ.

| Store | Workload | Format | p50 | p95 | Paired change |
| --- | --- | --- | ---: | ---: | ---: |
| NVMe | Dense | Parquet | 24.21 → 21.84 | 32.06 → 25.83 | −9.5% |
| NVMe | Dense | Vortex | 20.33 → 18.46 | 22.03 → 20.46 | −10.5% |
| NVMe | Limit | Parquet | 6.20 → 5.97 | 7.25 → 6.55 | −5.4% |
| NVMe | Limit | Vortex | 8.06 → 5.40 | 9.46 → 6.69 | −30.1% |
| NVMe | Selective | Parquet | 76.98 → 40.00 | 101.46 → 44.75 | −47.0% |
| NVMe | Selective | Vortex | 28.56 → 28.60 | 36.64 → 31.45 | −1.7% |
| S3 | Dense | Parquet | 166.65 → 150.68 | 325.80 → 236.15 | −24.4% |
| S3 | Dense | Vortex | 132.11 → 147.17 | 207.36 → 228.93 | +17.8% |
| S3 | Limit | Parquet | 263.29 → 101.84 | 265.39 → 109.98 | −59.1% |
| S3 | Limit | Vortex | 217.33 → 59.03 | 355.87 → 80.45 | −72.7% |
| S3 | Selective | Parquet | 383.49 → 246.57 | 516.95 → 319.83 | −42.1% |
| S3 | Selective | Vortex | 461.75 → 202.96 | 517.76 → 324.91 | −56.1% |

The [serial samples](taxi.csv) use one process per workload and backend.
A separate [eight-round S3 dense repeat](taxi-dense-confirmation.csv)
found Parquet −21.4% and Vortex +0.8%. Vortex pairs ranged from −29.4%
to +92.7%. Its apparent dense loss is inconclusive. The [initial run](taxi-concurrent.csv)
overlapped two processes and used different CPU sets. Keep it separate.
The machine also had unrelated builds running. Neither remote latency
nor client caching was controlled. No new ordering, windows or dictionary
opt-in were active. These results compare readers, not policy variants.

## Reproduce

The [Parquet](https://vortex-public-benchmark-fixtures.s3.us-east-1.amazonaws.com/random-access/v1/random_access/taxi/taxi.parquet)
and [Vortex](https://vortex-public-benchmark-fixtures.s3.us-east-1.amazonaws.com/random-access/v1/taxi/taxi.vortex)
objects were read unsigned from us-east-1. Buffered local copies named
`taxi.parquet` and `taxi.vortex` on the NVMe RAID matched the respective
object ETags by MD5, `102d2679896dd0155d80b6d208597842` and
`06d62fd71a86c81f9661ea1b40810cd7`. OS page cache was warm.
The pinned native readers are parquet-rs 60.2.0 with pushdown and page
indexes and Vortex DataFusion v1. The session uses eight target partitions
on four CPUs. Timings start before SQL planning, exclude setup and end at
stream exhaustion. The CSV includes setup separately.

Use the trusted Ohm shell and Cargo's emitted executable. These commands
read the public objects again.

```sh
cargo +ohm --config profile.samply.codegen-units=16 --config profile.samply.debug=false \
  build --profile samply --locked -p scandal-bench --features taxi-s3 --example taxi_df
for query in dense limit selective; do
  taskset -c 20-23 "$binary" 4 s3 "$query"
  taskset -c 20-23 "$binary" 4 "$mirror" "$query"
done
taskset -c 20-23 "$binary" 8 s3 dense
```
