# Cleanup on top of #387

Baseline `d7b37991`. See the [goal](ARCHITECTURE_GOAL.md) and the [testing proposal](TESTING_STRATEGY.md).

## What disappeared

- One resolved schema mapping replaces a second per-projection mapping. Expansion walks visibility and evidence wrappers once and restores only facts that remain valid in the replacement domain.
- Scandal chooses page-index work, legal morsel targets, proof order and speculative dictionary reads. Scan and split share evidence pricing. Probe and merge defer conditional reads until they become necessary.
- DuckDB supplies the validator from the actual handle. Its format wrapper and hand-written eviction list are gone. A repeated object is validated once per execution. The core publishes reusable metadata before schema adaptation.
- The DataFusion sidecar reports resident Bloom checks as compute. Its simulated I/O gate is gone. Lance page keys include file and field identity. Vortex and Lance each share a cache across an expansion's files.

## Size and remaining design work

Across Rust sources under `crates/`, the estimated production change is **−382 lines**. Core grew by 331, Parquet shrank by 586, Vortex by 60 and DuckDB by 28. Tests grew by about 288 lines. Benchmark code was flat. The count excludes blanks and line comments, separates test paths and top-level test blocks, and excludes benchmarks and generated directories. It is an estimate because inline Rust attributes and module boundaries are classified by line. The raw Rust diff across 99 files is 2,875 insertions and 2,933 deletions including tests, comments and whitespace.

The core increase comes largely from taking over page decisions and shared scheduling. The next step is to make formats supply a physical dependency description that Scandal can drive directly. Parquet still drives the refinement continuation. Lance still sets its own decoder pipeline width. The shared decoded-cache ceiling is per decoder type, capped at 128 MiB or the smaller segment capacity. It is disabled for budgets that disallow file retention. It does not enforce a single combined cap across different decoder types. Before changing these boundaries, measure retained memory, decode concurrency and throughput on mixed-format and many-file scans.

## Compatibility

Use `OpenedFile::try_new` in place of the scoped and reusable constructors. Reusability comes from the node. Handle `ReadDiscovery::Conditional` as a revisit with an optional follow-up. The old public cold-admission helpers, Lance cache-size constant and sidecar I/O gate have been removed. Page planning now lives in Scandal.

## Paired reader measurements

Each pair shows #387 → cleanup. The harness checked every measured result against DataFusion Parquet. Times include planning and consumption of the final batch. Fresh means the first query on a new session, with no OS cache flush. Warm means a reused session. The harness clears its explicit reader cache where configured. Native timings use DataFusion Parquet or Vortex DataFusion for the respective format.

Both optimized builds used the same SF1 files, eight partitions and CPUs 8–15. Four paired passes alternated which build went first. The medians use four fresh and fourteen warm observations per build and query. Native medians pool the two builds. Other compilation and test work ran on this machine. Small differences and individual outliers are inconclusive. The simulated backend records GETs, bytes transferred and unique byte coverage. Local runs did not collect those counters.

### Local NVMe

| Query | Format | Warm ms | Fresh ms | Native warm ms |
|---|---|---:|---:|---:|
| Q1 | Parquet | 137.8 → 132.6 | 139.5 → 140.4 | 146.4 |
| Q1 | Vortex | 100.5 → 89.3 | 101.0 → 96.1 | 143.6 |
| Q6 | Parquet | 39.7 → 38.4 | 40.0 → 39.3 | 47.7 |
| Q6 | Vortex | 10.4 → 10.3 | 10.5 → 10.1 | 14.8 |
| Q14 | Parquet | 55.9 → 53.5 | 55.0 → 54.6 | 70.9 |
| Q14 | Vortex | 18.0 → 18.1 | 18.6 → 17.9 | 19.2 |

### Simulated S3 with 30 ms latency

| Query | Format | Warm ms | Fresh ms | Native warm ms | Median GETs | Transferred MiB | Unique MiB |
|---|---|---:|---:|---:|---:|---:|---:|
| Q1 | Parquet | 533.1 → 529.5 | 530.0 → 530.1 | 554.4 | 66.0 → 66.0 | 49.81 → 49.81 | 49.81 → 49.81 |
| Q1 | Vortex | 417.5 → 417.9 | 422.0 → 411.3 | 531.9 | 140.0 → 140.5 | 39.28 → 39.39 | 37.96 → 37.96 |
| Q6 | Parquet | 513.1 → 513.1 | 515.9 → 515.5 | 540.0 | 84.0 → 84.0 | 49.96 → 49.96 | 49.73 → 49.73 |
| Q6 | Vortex | 335.4 → 336.0 | 336.0 → 336.4 | 488.9 | 98.5 → 100.5 | 32.94 → 32.94 | 32.94 → 32.94 |
| Q14 | Parquet | 747.6 → 748.0 | 748.3 → 749.1 | 951.2 | 119.0 → 119.0 | 69.23 → 69.23 | 69.23 → 69.23 |
| Q14 | Vortex | 465.3 → 472.1 | 467.3 → 474.4 | 540.8 | 122.5 → 122.5 | 42.07 → 42.63 | 41.72 → 41.72 |

All twelve warm medians were lower than the corresponding native reader in this sample. Local Q1 Vortex improved the most. Simulated S3 showed little change in unique byte coverage. Vortex Q6 used two more median GETs for the same rounded bytes. Remote Vortex Q14 took 6.8 ms longer in the main run and transferred 0.56 MiB more. A follow-up limited to Q14 and DataFusion Parquet plus Scandal Vortex alternated build order with another 20 warm observations each. The direction reversed for time (473.5 → 464.0 ms) and transferred bytes (42.63 → 41.97 MiB), with 121 → 125 GETs and identical 41.72 MiB unique coverage. Request grouping varied and the slowdown did not reproduce consistently. Treat request count as an open performance question.

The benchmark used `datafusion_tpch_clickbench` built with bench LTO disabled and 16 codegen units. Use the flags below with `--store nvme` and again with `--store s3 --track-ranges`. The second pass used five warm iterations, the others three. The comparison predates final DuckDB-only validation edits, test cleanup and an equivalent typed constant for the 1 GiB transfer bound.

```text
--sf 1.0 --cb-rows 10000000 --partitions 8 --iters 3 --only tpch --query Q1,Q6,Q14 --engine df-parquet,vortex-datafusion,scandal-df-pq,scandal-df-vx --first-batch
```

These results cover two formats and three queries on one machine. They do not establish a general performance lead. Remaining gaps include many-file throughput, real remote storage, Lance, peak memory, CPU cost and dependent wave counts at benchmark scale.
