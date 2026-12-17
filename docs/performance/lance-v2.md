# Lance V2.2 scan and sparse take results

The largest change since the [previous run](https://github.com/spiraldb/scandal/blob/ba6eece7ec6bb626f9e53ead10b15e67443187f4/docs/performance/lance-v2.md) was the filtered LIMIT. On a single file, Scandal’s table scan fell from **410.32 ms to 8.07 ms** and read **1.55 MB** in the median sample, down from 148.94 MB. Across eight fragments it fell from **110.58 ms to 6.30 ms**. Lance with `AllLate` took 4.59 ms and 4.72 ms respectively. Both runs used the same workload and CPU affinity on a shared host.

For a clustered 1% filter, Lance with `AllLate` took 6.88 ms on one file compared with 8.51 ms for Scandal. Across eight fragments Scandal took 3.94 ms compared with 6.91 ms for Lance with `AllLate`. Both fetched about 4 MB. Lance’s default scanner read about 131 MB.

Lance with `AllEarly` led the scattered 50% filter in both layouts. Direct wide file reads also favored Lance at 36.09 ms compared with 205.31 ms for Scandal. On eight fragments the wide table scan took 51.76 ms for native Lance, 52.47 ms for DataFusion-Lance and 53.57 ms for Scandal.

## Reading the results

Each cell gives **median milliseconds (decimal MB read in that same sample)**. Five timed rounds followed an untimed verification pass for each reader. Engines rotated between rounds. Every query ran over one million generated rows with 23 columns on warm local storage. Each process wrote its own deterministic logical input and used the same files for all engines in that process. This is an unindexed scan comparison on a shared Xeon host, with CPU affinity restricted to eight physical cores. A process check before and during each pass guarded against concurrent benchmarks and builds. The harness measures warm query construction through Arrow batch collection, including SQL planning for DataFusion. Dataset creation, file and dataset opening, validation and the 100 ms pause after LIMIT are outside the timer.

The [guide](../../crates/scandal-lance-bench/README.md) links to the upstream implementation and benchmarks. The mixed workload adapts Lance’s types to this event log. We checked every projected value and Arrow type, distinct qualifying IDs, ordered sparse positions and result counts before timing. LIMIT allows different qualifying subsets. A dash marks an inapplicable path. The direct file decoder does not apply arbitrary predicates. SQL has no positional take equivalent.

* **Lance** uses typed scanner projections and filters, or ordinal `Dataset::take`. **Known IDs** uses `take_rows` with fragment addresses prepared outside the timer.
* **AllEarly** and **AllLate** force native materialization policies. These are separate runs because choosing the faster policy for each query assumes prior knowledge.
* **DataFusion-Lance** uses the pushdown-capable Lance provider. The two direct file readers operate on one file. Scandal and Lance produce the same Arrow types using Arrow 60 and 58 respectively.
* Reads come from Lance object-store counters or Scandal pump metrics. They include OS cache hits. Canceled LIMIT reads make these counters approximate. Raw samples include operation counts and returned bytes.

## One file with default thread settings

[Raw CSV](evidence/lance-v2/default-1000000.csv)

| Workload | Lance | Known IDs | DataFusion-Lance | Scandal table | Lance file | Scandal file |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Narrow | 7.18 (10.40) | — | 7.86 (10.40) | 14.04 (10.41) | 5.93 (10.40) | 9.89 (10.41) |
| Mixed | 24.48 (45.40) | — | 29.90 (45.40) | 145.46 (45.52) | 20.59 (45.40) | 153.93 (45.52) |
| Wide | 45.20 (147.29) | — | 51.67 (147.29) | 200.56 (147.60) | 36.09 (147.29) | 205.31 (147.60) |
| Sparse take | 19.50 (8.64) | 19.70 (8.64) | — | 16.69 (12.84) | 19.22 (8.64) | 16.30 (12.84) |

| Workload | Lance default | AllEarly | AllLate | DataFusion-Lance | Scandal table | Scandal file |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Clustered 1% | 34.95 (130.80) | 45.28 (147.29) | 6.88 (3.86) | 37.71 (130.80) | 8.51 (4.01) | 8.69 (4.01) |
| Scattered 0.1% | 51.32 (134.19) | 49.87 (148.56) | 148.69 (71.60) | 51.46 (134.19) | 63.40 (134.82) | 65.10 (134.82) |
| Scattered 50% | 62.13 (28.33) | 33.56 (28.32) | 96.63 (28.33) | 61.69 (28.33) | 387.55 (28.40) | 373.81 (28.40) |
| Filtered LIMIT | 24.18 (131.92) | 22.38 (148.56) | 4.59 (1.41) | 23.69 (131.92) | 8.07 (1.55) | 7.67 (1.55) |

## Eight fragments with default thread settings

[Raw CSV](evidence/lance-v2/default-125000.csv)

| Workload | Lance | Known IDs | DataFusion-Lance | Scandal table |
| --- | ---: | ---: | ---: | ---: |
| Narrow | 4.89 (10.42) | — | 5.58 (10.42) | 4.20 (10.43) |
| Mixed | 23.65 (45.38) | — | 24.34 (45.38) | 33.70 (45.44) |
| Wide | 51.76 (147.27) | — | 52.47 (147.27) | 53.57 (147.48) |
| Sparse take | 19.82 (8.79) | 19.58 (8.79) | — | 18.64 (12.91) |

| Workload | Lance default | AllEarly | AllLate | DataFusion-Lance | Scandal table |
| --- | ---: | ---: | ---: | ---: | ---: |
| Clustered 1% | 32.95 (130.88) | 44.28 (147.27) | 6.91 (3.88) | 36.41 (130.88) | 3.94 (3.92) |
| Scattered 0.1% | 46.49 (134.42) | 46.35 (148.56) | 143.61 (71.74) | 48.14 (134.42) | 26.62 (135.46) |
| Scattered 50% | 57.97 (28.26) | 34.33 (28.26) | 93.93 (28.24) | 58.27 (28.26) | 59.59 (28.29) |
| Filtered LIMIT | 13.74 (132.02) | 14.08 (148.56) | 4.72 (1.42) | 15.79 (132.02) | 6.30 (2.48) |

## Concurrency sensitivity

A separate process set `LANCE_CPU_THREADS=8` and `LANCE_IO_THREADS=64` for each layout. Lance exposes I/O parallelism per store. Scandal’s NVMe preset permits 64 concurrent reads per file. The settings have different scopes. On eight fragments Scandal took 3.86 ms for the clustered filter and 5.93 ms for the filtered LIMIT. Lance with `AllLate` took 7.31 ms and 4.78 ms respectively. Scandal timings also moved between runs, so differences across processes cannot be attributed solely to the settings.

## One file with explicit thread settings

[Raw CSV](evidence/lance-v2/concurrency-1000000.csv)

| Workload | Lance | Known IDs | DataFusion-Lance | Scandal table | Lance file | Scandal file |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Narrow | 7.91 (10.40) | — | 8.89 (10.40) | 9.96 (10.41) | 6.89 (10.40) | 9.44 (10.41) |
| Mixed | 26.13 (45.33) | — | 28.83 (45.33) | 150.03 (45.44) | 23.27 (45.33) | 152.56 (45.44) |
| Wide | 44.37 (147.22) | — | 46.65 (147.22) | 198.63 (147.52) | 41.87 (147.22) | 189.34 (147.52) |
| Sparse take | 20.80 (8.71) | 20.76 (8.71) | — | 16.13 (12.90) | 20.48 (8.71) | 15.56 (12.89) |

| Workload | Lance default | AllEarly | AllLate | DataFusion-Lance | Scandal table | Scandal file |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Clustered 1% | 38.73 (130.80) | 48.62 (147.22) | 6.73 (3.86) | 40.96 (130.80) | 8.47 (4.01) | 8.49 (4.01) |
| Scattered 0.1% | 53.34 (134.18) | 49.55 (148.49) | 152.46 (71.59) | 54.23 (134.18) | 64.51 (134.78) | 71.77 (134.77) |
| Scattered 50% | 62.45 (28.26) | 32.97 (28.25) | 96.07 (28.25) | 63.13 (28.26) | 360.25 (28.32) | 372.90 (28.32) |
| Filtered LIMIT | 22.11 (131.92) | 24.66 (148.49) | 4.58 (1.41) | 26.83 (131.92) | 7.73 (1.55) | 7.70 (1.55) |

## Eight fragments with explicit thread settings

[Raw CSV](evidence/lance-v2/concurrency-125000.csv)

| Workload | Lance | Known IDs | DataFusion-Lance | Scandal table |
| --- | ---: | ---: | ---: | ---: |
| Narrow | 5.23 (10.42) | — | 5.76 (10.42) | 4.51 (10.43) |
| Mixed | 24.48 (45.54) | — | 26.89 (45.54) | 31.40 (45.60) |
| Wide | 47.72 (147.43) | — | 49.83 (147.43) | 52.01 (147.62) |
| Sparse take | 19.81 (8.62) | 20.45 (8.62) | — | 18.21 (12.67) |

| Workload | Lance default | AllEarly | AllLate | DataFusion-Lance | Scandal table |
| --- | ---: | ---: | ---: | ---: | ---: |
| Clustered 1% | 35.05 (130.88) | 45.07 (147.43) | 7.31 (3.88) | 37.58 (130.88) | 3.86 (3.92) |
| Scattered 0.1% | 48.68 (134.26) | 45.64 (148.72) | 139.40 (71.58) | 48.50 (134.26) | 24.95 (135.22) |
| Scattered 50% | 57.04 (28.42) | 33.89 (28.42) | 97.00 (28.40) | 58.34 (28.42) | 73.04 (28.45) |
| Filtered LIMIT | 15.63 (132.02) | 16.68 (148.72) | 4.78 (1.42) | 18.25 (132.02) | 5.93 (2.31) |

## Reproduction

The benchmark ran at [`2da3783b`](https://github.com/spiraldb/scandal/commit/2da3783b204bf750118608c18e3a3331641a3987) including develop through [`7a45fca7`](https://github.com/spiraldb/scandal/commit/7a45fca7bb2ce93405731c9133516b1111819636), with Lance 14.0.3, DataFusion 54.2.0 and Ohm 1.100.0-16. The optimized build used the repository’s samply profile with the overrides below. The [upstream scanner](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/scanner.rs#L2003-L2018) describes the materialization options. The [DataFusion provider](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/datafusion/dataframe.rs#L155-L239) forwards scan projections, filters and limits.

```sh
CARGO_PROFILE_SAMPLY_CODEGEN_UNITS=16 CARGO_PROFILE_SAMPLY_DEBUG=false CARGO_PROFILE_SAMPLY_INCREMENTAL=false \
  cargo +ohm -Zohm-defaults=no build --locked --profile samply -p scandal-lance-bench
for size in 1000000 125000; do
  taskset -c 0-7 target/samply/scandal-lance-bench 1000000 5 "$size"
done
for size in 1000000 125000; do
  LANCE_CPU_THREADS=8 LANCE_IO_THREADS=64 taskset -c 0-7 target/samply/scandal-lance-bench 1000000 5 "$size"
done
```
