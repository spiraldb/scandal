# Lance V2.2 scan and sparse take results

The native materialization choice changes the result. For a clustered 1% filter on a single file, Lance went from **35.91 ms** with its heuristic to **6.80 ms** with `AllLate`. Scandal took **8.86 ms**. Across eight fragments Scandal still led that query at **4.73 ms**, with Lance at **7.77 ms** using `AllLate` and **37.06 ms** by default. Both readers can restrict those reads to about 4 MB.

For the 50% scattered filter, `AllEarly` was faster than either alternative. On the eight-fragment 0.1% scattered filter, `AllLate` nearly halved the payload but took 166.47 ms. Scandal took 30.25 ms and Lance’s heuristic took 55.94 ms. On the one-file wide projection, the direct Lance reader took 36.55 ms versus 205.71 ms for the Scandal file reader. The largest performance gap was the filtered LIMIT.

## Reading the results

Each cell gives **median milliseconds (decimal MB read in that same sample)**. Five timed rounds followed an untimed verification pass for each reader. Engines rotated between rounds. Every query ran over one million generated rows with 23 columns on warm local storage. Each process wrote its own deterministic logical input and used the same files for all engines in that process. This is an unindexed scan comparison on a shared Xeon host, with CPU affinity restricted to eight physical cores. It measures warm query construction through Arrow batch collection, including SQL planning for DataFusion. Dataset creation, file and dataset opening, validation and the 100 ms pause after LIMIT are outside the timer.

The [guide](../../crates/scandal-lance-bench/README.md) links to the upstream implementation and benchmarks. The mixed workload adapts Lance’s types to this event log. We checked every projected value and Arrow type, distinct qualifying IDs, ordered sparse positions and result counts before timing. LIMIT allows different qualifying subsets. A dash marks an inapplicable path. The direct file decoder does not apply arbitrary predicates. SQL has no positional take equivalent.

* **Lance** uses typed scanner projections and filters, or ordinal `Dataset::take`. **Known IDs** uses `take_rows` with fragment addresses prepared outside the timer.
* **AllEarly** and **AllLate** force native materialization policies. These are separate runs because choosing the faster policy for each query assumes prior knowledge.
* **DataFusion-Lance** uses the pushdown-capable Lance provider. The two direct file readers operate on one file. Scandal and Lance produce the same Arrow types using Arrow 60 and 58 respectively.
* Reads come from Lance object-store counters or Scandal pump metrics. They include OS cache hits. Canceled LIMIT reads make these counters approximate. Raw samples include operation counts and returned bytes.

## One file with default thread settings

[Raw CSV](evidence/lance-v2/default-1000000.csv)

| Workload | Lance | Known IDs | DataFusion-Lance | Scandal table | Lance file | Scandal file |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Narrow | 7.37 (10.40) | — | 8.46 (10.40) | 10.08 (10.41) | 6.65 (10.40) | 14.72 (10.41) |
| Mixed | 28.82 (45.47) | — | 29.19 (45.47) | 152.31 (45.59) | 20.39 (45.47) | 151.55 (45.59) |
| Wide | 48.18 (147.36) | — | 52.63 (147.36) | 201.73 (147.67) | 36.55 (147.36) | 205.71 (147.67) |
| Sparse take | 20.16 (8.61) | 20.84 (8.61) | — | 17.01 (12.79) | 19.91 (8.61) | 16.39 (12.79) |

| Workload | Lance default | AllEarly | AllLate | DataFusion-Lance | Scandal table | Scandal file |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Clustered 1% | 35.91 (130.80) | 45.59 (147.36) | 6.80 (3.86) | 36.94 (130.80) | 8.86 (4.01) | 8.73 (4.01) |
| Scattered 0.1% | 50.99 (134.11) | 51.28 (148.63) | 153.63 (71.52) | 54.14 (134.11) | 63.60 (134.82) | 60.16 (134.82) |
| Scattered 50% | 64.48 (28.40) | 34.32 (28.39) | 102.28 (28.39) | 66.29 (28.40) | 380.89 (28.47) | 367.72 (28.47) |
| Filtered LIMIT | 23.46 (131.92) | 24.88 (148.63) | 4.83 (1.41) | 26.29 (131.92) | 410.32 (148.94) | 409.74 (148.94) |

## Eight fragments with default thread settings

[Raw CSV](evidence/lance-v2/default-125000.csv)

| Workload | Lance | Known IDs | DataFusion-Lance | Scandal table |
| --- | ---: | ---: | ---: | ---: |
| Narrow | 4.87 (10.42) | — | 5.59 (10.42) | 4.12 (10.43) |
| Mixed | 26.70 (45.43) | — | 26.32 (45.43) | 28.86 (45.49) |
| Wide | 58.91 (147.32) | — | 63.20 (147.32) | 63.31 (147.52) |
| Sparse take | 19.26 (8.63) | 18.94 (8.63) | — | 18.53 (12.69) |

| Workload | Lance default | AllEarly | AllLate | DataFusion-Lance | Scandal table |
| --- | ---: | ---: | ---: | ---: | ---: |
| Clustered 1% | 37.06 (130.88) | 51.53 (147.32) | 7.77 (3.88) | 38.92 (130.88) | 4.73 (3.92) |
| Scattered 0.1% | 55.94 (134.25) | 51.38 (148.61) | 166.47 (71.57) | 53.90 (134.25) | 30.25 (134.38) |
| Scattered 50% | 77.16 (28.31) | 40.32 (28.31) | 113.53 (28.29) | 74.46 (28.31) | 95.75 (28.34) |
| Filtered LIMIT | 19.38 (132.02) | 20.53 (148.61) | 5.44 (1.42) | 19.94 (132.02) | 110.58 (111.90) |

## Concurrency sensitivity

A separate process set `LANCE_CPU_THREADS=8` and `LANCE_IO_THREADS=64` for each layout. Lance exposes I/O parallelism per store. Scandal’s NVMe preset permits 64 concurrent reads per file. The settings have different scopes. On eight fragments the clustered result held at 6.84 ms for Lance AllLate versus 4.22 ms for Scandal. The 18-column scan took 48.64 ms for Lance and 50.57 ms for Scandal. Scandal timings also moved between runs, so differences across processes cannot be attributed solely to the settings.

## One file with explicit thread settings

[Raw CSV](evidence/lance-v2/concurrency-1000000.csv)

| Workload | Lance | Known IDs | DataFusion-Lance | Scandal table | Lance file | Scandal file |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Narrow | 9.57 (10.40) | — | 10.68 (10.40) | 10.66 (10.41) | 7.79 (10.40) | 11.31 (10.41) |
| Mixed | 36.83 (45.47) | — | 43.68 (45.47) | 158.03 (45.60) | 34.03 (45.47) | 156.59 (45.60) |
| Wide | 52.68 (147.37) | — | 57.81 (147.37) | 206.97 (147.68) | 49.87 (147.37) | 212.49 (147.68) |
| Sparse take | 22.96 (8.58) | 22.93 (8.58) | — | 19.13 (12.75) | 23.06 (8.58) | 18.49 (12.75) |

| Workload | Lance default | AllEarly | AllLate | DataFusion-Lance | Scandal table | Scandal file |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Clustered 1% | 41.59 (130.80) | 54.99 (147.37) | 7.79 (3.86) | 42.99 (130.80) | 8.91 (4.01) | 9.23 (4.01) |
| Scattered 0.1% | 56.89 (134.08) | 53.30 (148.63) | 170.09 (71.49) | 58.61 (134.08) | 71.06 (134.79) | 73.38 (134.79) |
| Scattered 50% | 70.54 (28.41) | 34.19 (28.40) | 96.78 (28.41) | 67.35 (28.41) | 364.55 (28.48) | 384.18 (28.48) |
| Filtered LIMIT | 27.96 (131.92) | 27.87 (148.63) | 4.80 (1.41) | 29.03 (131.92) | 402.87 (148.95) | 393.17 (148.95) |

## Eight fragments with explicit thread settings

[Raw CSV](evidence/lance-v2/concurrency-125000.csv)

| Workload | Lance | Known IDs | DataFusion-Lance | Scandal table |
| --- | ---: | ---: | ---: | ---: |
| Narrow | 5.25 (10.42) | — | 6.81 (10.42) | 4.17 (10.43) |
| Mixed | 21.90 (45.47) | — | 26.27 (45.47) | 27.06 (45.53) |
| Wide | 48.64 (147.36) | — | 48.73 (147.36) | 50.57 (147.57) |
| Sparse take | 20.58 (8.63) | 18.73 (8.63) | — | 17.80 (12.71) |

| Workload | Lance default | AllEarly | AllLate | DataFusion-Lance | Scandal table |
| --- | ---: | ---: | ---: | ---: | ---: |
| Clustered 1% | 34.48 (130.88) | 43.12 (147.36) | 6.84 (3.88) | 36.80 (130.88) | 4.22 (3.92) |
| Scattered 0.1% | 48.01 (134.26) | 45.17 (148.65) | 138.33 (71.58) | 49.69 (134.26) | 25.14 (135.16) |
| Scattered 50% | 84.51 (28.34) | 49.21 (28.35) | 116.97 (28.32) | 87.06 (28.34) | 85.05 (28.38) |
| Filtered LIMIT | 19.75 (132.02) | 19.03 (148.65) | 6.42 (1.42) | 18.68 (132.02) | 91.98 (111.98) |

## Reproduction

These runs used [`f97c8428`](https://github.com/spiraldb/scandal/commit/f97c8428f1b0edc17defa0296787225925344744), Lance 14.0.3, DataFusion 54.2.0 and Ohm 1.100.0-16. The optimized build used the repository’s samply profile with the overrides below. The [upstream scanner](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/dataset/scanner.rs#L2003-L2018) describes the materialization options. The [DataFusion provider](https://github.com/lance-format/lance/blob/c7dc014f1e722ad7dcc9a731991e4f33bb8852bb/rust/lance/src/datafusion/dataframe.rs#L155-L239) forwards scan projections, filters and limits.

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
