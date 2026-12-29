# Benchmarking guide

Measure physical work first (reads, bytes, unique byte union, rows, evaluations, allocations), then compare builds on the smallest real workload that exercises the changed path before running whole queries.

## Quick A/B comparison on a busy machine (`benchmarks/ab.py`)

`benchmarks/ab.py` alternates two Linux commands in short `SIGSTOP`/`SIGCONT` slices on locked, pinned cores so background load affects both equally. Each round swaps which command starts. CPU ratios are reproducible to roughly 1–2% on a busy machine; multi-worker wall ratios are roughly 5%.

```sh
benchmarks/ab.py -w 1 -r 3 -- COMMAND_A -- COMMAND_B
```

`ab.py` reads medians from either:

- `sample,wall_ns,cpu_ns,...` lines printed by `duckdb_native_suites` when `SCANDAL_ANSWER` is set (repetitions are its third argument), or
- the table printed by `scandal-next-datafusion`'s `compare` example with `--reps N`.

**Slice sizing and confirmation:** when a multi-worker query's duration approaches `ab.py`'s default 100 ms slice, wall ratios become noisy. Shrink `-s` (for example 5–20 ms) and increase repetitions so both arms alternate several times per iteration. Confirm regressions over 10–15% with A/A controls and rotated fresh-process runs.

## Build profiles and profiling

- `[profile.samply]`: release optimization with full debuginfo and LTO disabled (`Cargo.toml`) for `samply` flamegraphs.
- `[profile.bench_assert]`: release optimization with `debug-assertions = true`.
- After checking physical work counters (`Scan::stats` and `--features counters`), profile hotspots with `samply`, bare-metal `perf stat` (watch for `IPC < 0.9`, `branch-misses > 1%`, and L1/LLC misses), or `valgrind --tool=cachegrind` where PMU counters are unavailable.

## Measurement hygiene

- **Verify full answers, not row counts.** Always compare complete query outputs against a native baseline (handling float tolerances and unordered tie-breakers); row counts alone can miss silent wrong results such as a merged common subplan computing the wrong average.
- **Control glibc malloc trimming on Linux.** Default glibc trimming returns heap pages to the OS and re-faults them, swinging repeated in-process wall times by up to ~70% and distorting minor-fault CPU. Compare wall times with `MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000` (and report default-allocator numbers alongside when allocator behavior matters). Avoid freeing millions of small comparison allocations right before a timed iteration.
- **Do not equate per-thread glibc arenas with live memory.** Per-thread arenas can retain hundreds of MiB of freed heap as process RSS; inspect live memory with `mallinfo2` or `MALLOC_ARENA_MAX=1`.
- **Compare multi-worker CPU at the same worker count.** Always compare multi-worker CPU time against a control run at the same worker count rather than against 1 worker, because threads share cores, caches, and SMT execution units.
- **Check scaling against the parallelism lower bound.** Judge scaling from 1 worker up to the hardware core count (never beyond it) against `ideal = max(necessary_cpu / workers, longest_uncuttable_piece, device_time)`, tracking CPU over necessary CPU, time until all workers have work, and worker idle time split by read wait versus peer wait.
- **Separate cold vs warm and OS page cache.** Record registration and fresh-session timings separately from warm iterations. Use `/proc/self/io` (`read_bytes`/`rchar`) or `POSIX_FADV_DONTNEED` eviction on an isolated copy when separating Linux page-cache hits from device reads.
- **Published numbers requirements.** Published suite numbers use TPC-H and TPC-DS at scale factor 10 or larger and all 100 million ClickBench rows, on multi-file tables, with every answer verified equal to the baseline. Explicitly state whenever object storage is simulated.

## Benchmark suites and arms

- **DataFusion SQL comparison:** `crates/scandal-next-datafusion/examples/compare.rs` runs SQL files (such as `crates/scandal-next-datafusion/examples/queries/tpch.sql`) across native DataFusion Parquet, upstream Vortex V2, and ScanDAL with exact row comparison.
- **DuckDB SQL comparison:** `crates/scandal-duckdb/examples/duckdb_native_suites.rs` runs TPC-H and ClickBench across native DuckDB readers and ScanDAL; `benchmarks/arms/upstream/` compiles the same harness with `--features upstream` as `vortex_native_suites` for upstream Vortex V1/V2 baselines.
- **Paired arm orchestration (`benchmarks/arms/`):** `benchmarks/arms/build.sh` builds the release arms and `benchmarks/arms/run.py` rotates starting arms across fresh warmed processes for DataFusion and DuckDB (Parquet and Vortex), hashing framed answers (doubles rounded to 10 significant figures, floats to 6, unordered outputs sorted with tie-breakers) and aggregating results via `benchmarks/arms/summary.py`. `benchmarks/arms/streams/` exercises 1, 4, and 16 concurrent clients over local files and a throttled 30 ms / 100 MiB/s HTTP server.
- **Polars comparison (`benchmarks/polars/`):** `benchmarks/polars/compare.py` and `benchmarks/polars/replay.py` compare native Polars (streaming and in-memory) against `scandal-next-polars` on SF10 TPC-H Parquet; see [`benchmarks/polars/README.md`](../benchmarks/polars/README.md).
- **Random-access epoch reads:** `crates/scandal-next-datafusion/examples/epoch.rs` benchmarks shuffled physical-position `Gather` (`NextTable::take`) lookups.
- **Microbenchmarks:** `crates/scandal-next-list/benches/lists.rs` (Divan list-mapping kernel benchmark) and `crates/scandal-duckdb/benches/decimal_export.rs` (Divan DuckDB `ArrayExporter` decimal benchmark).

## Publishing results to the website (`benchmarks/bench.py`)

[`benchmarks/results.json`](../benchmarks/results.json) holds one record per query (`suite`, `host`, `format`, `query`, `baseline_wall_ms`, `scandal_wall_ms`, `baseline_cpu_ms`, `scandal_cpu_ms`, `runs`, plus optional `baseline`, `group`, `note`). `benchmarks/bench.py` validates the JSON and generates `docs/benchmarks.html` and the per-suite pages (`docs/benchmark-*.html`), needing only Python 3.11:

```sh
python3 benchmarks/bench.py validate
python3 benchmarks/bench.py render
python3 benchmarks/bench.py render --check
python3 -m unittest discover -s benchmarks
```

Preview the generated site locally with `python3 -m http.server 8000 --bind 127.0.0.1 --directory docs`.
