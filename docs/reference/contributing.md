# Contributing

The ScanDAL crates use two Cargo workspaces: the root workspace ([`Cargo.toml`](https://github.com/spiraldb/scandal/blob/develop/Cargo.toml)) and a separate DuckDB workspace ([`crates/scandal-duckdb/Cargo.toml`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/Cargo.toml)) that isolates DuckDB linking.

## Repository layout

The main layers are ScanDAL's I/O-free scan library, format readers that describe files or tables as trees (plans), host adapters that connect ScanDAL to a query engine (a host), and bundles or extensions that wire them together.

| Crate | Layer | Role |
| --- | --- | --- |
| `scandal-core` | Library | Row sets, work queues, memory budget, storage speed estimator. |
| `scandal-list` | Library | Row-number selection and list-element resolution. |
| `scandal-snappy` | Library | Snappy block decoder for page buffers. |
| `scandal` | Library | I/O-free (sans-IO) scan core: file plans, filter evidence, scheduler, decoders. |
| `scandal-store` | Host I/O | Async `object_store` and local range reads. |
| `scandal-parquet` | File format | Parquet reader and page decoders. |
| `scandal-vortex` | File format | Vortex file reader. |
| `scandal-lance-file` | File format | Lance file reader. |
| `scandal-duckdb-format` | File format | `.duckdb` file reader. |
| `scandal-arrow` | File format | Arrow IPC file reader. |
| `scandal-tablet` | File format | Example format (dictionaries, lists, deletes, page indexes). |
| `scandal-toy` | File format | Minimal JSON-footer test format. |
| `scandal-iceberg` | Table format | Iceberg snapshot and delete reader. |
| `scandal-delta` | Table format | Delta Lake snapshot and checkpoint reader. |
| `scandal-lance-table` | Table format | Lance table reader. |
| `scandal-datafusion` | Host adapter | DataFusion table provider, optimizer rules, and scan adapter. |
| `scandal-polars` | Host adapter | Polars streaming scan adapter. |
| `scandal-duckdb-adapter` | Host adapter | Format-agnostic DuckDB adapter (`crates/scandal-duckdb/adapter`). |
| `scandal-formats` | Bundle | Default `Formats` registry of built-in readers. |
| `scandal-duckdb` | Extension | DuckDB extension wiring the DuckDB adapter and `scandal-formats`. |
| `scandal-duckdb-consumer` | Verification | Checks adapter isolation and C plugin loading. |
| `scandal-python` | Extension | PyO3 module exposing `scandal-polars` (`python/scandal`). |

Normal dependencies point inward. Library crates never depend on format crates or host adapters. Format crates depend on `scandal` and never on other ScanDAL format crates. Host adapters depend on library crates and open readers only through the [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) and [`TableFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) traits. Only `scandal-duckdb`, `scandal-python`, tests, examples, and benchmarks combine adapters with formats. [`.github/scripts/format-dependencies.sh`](https://github.com/spiraldb/scandal/blob/develop/.github/scripts/format-dependencies.sh) and [`scripts/check-duckdb-adapter.sh`](https://github.com/spiraldb/scandal/blob/develop/scripts/check-duckdb-adapter.sh) check adapter and table-format dependencies in CI.

## Toolchain and build

[`rust-toolchain.toml`](https://github.com/spiraldb/scandal/blob/develop/rust-toolchain.toml) pins Rust `1.100.0` (`clippy`, `rustfmt`); both workspaces use edition `2024`. The root workspace, DuckDB extension, and DuckDB adapter specify `rust-version = "1.95"`. Linux builds need `protoc` (`protobuf-compiler`) for Lance. CI runs tests with `cargo-nextest`. The `scandal-duckdb-format` test fixtures use `DUCKDB_BIN` or `duckdb` on `PATH` (CI installs `v1.5.2`). Root `Cargo.toml` defines extra profiles `ci` (line-table debuginfo, incremental off), `samply` (release with full debuginfo, no LTO), `bench_assert`, and `fuzz` (release with debug assertions).

```sh
cargo build --profile ci --locked --workspace --all-targets
cargo build --profile ci --locked --manifest-path crates/scandal-duckdb/Cargo.toml --all-targets
```

## Running CI checks

[`.github/workflows/ci.yml`](https://github.com/spiraldb/scandal/blob/develop/.github/workflows/ci.yml) runs four checks (`lint`, `test`, `loom`, `duckdb`) and a `ci` job that verifies their results on every pull request:

```sh
# lint
python3 benchmarks/bench.py render --check
python3 -m unittest discover -s benchmarks
bash .github/scripts/format-dependencies.sh
cargo fmt --all --check
cargo clippy --profile ci --locked --workspace --all-targets --all-features -- -D warnings

# test (with DUCKDB_BIN set)
cargo nextest run --profile ci --cargo-profile ci --locked --workspace --all-features
cargo test --profile ci --locked --workspace --all-features --doc

# duckdb
scripts/check-duckdb-adapter.sh
cargo clippy --profile ci --locked --manifest-path crates/scandal-duckdb/Cargo.toml --all-targets -- -D warnings
cargo nextest run --config-file .config/nextest.toml --profile ci --cargo-profile ci --locked \
  --manifest-path crates/scandal-duckdb/Cargo.toml
```

The `test` job also runs Delta checkpoint interop (`DELTA_PYTHON` points to the interpreter with `deltalake`, `pyarrow`, `polars`, `duckdb` installed) and the Python Polars suite:

```sh
SCANDAL_CASE_COUNT=2000 cargo test --profile ci --locked -p scandal-delta --test snapshot -- --ignored checkpoints generated_delta
PYO3_BUILD_EXTENSION_MODULE=1 cargo build --profile ci --locked -p scandal-python
cp target/ci/lib_native.so python/scandal/scandal/_native.so
PYTHONPATH=python/scandal python -m unittest discover -s python/scandal/tests
```

The `loom` job runs concurrency model checks under Loom. It sets target-scoped `CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg scandal_loom"` so `.cargo/config.toml`'s `-C force-frame-pointers=yes` stays active, and verifies each log with `scripts/check-loom-log.sh`:

```sh
export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg scandal_loom"
cargo test --profile ci --locked -p scandal --features loom --lib loom_ -- values::models:: --format=pretty --color never 2>&1 | tee /tmp/loom-engine.log
scripts/check-loom-log.sh /tmp/loom-engine.log scan::readers::models values::models
cargo test --profile ci --locked -p scandal-core --features loom --lib loom_ -- --format=pretty --color never 2>&1 | tee /tmp/loom-core.log
scripts/check-loom-log.sh /tmp/loom-core.log link work::tests::models
cargo test --manifest-path crates/scandal-duckdb/Cargo.toml --profile ci --locked -p scandal-duckdb-adapter --features loom --lib loom_ -- --format=pretty --color never 2>&1 | tee /tmp/loom-adapter.log
scripts/check-loom-log.sh /tmp/loom-adapter.log native_io::waiter::tests
```

[`.github/workflows/scan-campaign.yml`](https://github.com/spiraldb/scandal/blob/develop/.github/workflows/scan-campaign.yml) runs extended suites outside PR CI: 20,000 random-plan seeds (`generated::mixed`) on `develop` pushes, 400,000 seeds and 20 minutes of Bolero fuzzing (`cargo bolero test oracle::fuzzed_cases`) nightly, and large-format tests (`SCANDAL_LARGE_FORMATS=1`) weekly.

## Coding rules

Full standards are in [`AGENTS.md`](https://github.com/spiraldb/scandal/blob/develop/AGENTS.md). Planning, scheduling, and decoding are sans-IO: no futures, syscalls, runtime spawns, or clocks in the scan library, and value buffers allocate via the host's allocator (`ctx.allocator()`). Plans are concrete trees (`Plan`, `ColumnPlan`) with plain Rust traits, no manual vtables, and no tuned constants.

The workspace lints in [`Cargo.toml`](https://github.com/spiraldb/scandal/blob/develop/Cargo.toml) deny `unwrap_used`, `expect_used`, `panic`, `clone_on_ref_ptr`, `redundant_clone`, `cast_possible_truncation`, and `tests_outside_test_module`. [`clippy.toml`](https://github.com/spiraldb/scandal/blob/develop/clippy.toml) lists disallowed types and methods including `std::collections::{HashMap, HashSet}` (use `hashbrown` or `rustc_hash`), `std::sync::{Mutex, RwLock}` (use `parking_lot`), `Result::and`, and `std::thread::available_parallelism`. Changes to planning, scheduling, reading, or decoding must pass the `generated` and `generated_cases` test suites with `SCANDAL_CASE_COUNT=2000`.

## Measuring performance

Suite reproduction, timing boundaries, and answer checks are in [`benchmarks/README.md`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md); published results are in [Benchmarks](benchmarks.md).

Count physical work first (reads, bytes, rows, evaluations) via `Scan::stats` and `--features counters`. Profile hotspots with the `samply` Cargo profile, `perf stat` or `valgrind --tool=cachegrind`.

Compare two builds on the smallest hot-path workload with [`benchmarks/ab.py`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/ab.py), which alternates `SIGSTOP`/`SIGCONT` slices on locked cores, swapping start order each round (1–2% CPU noise, ~5% multi-worker wall noise; treat differences under 3% as none):

```sh
benchmarks/ab.py -w 1 -r 3 -- COMMAND_A -- COMMAND_B
```

`ab.py` reads `sample,wall_ns,cpu_ns,...` from `duckdb_native_suites` (`SCANDAL_ANSWER` set) or `compare --reps N`. Shrink `-s` (5–20 ms) when multi-worker queries near the default 100 ms slice (20 ms at 1 worker); confirm regressions over 10–15% with A/A controls and fresh processes.

On Linux, pass `MALLOC_MMAP_THRESHOLD_=1000000000 MALLOC_TRIM_THRESHOLD_=100000000000` (set automatically by `run.py`) so glibc trimming does not re-fault heap pages between iterations, and check live heap with `mallinfo2` or `MALLOC_ARENA_MAX=1`. Compare multi-worker CPU at the same worker count, and separate page-cache hits from device reads via `/proc/self/io` or `POSIX_FADV_DONTNEED`.

Run whole-suite comparisons once on the merged branch with [`benchmarks/run.py`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/run.py) on multi-file TPC-H SF10+, TPC-DS SF10+, ClickBench 100M, or Iceberg tables, from 1 worker to core count, verifying SHA-256 answer digests across readers and repetitions ([`benchmarks/polars/compare.py`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/polars/compare.py) compares output frames for Polars):

```sh
python3 benchmarks/run.py --suite tpch --host datafusion --format vortex \
  --data data/tpch --workers 8 --cores 0-7 --queries Q1,Q6,Q3 --reps 3 --output tpch.jsonl
```

## Reporting a bug with a generated case

Report the failing seed or crash file with its single-case command (see [Test an integration](../extend/testing.md)):

| Harness | Single-case reproduction |
| --- | --- |
| `generated::mixed` (random plans) | `START=<seed> CASES=1 cargo test --profile ci --locked -p scandal --test generated mixed -- --exact` (add `PAGES=1` if set) |
| Sharded format generator | `SCANDAL_SEED=<seed> SCANDAL_CASE_COUNT=1 cargo nextest run -p <crate> --test <target> <module>::` |
| Virtual-clock simulator | `SIM_SEED=<seed> SIM_CASES=1 cargo test --profile ci --locked -p scandal --test sim oracle::oracle -- --exact` |
| Bolero crash | `SCANDAL_REPLAY=/abs/path/to/input cargo test --profile ci --locked -p scandal --test sim oracle::replay_case -- --exact` |

Minimized simulator regressions are saved as JSON byte arrays under [`crates/scandal/tests/sim/regressions/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/sim/regressions/).
