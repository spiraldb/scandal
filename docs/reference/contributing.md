# Contributing

ScanDAL uses two Cargo workspaces: [`Cargo.toml`](https://github.com/spiraldb/scandal/blob/develop/Cargo.toml) and [`crates/scandal-duckdb/Cargo.toml`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/Cargo.toml). Keeping `scandal-duckdb` in its own workspace with its own `Cargo.lock` isolates `libduckdb` linking from the other crates. If you already have a failing seed or crash file, jump to [Replay a failing seed](#replay-a-failing-seed).

## Clone, build, and test

Clone `develop` before building either workspace:

```sh
git clone -b develop https://github.com/spiraldb/scandal.git
cd scandal
```

### Root workspace

The workspace declares `rust-version = "1.95"` in [`Cargo.toml`](https://github.com/spiraldb/scandal/blob/develop/Cargo.toml), while [`rust-toolchain.toml`](https://github.com/spiraldb/scandal/blob/develop/rust-toolchain.toml) pins Rust `1.100.0` with `clippy` and `rustfmt` to reproduce CI. Building Lance also requires `protoc`, packaged as `protobuf-compiler` on Linux. Install `cargo-nextest` for the full nextest commands below. A plain build or targeted `cargo test` runs without it.

Start with one targeted test before building the whole workspace:

```sh
cargo test --profile ci --locked -p scandal --test positions
```

The `scandal-duckdb-format` tests generate fixtures with the DuckDB CLI, so set `DUCKDB_BIN` or put `duckdb` on `PATH` before running the full root suite. CI installs `v1.5.2`:

```sh
cargo build --profile ci --locked --workspace --all-targets
cargo nextest run --profile ci --cargo-profile ci --locked --workspace --all-features
```

### DuckDB workspace

Building the DuckDB workspace requires a C++20 compiler and `libclang`. The build downloads prebuilt DuckDB `v2.0.0` by default, so you need `make` and `ninja` only when building DuckDB from source.

The DuckDB manifest selects `scandal-duckdb` and `scandal-duckdb-adapter` as its default members and leaves `scandal-duckdb-consumer` to [`scripts/check-duckdb-adapter.sh`](https://github.com/spiraldb/scandal/blob/develop/scripts/check-duckdb-adapter.sh). Start with the adapter unit tests, then run the default suite:

```sh
cargo test --profile ci --locked --manifest-path crates/scandal-duckdb/Cargo.toml -p scandal-duckdb-adapter --lib
cargo build --profile ci --locked --manifest-path crates/scandal-duckdb/Cargo.toml --all-targets
cargo nextest run --config-file .config/nextest.toml --profile ci --cargo-profile ci --locked \
  --manifest-path crates/scandal-duckdb/Cargo.toml
```

## Repository layout

| Crate | Layer | Role |
| --- | --- | --- |
| `scandal-core` | Library | Row sets, work queues, memory budget, speed estimator |
| `scandal-list` | Library | Row selection and list-element resolution |
| `scandal-vortex-kernels` | Library | Vortex functions, encoded array kernels and partial aggregation |
| `scandal-snappy` | Library | Snappy block decoder |
| `scandal` | Library | Sans-IO scan core |
| `scandal-store` | Host I/O | Async object-store and local range reads |
| `scandal-parquet` | File format | Parquet reader and page decoders |
| `scandal-vortex` | File format | Vortex file reader |
| `scandal-lance-file` | File format | Lance file reader |
| `scandal-duckdb-format` | File format | `.duckdb` file reader |
| `scandal-arrow` | File format | Arrow IPC file reader |
| `scandal-tablet` | File format | Example format with indexes and deletes |
| `scandal-toy` | File format | Minimal JSON-footer test format |
| `scandal-iceberg` | Table format | Iceberg snapshot and delete reader |
| `scandal-delta` | Table format | Delta Lake snapshot and checkpoint reader |
| `scandal-lance-table` | Table format | Lance table reader |
| `scandal-datafusion` | Host adapter | DataFusion adapter and optimizer rules |
| `scandal-polars` | Host adapter | Polars streaming adapter |
| `scandal-duckdb-adapter` | Host adapter | Format-agnostic DuckDB adapter |
| `scandal-c` | C API | C boundary for scans and plans |
| `scandal-c-arrow` | C exporter | Arrow C Data Interface exporter |
| `scandal-c-vectors` | C exporter | Flat and dictionary vector exporter |
| `scandal-formats` | Bundle | Default `Formats` registry |
| `scandal-c-bundle` | Bundle | Bundled C library |
| `scandal-duckdb` | Extension | DuckDB extension |
| `scandal-duckdb-consumer` | Verification | DuckDB adapter isolation checks |
| `scandal-python` | Extension | PyO3 module for Polars |

Crates live under `crates/<name>`, except `scandal-duckdb-adapter` and `scandal-duckdb-consumer` under `crates/scandal-duckdb/` and `scandal-python` under `python/scandal`. Standalone tutorial programs live in [`examples/`](https://github.com/spiraldb/scandal/tree/develop/examples).

Library crates never depend on formats or [adapters](glossary.md#adapter "The code that connects ScanDAL to one host, such as the DuckDB adapter."). Format crates depend on `scandal` to build [plans](glossary.md#plan "The tree with which a format describes a file or a table.") and never on other ScanDAL format crates. Adapters open readers only through [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) and [`TableFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs). Only bundles, extensions, tests, examples, and benchmarks combine adapters with formats. [`.github/scripts/format-dependencies.sh`](https://github.com/spiraldb/scandal/blob/develop/.github/scripts/format-dependencies.sh) and [`scripts/check-duckdb-adapter.sh`](https://github.com/spiraldb/scandal/blob/develop/scripts/check-duckdb-adapter.sh) enforce these boundaries in CI.

## Which tests to run

| Change | First command or harness |
| --- | --- |
| Built-in file or table format | `cargo test --profile ci --locked -p scandal-<format>`, and [Replay a failing seed](#replay-a-failing-seed) for sharded suites |
| New format crate or `examples/` tutorial | [Format audit and differential harnesses](../extend/testing.md#audit-the-plan-and-check-sparse-selections), or `cargo test --profile ci --locked -p <example>` for tutorials |
| Host adapter or pushdowns | `bash .github/scripts/format-dependencies.sh` (or `scripts/check-duckdb-adapter.sh`), `cargo test --profile ci --locked -p scandal-<host>`, and [host adapter tests](../extend/testing.md#test-a-host-adapter) |
| Planning, filtering, or decoding | `SCANDAL_CASE_COUNT=2000` on [Generated cases](#generated-cases), plus `cargo test --profile ci --locked -p scandal --test contracts` |
| Directory cost or row positions | `cargo test --profile ci --locked -p scandal --test addresses --test positions` |
| Leaf plan allocations | `cargo test --profile ci --locked -p scandal --test alloc` |
| Scheduling, cancellation, or wakeups | `SCANDAL_CASE_COUNT=2000` on [Generated cases](#generated-cases), [Virtual-clock simulator](#virtual-clock-simulator), and `generated_parking` below |
| Atomics, queues, cache, or waiters | [Loom concurrency models](#loom-concurrency-models) |

### Generated cases

[`crates/scandal/tests/generated.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/generated.rs) checks random plans against a scalar oracle, and library `generated_cases` tests check evaluation, multi-worker scheduling, and gather. Run both with `SCANDAL_CASE_COUNT=2000` before finishing a change to planning, scheduling, reading, or decoding.

The `mixed` test in `--test generated` defaults to `100` cases. Set `PAGES=1` to exercise multi-page columns. Passing `mixed -- --exact` skips the other regression tests in `generated.rs`:

```sh
SCANDAL_CASE_COUNT=2000 cargo test --profile ci --locked -p scandal --test generated mixed -- --exact
```

Library `generated_cases` defaults to `64` cases per test and reads `SCANDAL_SEED` and `SCANDAL_CASE_COUNT`. `START`, `CASES`, and `PAGES` belong to `mixed` only:

```sh
SCANDAL_CASE_COUNT=2000 cargo test --profile ci --locked -p scandal --all-features --lib generated_cases
```

When `mixed` fails on a seed, add a regression test calling `case(seed, paged)` or a minimal plan.

### Virtual-clock simulator

[`crates/scandal/tests/sim/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/sim) drives a [`Scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) on a discrete event queue with a virtual clock and simulated storage, checking for wrong rows, reads after cancellation, stalls, missed wakes, memory-limit violations, and `Scan::stats()` mismatches. Default runs execute `300` seeds:

```sh
SIM_SEED=0 SIM_CASES=5 cargo test --profile ci --locked -p scandal --test sim oracle::oracle -- --exact
```

Run `oracle::oracle_on_threads` on real OS threads to catch races, repeating if needed to reproduce a threaded seed. Run `oracle::same_seed_same_run` without `--exact` to check determinism across shards.

`SCANDAL_REPLAY` reads raw crash bytes from a Bolero run. To commit a shrunk crash as a permanent regression, save the bytes as a JSON array in [`crates/scandal/tests/sim/regressions/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/sim/regressions) and add a test that calls `exercise`. See [`crates/scandal/tests/sim/oracle.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/sim/oracle.rs#L949-L961).

### Loom concurrency models

Run the Loom models when changing atomics, worker parking, memory accounting, the metadata cache, queues, predicate chains, the speed estimator, or the DuckDB waiter. On `x86_64` Linux, scope the target rustflags export to a subshell so later builds do not inherit it:

```sh
(
  export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg scandal_loom"
  cargo test --profile ci --locked -p scandal --features loom --lib loom_ \
    -- values::models:: --format=pretty --color never 2>&1 | tee /tmp/loom-engine.log
  scripts/check-loom-log.sh /tmp/loom-engine.log scan::readers::models values::models condition::predicate::models
  cargo test --profile ci --locked -p scandal-core --features loom --lib loom_ \
    -- --format=pretty --color never 2>&1 | tee /tmp/loom-core.log
  scripts/check-loom-log.sh /tmp/loom-core.log link work::tests::models
  cargo test --manifest-path crates/scandal-duckdb/Cargo.toml --profile ci --locked -p scandal-duckdb-adapter --features loom --lib loom_ \
    -- --format=pretty --color never 2>&1 | tee /tmp/loom-adapter.log
  scripts/check-loom-log.sh /tmp/loom-adapter.log native_io::waiter::tests
)
```

Use `CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS` instead of `RUSTFLAGS` so [`.cargo/config.toml`](https://github.com/spiraldb/scandal/blob/develop/.cargo/config.toml) keeps `-C force-frame-pointers=yes`. Keep the cfg name `scandal_loom` because `concurrent-queue` and `event-listener` react to `cfg(loom)`. Pipe each run through [`scripts/check-loom-log.sh`](https://github.com/spiraldb/scandal/blob/develop/scripts/check-loom-log.sh) so an empty filter fails. New models must assert `schedules > 1`, as `work::tests::models` does.

For parking under shared budgets outside Loom, run:

```sh
cargo test --profile ci --locked -p scandal --features gather --lib generated_parking
```

### Replay a failing seed

Replace `42` or `/tmp/crash` with the failing seed or raw crash path:

| Target / test | Single-case command |
| --- | --- |
| `--test generated`, test `mixed` | `START=42 CASES=1 cargo test --profile ci --locked -p scandal --test generated mixed -- --exact` |
| `scandal` `--lib`, `generated_cases` | `SCANDAL_SEED=42 SCANDAL_CASE_COUNT=1 cargo test --profile ci --locked -p scandal --all-features --lib generated_cases` |
| Sharded suite (Arrow example) | `SCANDAL_SEED=42 SCANDAL_CASE_COUNT=1 cargo test --profile ci --locked -p scandal-arrow --test read differential::` |
| `--test sim`, `oracle::oracle` | `SIM_SEED=42 SIM_CASES=1 cargo test --profile ci --locked -p scandal --test sim oracle::oracle -- --exact` |
| `--test sim`, `oracle::oracle_on_threads` | `SIM_SEED=42 SIM_CASES=1 cargo test --profile ci --locked -p scandal --test sim oracle::oracle_on_threads -- --exact` |
| `--test sim`, raw Bolero crash | `SCANDAL_REPLAY=/tmp/crash cargo test --profile ci --locked -p scandal --test sim oracle::replay_case -- --exact` |

Keep `PAGES=1` when replaying a paged `mixed` failure. Suites sharded with [`shards.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/shards.rs) run a single seed in `part_0`. Replace `-p scandal-arrow`, `--test read`, and `differential::` with the failing crate, target, and module.

## Extra CI checks

See [`.github/workflows/ci.yml`](https://github.com/spiraldb/scandal/blob/develop/.github/workflows/ci.yml) for the full PR workflow (`lint`, `test`, `loom`, and `duckdb`) and [`.github/workflows/scan-campaign.yml`](https://github.com/spiraldb/scandal/blob/develop/.github/workflows/scan-campaign.yml) for extended sweeps. Beyond standard `cargo fmt`, Clippy, and nextest, CI runs these non-obvious local checks.

**Benchmarks, dependency rules, and DuckDB isolation.**

```sh
python3 benchmarks/bench.py render --check
python3 -m unittest discover -s benchmarks
bash .github/scripts/format-dependencies.sh
scripts/check-duckdb-adapter.sh
```

**Ignored Delta checkpoint tests and Python Polars package (Linux `.so` copy).**

```sh
python3 -m venv /tmp/scan-env
source /tmp/scan-env/bin/activate
python -m pip install deltalake==1.7.0 pyarrow==27.0.0 polars==2.2.0 duckdb==2.0.1
export DELTA_PYTHON="$VIRTUAL_ENV/bin/python"
export SCANDAL_CASE_COUNT=2000
cargo test --profile ci --locked -p scandal-delta --test snapshot -- --ignored checkpoints generated_delta
PYO3_BUILD_EXTENSION_MODULE=1 cargo build --profile ci --locked -p scandal-python
cp "${CARGO_TARGET_DIR:-target}/ci/lib_native.so" python/scandal/scandal/_native.so
PYTHONPATH=python/scandal python -m unittest discover -s python/scandal/tests
```

**C link test (invokes `cc`) and workspace doctests (skipped by `nextest`).**

```sh
cargo build --profile ci --locked -p scandal-c-bundle
cargo test --profile ci --locked -p scandal-c-bundle --test link -- --ignored
cargo test --profile ci --locked --workspace --all-features --doc
```

## Coding rules

Planning, scheduling, and decoding are sans-IO. The scan library holds no futures, syscalls, or runtime spawns, and the [host](glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop.") supplies timestamps through a monotonic clock. Allocate every buffer that can reach a host through `ctx.allocator()`. Plans are concrete trees (`Plan`, `ColumnPlan`) built on plain Rust traits, with no manual vtables and no tuned constants. Full engineering standards live in [`AGENTS.md`](https://github.com/spiraldb/scandal/blob/develop/AGENTS.md). Denied lints live in [`Cargo.toml`](https://github.com/spiraldb/scandal/blob/develop/Cargo.toml), [`crates/scandal-duckdb/Cargo.toml`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb/Cargo.toml), and [`clippy.toml`](https://github.com/spiraldb/scandal/blob/develop/clippy.toml).

## Measuring performance

Count physical work first using `Scan::stats()`. Enable `--features counters` on `scandal`, or `--features counts` on `scandal-datafusion`, to collect detailed work counters, which are otherwise absent from the profile. Profile hotspots with the `samply` Cargo profile, `perf stat`, or `valgrind --tool=cachegrind`.

Next, compare two builds on the smallest workload that runs the changed path with [`benchmarks/ab.py`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/ab.py). On Linux, `ab.py` pins both processes to the same cores, alternates them in short time slices, and swaps start order each round so background load slows both alike. Project convention treats differences under 3% as noise, not a statistical guarantee.

`ab.py` parses `sample,wall_ns,cpu_ns,...` lines or the table from `scandal-datafusion`'s `compare --reps N` and rejects commands that emit neither. Both [`scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-formats/examples/scan.rs) and `duckdb_native_suites` with `SCANDAL_ANSWER` set print `sample` lines. After building two binaries from `scandal-formats --example scan`, run:

```sh
benchmarks/ab.py -w 1 -r 3 \
  -- ./scan-base q18 3 data/tpch/parquet/*/lineitem.parquet \
  -- ./scan-new q18 3 data/tpch/parquet/*/lineitem.parquet
```

Check one real query that exercises the path before running a full suite. Run whole-suite comparisons once on the merged branch with [`benchmarks/run.py`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/run.py), from one worker up to the core count. Build scripts, dataset preparation, allocator settings, and answer checks live in [`benchmarks/README.md`](https://github.com/spiraldb/scandal/blob/develop/benchmarks/README.md). Published results are in [Benchmarks](benchmarks.md).

## Reporting a bug

Include the commit SHA, any relevant environment variables (`PAGES=1`, `DUCKDB_BIN`), and the failing seed or raw crash file. Confirm reproduction with [Replay a failing seed](#replay-a-failing-seed) before opening the report.
