# Testing guide

ScanDAL pairs deterministic unit and contract suites with generated differential tests, a threaded execution simulator, Bolero fuzzing, format audits, and Loom concurrency models.

## Principles

- **Move invariants to the owning boundary.** When fixing a recurring bug class, check who had enough information to prevent it and tighten the API so the mistake cannot be written ("Can I still write the original bug using only the public API?"). Keep the smallest remaining test—or a compile-fail test when a plausible refactor could re-admit the bug.
- **Check physical work, not only output values.** Assert omitted reads, zero description of pruned groups, bounded allocations, and full credit release alongside value equality.
- **Pair assertions with negative controls.** Major harnesses (such as `tests/sim/oracle.rs`) carry negative controls proving the check fails when the invariant is broken.
- **Widen generators on missed core bugs and shrink failures.** Whenever a review or bug hunt finds a core defect that existing generated or simulated scans missed, widen the generator or simulator so it covers that defect class, and save minimized failures as regression JSONs under `crates/scandal/tests/sim/regressions/`. Keep a binary format fixture only when the defect relies on bytes the generator cannot represent.
- **Cover skewed regimes on every format and core change.** Exercise `0%`, `0.1%`, `50%`, `99.9%`, and `100%` selectivities, deep nullable structs, lists and `UNNEST` (including null and empty parents), dictionaries with unreferenced or null entries, deletes, tight memory/credit pressure, cancellation, and host float orders (`FloatOrder`).

## Generators, simulator, and fuzzing

### Running a sharded generator

Select the test module to run every part. For example, `SCANDAL_SEED=50 SCANDAL_CASE_COUNT=1 cargo nextest run -p scandal-arrow --test read differential::` replays one case. The range applies to the whole module. A single case always runs in `part_0`, even if another part reported the failure. Fixed ranges such as the simulator repeatability check always run their full set.

### Mixed differential generator (`generated`)

Checks scans across mixed layouts, filters, projections, aggregates, limits, and encodings against a scalar row oracle. Nested evolution cases compare a mapped file with an independent rewrite in table order. Set `START` to the first seed, `CASES` to override `SCANDAL_CASE_COUNT` (default `100`), and `PAGES` to toggle page-level checks. A single seed with `CASES=1` reproduces a failure.

```sh
SCANDAL_CASE_COUNT=2000 cargo test --profile ci --locked -p scandal --test generated mixed -- --exact
```

### Execution simulator (`sim`)

Varies worker counts, I/O completion order, cancellation, memory pressure, and read failures. Set `SIM_SEED` and `SIM_CASES` (default `300`) to select a range.

```sh
cargo test --profile ci --locked -p scandal --test sim oracle::oracle -- --exact
```

Additional simulator entry points in `crates/scandal/tests/sim/oracle.rs`:

- `oracle::oracle_on_threads`: runs generated schedules across real OS threads to catch races and lost wakes.
- `oracle::naive_reader_matches` and `oracle::same_seed_same_run`: checks determinism and reference-reader parity.
- `oracle::reject_read_after_cancel` and `oracle::reject_wrong_sequence`: negative controls for the harness checks.

### Bolero fuzzing and replay

Bolero supplies byte inputs to `oracle::fuzzed_cases` (and `scandal-core` runs `bolero::check!()` on `row_set`). To replay one crash or regression input, point `SCANDAL_REPLAY` at the file:

```sh
SCANDAL_REPLAY=/absolute/path/to/input cargo test --profile ci --locked -p scandal --test sim oracle::replay_case -- --exact
```

### Wake and progress fuzzer (`generated_parking`)

Unlike `generated` or `tests/sim`, `generated_parking` separates latched worker bits from reader bells across `Scan`, `Gather`, and `Load` sharing a `Memory` bank to catch missed wakes and credit hangs:

```sh
SCANDAL_SEED=0 SCANDAL_CASE_COUNT=2000 cargo test --profile fuzz -p scandal --lib --features gather generated_parking
```

## Core, format, and host test suites

### Core and format crates

```sh
cargo test -p scandal-core
cargo test -p scandal --all-features
cargo test -p scandal-parquet -p scandal-vortex -p scandal-iceberg \
    -p scandal-delta -p scandal-arrow -p scandal-lance-file \
    -p scandal-lance-table -p scandal-duckdb-format -p scandal-tablet
```

Key `scandal` integration targets:

- `--test contracts`: behavioral and forbidden-read contracts for aggregates, counts (`SCANDAL_SEED`/`SCANDAL_CASE_COUNT`), custom functions, deletes, deleted lists, fallible expression guards, lists, nested structs, and validity.
- `--test addresses`: verifies sparse `2^40`-strided directory and row-range cost scales with live rows, not numeric address span.
- `--test positions`: verifies physical row address preservation across plan shapes.
- `--test alloc`: custom `GlobalAlloc` allocation-count checks.
- `tests/support/`: shared audit (`scandal::audit`), selectivity (`shares.rs`), multi-worker/latency (`image.rs`), and aggregate/extrema (`aggregate.rs`, `extremes.rs`) helpers included by format crates.

### Damaged-file reader tests

Format readers carry an ignored `damaged_files_are_errors` differential test (`CORRUPT_FIRST`, `CORRUPT_COUNT`, plus `DUCKDB_BIN` for `.duckdb`) built on `crates/scandal-parquet/tests/common/corrupt.rs` to verify that mutated valid files return errors rather than panicking, over-allocating, or reading past EOF.

### Host integrations

- **DataFusion:** `cargo test -p scandal-datafusion --all-features` (includes `aggregate_review` with `case = 50 * seed + query`, a 2,000-case join-count generator, and `generated_formats` with `SCANDAL_LARGE_FORMATS=1`). Aggregate pushdown tests must install ScanDAL's optimizer rules and assert partial row counts rather than `EXPLAIN` markers alone.
- **DuckDB:** `cargo test --manifest-path crates/scandal-duckdb/Cargo.toml` (separate Cargo workspace; also includes `aggregate_review` against native DuckDB). Run `scripts/check-duckdb-adapter.sh` on Linux to verify `scandal-duckdb-consumer` dependency isolation and the `sequence_plugin` C API smoke test.
- **Delta Lake checkpoint interop:** requires a Python venv with `deltalake`, `pyarrow`, and `duckdb`, with `DELTA_PYTHON` set:
  ```sh
  SCANDAL_CASE_COUNT=2000 cargo test --profile ci --locked -p scandal-delta --test snapshot -- --ignored checkpoints generated_delta nested_mapping_against_delta_rs
  ```
- **Python Polars:** build `scandal-python` with `PYO3_BUILD_EXTENSION_MODULE=1` (or `maturin develop`) and run `python -m unittest discover -s python/scandal/tests`.

## Loom concurrency models

Every Loom model must count executed schedules and assert `schedules > 1` (and be verified against a planted bug) so misconfigured models cannot pass by exploring only one interleaving.

Always pass `--cfg scandal_loom` through target-scoped `CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS` (not `RUSTFLAGS`, which drops `.cargo/config.toml`'s frame-pointer flag), and verify the output log with `scripts/check-loom-log.sh` so an empty test filter cannot silently succeed. The name is private because dependencies such as `concurrent-queue` and `event-listener` react to `cfg(loom)`.

```sh
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg scandal_loom" \
  cargo test --profile ci --locked -p scandal --features loom --lib loom_ \
  -- values::models:: --format=pretty --color never 2>&1 | tee /tmp/loom-engine.log
scripts/check-loom-log.sh /tmp/loom-engine.log scan::readers::models values::models

CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg scandal_loom" \
  cargo test --profile ci --locked -p scandal-core --features loom --lib loom_ \
  -- --format=pretty --color never 2>&1 | tee /tmp/loom-core.log
scripts/check-loom-log.sh /tmp/loom-core.log link work::tests::models

CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg scandal_loom" \
  cargo test --manifest-path crates/scandal-duckdb/Cargo.toml --profile ci --locked \
  -p scandal-duckdb-adapter --features loom --lib loom_ \
  -- --format=pretty --color never 2>&1 | tee /tmp/loom-adapter.log
scripts/check-loom-log.sh /tmp/loom-adapter.log native_io::waiter::tests
```

## Website and benchmark checks

```sh
node docs/explainer/tools/smoke.js
python3 benchmarks/bench.py render --check
python3 -m unittest discover -s benchmarks
```

## CI and scheduled campaigns

- **`.github/workflows/ci.yml`** runs on every pull request and `develop` push:
  - `lint`: `benchmarks/bench.py render --check`, `unittest discover -s benchmarks`, `.github/scripts/format-dependencies.sh`, `cargo fmt --all --check`, and workspace `clippy --all-targets --all-features -D warnings`.
  - `test`: workspace `cargo nextest` (with `DUCKDB_BIN`), doctests, ignored Delta checkpoint interop, and Python Polars tests.
  - `loom`: all three Loom model suites verified with `scripts/check-loom-log.sh`.
  - `duckdb`: `scripts/check-duckdb-adapter.sh`, clippy, and nextest on `crates/scandal-duckdb`.
- **`.github/workflows/scan-campaign.yml`** runs extended campaigns:
  - `execution`: 20,000 seeds of `generated::mixed` on each `develop` push; 4 × 100,000 seeds nightly.
  - `fuzz`: nightly 20-minute `cargo bolero test fuzzed_cases` with LeakSanitizer (`[profile.fuzz]`).
  - `weekly`: `SCANDAL_LARGE_FORMATS=1` across core, format, and DataFusion crates plus `scandal` Loom models.
