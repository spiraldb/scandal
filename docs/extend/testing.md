# Test a format or an engine

A reader that passes on one file can still fail under sparse filters, wrong statistics, or reordered reads. Wire ScanDAL's checks into your crate step by step, starting with the plan your format reader builds to describe a file ([Plans](../internals/plans.md)).

## Shared checks for a format

Add `scandal` with `features = ["audit"]` to `[dev-dependencies]` and pass your opening [`Cell`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs) (the deferred loader that requests the bytes needed to build a file's [`Plan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs)) and file bytes to [`scandal::audit::file`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/audit/mod.rs) (or an already-built `Plan` to `scandal::audit::audit`):

```rust
let cell = open(0, bytes.len() as u64, session.clone())?;
let rows = scandal::audit::file(cell, &bytes, &session)?;
```

`audit` walks the plan eagerly with no query or pruning. It checks decoded types and row counts, dictionary code bounds, non-overlapping byte ranges per cell or decode call, retained bytes matching the file, and parity between coarse layouts and finer refinements (values, addresses, deletes). It also checks per-range statistics ([`ZoneTable`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/zones.rs) bounds, exact flags, sums, null counts, and NaN counts) against the decoded rows.

Next, include [`shares.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/shares.rs) and call `shares::check`:

```rust
#[path = "../../scandal/tests/support/shares.rs"]
mod shares;

shares::check(|| Arc::new(file(bytes.len() as u64).unwrap()), &files, &session, "id", &[0, 1], expected);
```

`shares::check` crosses threshold filters targeting 0%, 0.1%, 50%, 99.9%, and 100% selectivity with four row subsets it builds (all, empty, every thousandth address below `2^20`, and its complement among visible rows), verifying values and physical row addresses. For list columns, call `shares::lists` with null and empty parent lists. Mid-range tests alone can miss off-by-one masks and page-boundary shifts.

If your test suite can write Arrow batches into your format, include [`aggregate.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/aggregate.rs) and [`extremes.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/extremes.rs) and call `extremes::check(&session, write)`. It tests 150-byte strings, `-0.0` with positive and negative `NaN`, wrapping `u64::MAX`, 38-digit `Decimal128`, `i64::MAX` prefix overflow, and the same file listed twice with a partial row subset. The checks catch truncated string results and a lost sign on `-0.0`.

To drive scans in unit tests without writing the loop a host program (such as a query engine) normally runs, include [`image.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/image.rs) and call `image::scan`. It runs any worker count on one thread and takes a `pick` callback to reorder read completions.

## Generated cases and regressions

The Arrow reader pairs unit tests with a seeded differential suite sharded into `part_0`..`part_7` via [`shards.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/shards.rs). Replay a failing seed with `SCANDAL_SEED` and `SCANDAL_CASE_COUNT=1` on the test module (a single seed runs in `part_0`):

```sh
SCANDAL_SEED=0 SCANDAL_CASE_COUNT=1 \
  cargo test --profile ci --locked -p scandal-arrow --test read differential::
```

When you change planning, filtering, or decoding, run [`crates/scandal/tests/generated.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/generated.rs), comparing random plans (nested structs, dictionaries, deletes, zone tables, schema evolution, guarded division, aggregates, `LIMIT`, Top-N runtime filters) against a scalar oracle:

```sh
START=0 CASES=5 cargo test --profile ci --locked -p scandal --test generated mixed -- --exact
```

Run `SCANDAL_CASE_COUNT=2000` before finishing a core change, and set `PAGES=1` for multi-page columns. Replay a failure with `START=<seed> CASES=1`, then save a regression test calling `case(seed, paged)` or building the minimal plan. Also run the library's `generated_cases` suites (evaluation, multi-worker scheduler, and gather; default `64` cases):

```sh
SCANDAL_CASE_COUNT=2000 cargo test --profile ci --locked -p scandal --all-features --lib generated_cases
```

Core integration targets under [`crates/scandal/tests/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests) check invariants directly: `--test contracts` (behavioral and forbidden-read contracts for aggregates, counts using `SCANDAL_SEED`/`SCANDAL_CASE_COUNT`, custom functions, deletes, deleted lists, guards, lists, nested structs, and validity), `--test addresses` (sparse `2^40`-strided directory cost scaling with live rows), `--test positions` (physical row addresses), and `--test alloc` (allocation counts).

## The virtual-clock simulator

[`crates/scandal/tests/sim/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/sim/driver.rs) drives a [`Scan`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) on a discrete event queue with a virtual clock and simulated storage device:

```sh
SIM_SEED=0 SIM_CASES=5 \
  cargo test --profile ci --locked -p scandal --test sim oracle::oracle -- --exact
```

Each seed varies:

- file count, empty files, unread or already-opened footers, and directory layouts
- row-group and page sizes, whole or refined column layouts, dictionaries, statistics placement, deletes, and `FloatOrder` (how the host orders floating-point `NaN` and `-0.0`)
- filters with guarded division, tightening runtime filters, `LIMIT`, ordered or unordered output, and 1 to 8 workers
- memory budgets from 1 byte to 1 GiB, right or wrong [`LinkEstimate`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) storage-speed hints, four storage profiles (`resident`, `nvme`, `object`, `slow`), latency and CPU jitter, injected read failures, mid-scan cancellation, and already-resident byte ranges with the `audit` feature

The harness checks every output row, forbids new reads after cancellation, catches stalls and missed wakes, and matches read and byte counts from `Scan::stats()` against device counters. Run `oracle::oracle_on_threads` on real OS threads (with departing workers and dedicated reader threads), and `oracle::same_seed_same_run` to check that two runs with the naive reader agree. Negative controls like `oracle::reject_read_after_cancel` verify that broken invariants fail.

Replay raw Bolero fuzzer crash files (`oracle::fuzzed_cases`) with `SCANDAL_REPLAY`:

```sh
SCANDAL_REPLAY=/path/to/crash \
  cargo test --profile ci --locked -p scandal --test sim oracle::replay_case -- --exact
```

Shrink the input and commit it as a JSON byte array in [`crates/scandal/tests/sim/regressions/`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/sim/regressions/), loaded via `include!` like `oracle::limit_on_duplicate_rows`.

## Bytes read and pages decoded

Matching rows do not catch a reader that silently reads whole files. Record fetched ranges in your callback, build a [`RowSet`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/row_set/mod.rs) range set of byte offsets, and assert the expected page ranges and that no byte was read twice. [`crates/scandal-toy/src/pageindex.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-toy/src/pageindex.rs) and [`crates/scandal-parquet/tests/metadata.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/tests/metadata.rs) compare sparse reads at local-disk and 30 ms latency to confirm the choice of layout changes:

```sh
cargo test --profile ci --locked -p scandal-parquet --test metadata \
  a_sparse_selection_buys_the_index_and_only_its_page -- --exact
```

Inspect [`Stats`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/scan/host.rs) from `scan.stats()` for `pages_decoded`, `bytes_read`, `bytes_overlapping`, and `zones_*` pruning counters. For decoder calls on the current thread since the previous sample, enable `features = ["counters"]` on `scandal` and read `scandal::counters::take().decodes`. To prove pruned groups never describe their columns, panic in lazy group or children callbacks for excluded indices ([`crates/scandal/tests/contracts/main.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/contracts/main.rs)).

## Damaged files

Write two kinds of damaged-file tests. First, rewrite a file's footer or page index so metadata contradicts its pages. [`crates/scandal-parquet/tests/damaged.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/tests/damaged.rs) shifts `first_row_index`, strips an encoding from the footer, sets `total_uncompressed_size` to `i64::MAX`, and inserts a 4 GiB hole between pages, asserting errors on bad metadata and bounded `stats.peak_bytes` on overstated sizes:

```sh
cargo test --profile ci --locked -p scandal-parquet --test damaged \
  a_page_with_other_rows_than_the_offset_index_says -- --exact
```

Second, corrupt bytes inside a compressed page body or checksummed block while leaving headers intact (see [`crates/scandal-parquet/tests/differential.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/tests/differential.rs) and [`crates/scandal-duckdb-format/tests/differential.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-duckdb-format/tests/differential.rs)). Assert that skipping the damaged page succeeds while decoding it returns an error.

## Checks for a host adapter

When writing a host adapter to connect a query engine (the host) to ScanDAL ([Embed it in an engine](engine.md)), check dependency isolation first. [`.github/scripts/format-dependencies.sh`](https://github.com/spiraldb/scandal/blob/develop/.github/scripts/format-dependencies.sh) verifies that no adapter or table format pulls in a file format as a normal dependency:

```sh
bash .github/scripts/format-dependencies.sh
```

On Linux, [`scripts/check-duckdb-adapter.sh`](https://github.com/spiraldb/scandal/blob/develop/scripts/check-duckdb-adapter.sh) also builds and loads a standalone DuckDB plugin without bundled formats.

Next, compare pushed SQL queries against the host's native reader using [`host_aggregates.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/tests/support/host_aggregates.rs). It provides Parquet fixtures and an in-place file replacement helper for cache invalidation. The DataFusion test runs 54 queries per seed (decimals, `-0.0`, `NaN`, `COUNT(DISTINCT)`, `FILTER`, `GROUPING SETS`, `LIMIT`/`OFFSET`):

```sh
SCANDAL_SEED=100 SCANDAL_CASE_COUNT=1 \
  cargo test --profile ci --locked -p scandal-datafusion --test aggregate_review generated_aggregates::
```

Install your optimizer rules and assert both the pushdown in the physical plan and reduced work: fewer partial rows than input rows ([`crates/scandal-datafusion/tests/aggregate_review.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/tests/aggregate_review.rs)) or exact `pages_decoded` counts on Top-N ([`crates/scandal-datafusion/tests/pushdown/payload.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-datafusion/tests/pushdown/payload.rs)).

## Loom for core concurrency changes

Format readers can skip this section. Whenever you change atomics, worker parking, memory accounting, the cross-scan metadata cache (`Store`), the reader queue, the storage speed estimator, or a host adapter's waiter, run the Loom concurrency model checks in [`.github/workflows/ci.yml`](https://github.com/spiraldb/scandal/blob/develop/.github/workflows/ci.yml):

```sh
CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS="--cfg scandal_loom" \
  cargo test --profile ci --locked -p scandal-core --features loom --lib loom_ \
  -- --format=pretty --color never 2>&1 | tee /tmp/loom-core.log
scripts/check-loom-log.sh /tmp/loom-core.log link work::tests::models
```

Run the matching models in `scandal` (`-p scandal --features loom --lib loom_ -- values::models::`, checked with `scan::readers::models values::models`) and `scandal-duckdb-adapter` (checked with `native_io::waiter::tests`).

Pass `--cfg scandal_loom` via `CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS`, because `RUSTFLAGS` drops the frame-pointer flag in [`.cargo/config.toml`](https://github.com/spiraldb/scandal/blob/develop/.cargo/config.toml). Keep the cfg name `scandal_loom`, since dependencies such as `concurrent-queue` and `event-listener` react to `cfg(loom)`. Have new models assert `schedules > 1` (as `work::tests::models` does), and check logs with [`scripts/check-loom-log.sh`](https://github.com/spiraldb/scandal/blob/develop/scripts/check-loom-log.sh) so an empty filter fails.

Optional suites: `generated_parking` (`-p scandal --lib --features gather generated_parking`) fuzzes worker parking and reader wake notifications across shared memory budgets; `scandal-delta`'s ignored `checkpoints` test in `snapshot` checks Delta Lake interoperability when `DELTA_PYTHON` points at a Python interpreter with `deltalake` and `pyarrow`.
