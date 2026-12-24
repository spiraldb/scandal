# Generated scan testing

`crates/scandal/tests/generated_execution.rs` checks scans, splits, aggregates, probes and merges against an engine-free oracle. Hand-written tests remain for what it cannot express: specific interleavings, engine counters, real formats, Fixed and Tokio hosts, and Loom.

## Where to add a regression

Put a decision and its oracle together in Scandal. Use [adaptive morsel tests](../crates/scandal/src/kernel/morsel/adaptive.rs) for core window sizing, [Vortex split tests](../crates/scandal-vortex/src/splits/tests.rs) for chunk splits, [page cuts](../crates/scandal-parquet/src/page_index/morsels/tests.rs) for fragmented runs, [demand tests](../crates/scandal/src/plan/demand/tests.rs) for required fields, and [delete tests](../crates/scandal/src/plan/preload_deletes.rs) for admission and visibility. Test a format when the failure depends on how it interprets a file, exposes evidence or maps coordinates. For example, Parquet checks irregular physical offsets and Scandal checks the windows produced from those offsets.

Use [page demand tests](../crates/scandal-parquet/src/format/page_indexes/plan.rs) for refinement order and progress, [boundary cache tests](../crates/scandal-parquet/src/pages/boundary_cache.rs) for FIFO admission and [decoded segment tests](../crates/scandal-vortex/src/cache/tests.rs) for reuse and eviction. Check [window construction](../crates/scandal/src/kernel/row_set/window.rs) against [physical membership](../crates/scandal/src/plan/restriction/window.rs). Keep [Parquet index reads](../crates/scandal-parquet/src/format/tests/acquisition/refinement.rs) and [page buffer ownership](../crates/scandal-parquet/src/pages/tests.rs) with the adapter.

## What it generates

Each seed draws a swarm (the allowed node kinds, types, operators and features), then a case:

- a table of nullable `I32`, `F64` or `Utf8` columns, up to 1,024 rows, with values near NaN, `-0.0` and duplicates;
- a plan tree of test nodes: `Columns` leaves with page cuts and dictionaries, `Partitions`, `Empty`, `Zoned` (exact zone statistics), `Selected` (row restriction), `Deleted` (stored deletes) and `Lazy` (opens after reading a footer, reporting an exact or estimated row domain);
- a query: predicate under one of the host float orders, projection, ordinal or row address, forward, reverse or unordered delivery, LIMIT, engine splits, or aggregates (including answers from metadata); or instead a random or sorted probe, or a merge over partition runs;
- a host: workers, reads in flight, PCT priorities with change points, handoff, deferred compute, injected read failures, memory budgets, scan reuse and cancellation.

Each seed runs a plain-leaf reference, a neighbor that changes one choice and the generated case. Eligible cases also exercise secondary lookups, a predicate update during an outstanding read and cancellation.

Strict replay compares rows published at each step and physical index probes, including the partition, lookup scope, proof strength and returned rows. The scalar oracle checks each proof before the next transition. For aggregate partials the host records batch lengths and checks the final answer after merging. The host records publication before moving rows into a split or starting a reuse pass. Five negative controls cover incorrect payloads, missed wakes, byte accounting, stale predicates and unsettled transfer credit.

## Oracle and contract

The oracle computes the answer from the table alone. Ordered output must equal the required prefix exactly. An unordered LIMIT may return any eligible submultiset of its size. Aggregates, probes and merges are compared as tagged rows. A failed read or exhausted budget must surface as an error, never as a wrong answer. After every host step the scheduler's in-flight reads and bytes must equal what the host holds, and at the end everything must drain. A stall, conservation breach, wrong answer or panic is a failure.

The generator follows the engine's documented contracts, for example `RowDomain`: an estimated extent never sits under a node or query that needs positions. It does not steer around known bugs.

## Run a range

```sh
SCANDAL_CASE_START=0 SCANDAL_CASE_COUNT=2000 SCANDAL_CASE_DIR=/tmp/cases \
  cargo test --profile ci -p scandal --test generated_execution generated_cases -- --exact --nocapture
```

The default is 256 seeds from 0; 2,000 seeds take about 20 to 30 seconds. `scripts/scan-campaign.sh range START COUNT` does the same with preserved artifacts and automatic reduction.

## Replay and reduce a failure

Run `scripts/scan-campaign.sh replay PATH...` on downloaded records or directories.
It skips progress and metadata files, rejects missing paths or an empty selection,
and runs each input in a fresh process. Saved event traces replay strictly.
Bare cases run a new schedule. The artifact directory holds one numbered log per
input in the order listed in the NUL-delimited `records.nul` and an attempted
and failed count in `summary.log`.

A failure writes `<seed>-original-<hash>.json` to `SCANDAL_CASE_DIR` and prints the replay command. The record holds every scheduling decision and observation.

```sh
SCANDAL_CASE=/tmp/cases/<seed>-original-<hash>.json SCANDAL_REDUCE=1 SCANDAL_CASE_DIR=/tmp/reduced \
  cargo test --profile ci -p scandal --test generated_execution replay_case -- --exact --nocapture
```

Strict replay consumes the recorded events and fails on any divergence. `SCANDAL_REDUCE=1` also writes a smaller record with the same finding. Use absolute paths. `scripts/scan-campaign.sh replay PATH...` strictly replays downloaded CI records. `scripts/scan-campaign.sh controls` checks that all five injected test-host defects are detected, reduced and classified.

## Fuzz

`fuzzed_cases` lets libFuzzer steer the generator's choices; every input is a valid case. Plain `cargo test` runs 256 random inputs.

```sh
cargo +1.100.0 bolero test fuzzed_cases -p scandal --rustc-bootstrap -T 20min -s leak -l 4096 --engine-args=-len_control=0
```

## Add a regression

Save the `case` of a reduced record (`jq .case reduced.json`) as `crates/scandal/tests/regressions/execution/<short-name>.json`. `replay_case` runs every file there on each `cargo test` and requires it to pass and replay strictly. Confirm it fails without the fix.

## Stream completion and transfer settlement

In the [staggered Vortex failure](https://github.com/spiraldb/scandal/actions/runs/49215042276/job/151403413701),
the final partition had drained and dropped with 18,300 bytes active. The file
contains several segments of that size. The failure log did not capture the
remaining owner. The deterministic [transfer tests](../crates/scandal-tokio/tests/runtime_suite/transfer_lifetime.rs)
hold the producer after delivery and before acknowledgement on a fixed
thread and on Tokio. Both expose the full 16 KiB charge after consumption.
Settlement leaves only resident credit if the output still aliases a
buffer. Its last drop returns that credit. A separate gate exercises the
wake when a widened read releases its extra transfer bytes after the initial
acknowledgement.

After all producers have stopped, a host that owns the whole scheduler can
wait for transport settlement with `SharedIoPump::wait_for_idle`. Keep its
driver running through the wait. Shared consumers can still retain buffers.
A partition can finish independently of that scheduler-wide boundary.

## CI

Pull requests run the default 256 seeds, the regression corpus, 256 fuzz inputs and the controls. Each push to `develop` runs 20,000 seeds. Nightly runs four shards of 100,000 seeds and 20 minutes of libFuzzer. Failing ranges upload their records and reductions.
