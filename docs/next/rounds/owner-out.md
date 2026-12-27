# The scan crates without the owner

Branch `ngates/sn-owner-out`, from 5ab8a297f. The first engine stays as the control. A query the cursor cannot run is an error that names the gap; there is no fallback.

## What is deleted

244 files, +1,369 / -34,127 lines (`src`, with the tests in it, +630 / -24,067). To be done again in this order; the first three commits do not each compile alone:

1. fb94b3fe6: bound files load without the owner (`seam/load.rs`).
2. 6cd5c7103: `scandal-next-core/src/engine` and its tests. The bank, the cursor and the link stay.
3. 1f0d74eea: `lattice/` except `cursor/` and `device/`, recipes, selection, split, `Side::Owner`.
4. 0e3e11b53: both hosts, `scandal-tokio/src/device`, examples, harness arm. DuckDB loses the setting `scandal_next_owner`.
5. c27469796, 151f078dc, b04bfd4f8: tests.

Found on the way: a parser that asks for more and names nothing made the cursor's loader loop for ever; a span with an object number the host did not name was a panic, and a plan that lists its own objects could read another file's bytes. All three are errors now.

`scandal-next-list` stays for the lists branch, which also uses `recipes::apply` and `recipes::partial`: keep those two when both merge.

## Tests

- 66 moved to the cursor: 62 in `scandal-next/tests/contracts` and `tests/{generated,positions}.rs`, the rest beside the code they test. The format, table and host tests that ran the owner now run the cursor in place.
- 544 deleted. Nearly all state the owner's grants, credit, division, prices or event order. Some state contracts, but through the owner's trace, and are not moved. Write these again for the cursor:
  - several scans on one bank: a cancelled scan or a dropped read passes its slot to the peer, and a device that rejects a wave is not entered again (`core/tests/ownreview.rs`, `scenarios/contracts`);
  - errors in fallible parts: a sibling or a wrapper guards them, and a failed optional table is not a failed filter (`lattice/tests/mod.rs`, `recipes/tests.rs`);
  - a null test or a count needs only validity (`lattice/tests/planner.rs`);
  - which reads a top-N heap saves (`lattice/tests/topn.rs`, 11 tests).
- 89 tests wait for a gap. Each is `#[ignore = "gap of the cursor: ..."]`, so `grep` lists them:

| Gap | Tests |
| --- | --- |
| lists | 48 |
| unnest | 8 |
| aggregates from zones | 10 |
| objects that a plan lists (Iceberg, Lance tables) | 8 |
| a reduction over no rows emits no state (`scan::Batch` promises one) | 5 |
| a cell held above several files is read for each file | 2 |
| maps read without use, or dearer than the page | 2 |
| one each: zones below a validity; deletes read before the filter; a page index is not weighed; a null test reads the values; a dropped scan does not end its workers; a Bloom filter above the groups | 6 |

Without an ignored test: bytes that a plan holds from its trailer (`holding_bytes`) are read again. No code of the cursor looks at them; the example in `scandal-next-format/README.md` shows two reads where the first engine needs one.

Weaker checks: the cursor may read bridged bytes twice (`parquet/tests/common/seam.rs`), join reads, and need not share one array between batches (`vortex/tests/cuts.rs`), and ask for output pages before a test is known (`contracts`).

What ran (debug, no timings):

- `check --all-targets` of the 16 next crates, `scandal-tokio` and the `scandal-duckdb` workspace compiled before the test commits, which the test runs then built again.
- `scandal-next` library: 325 passed and 2 failed; both are in `switch`, one is fixed and one is a gap, and `cursor`, `device` and `switch` passed again. `generated_cases`, `generated_cases_on_device` and `generated_heaps` pass with 2,000 cases each.
- The format and table crates: 102 passed, 52 ignored, 3 failed. One of these was a list query, now ignored; `compressed_pages` and the README example are fixed and pass.
- The whole `scandal-duckdb` workspace passes, and so do the Loom models of the core (6) and `scandal-next` (17).
- Not run: the ignored `mixed` suite, clippy, the harness, the Loom models of `scandal-next-io`, builds with each feature alone, and one full run of everything at the last commit.

## Second step: the first engine

About 6,900 lines of `src` and 11,400 of tests in `scandal-next` (sizes are whole files).

- `resolve` 1,095, `scan.rs` 972, `explore` 946, `region/` 1,896, `evidence` with `price` 527, `reads` 484, `audit/` 448, `batch` 245, `handle` 41; in `scan/host.rs` (367) `Side`, `Hand`, `Read`, `Progress::Reads`, `Lookahead`, `max_reads`.
- Partly: `ledger` 406 (the cursor uses `Rates`), `policy` 190 (`SPLIT_ROWS`, `BATCH_ROWS`, `ENTRY_ROWS`, `TRIAL_SHARE`, `RUN_BYTES`), `aggregate` 237 (keep `uses_stats`; keep `Zone::partial` and `key` for aggregates from zones), `counters` 148, `resolve::leaf_bytes` (used by `plan.rs:625`), `region::values::compact`, `Facts.held` in `condition/domain.rs`.
- Tests: `src/tests/` 6,000 except `switch.rs` 255, `tests/sim*`, `scaling`, `addresses` and support 5,421. The simulator's oracle and table maker are worth driving the cursor.
- With it: `scandal-next-compare` 1,239, `scandal-bench/benches/scaling_bench.rs`, the control arms, and the comparison half of every format's differential test, which needs another oracle.
- Do not start before the gaps above are closed: the first engine is the only one that runs those queries.

## What is there twice, largest gain first (not done)

1. An object has five names: number, `Object`, `Name`, `File`, and the digest `Source`, which nothing compares (`core/seam/id.rs:7-60`, `core/seam/device.rs:12-27`, `plan/objects.rs`); `device/io.rs` searches back from name to number. One shared `Object` in the slot and the read also closes the gap of listed objects.
2. A value is kept once in five ways: `Slot` for pages, weak `Keys` of byte slots, weak `Shared` cells (`device/plan.rs:8-37`), `Arrived.cells` (`cursor/pages.rs:21`), and the plan's `Cell`. Slots for cells, owned by the scan, also read a shared cell once.
3. Landings: every read makes its own `Route`, so `complete_all` and `complete_timed` never find two of one origin (`core/seam/device.rs:71-118`, `core/cursor/reads.rs:64-112`). `Route` has one implementation, and nothing outside calls the two. (Being replaced with the I/O seam.)
4. `Kinds` and `Buffer` have one real implementation and a toy in tests (`core/seam/mod.rs:14-47`); `concat` and `empty` have no caller. Every core type carries the parameter.
5. Work is priced twice: `Rates` by goal (`lattice.rs`), and three minima `costs` beside it (`device/mod.rs:53`).
6. Counters four times: `Stats` (`scan/host.rs:226`, about half only for the first engine), `Records` (`device/records.rs`), thread counters (`counters.rs`), lock counts (`core/lib.rs:18-51`; nobody calls `lock_count`).
7. The link has three types: `policy::Link:47`, `core::Link` and `Estimate`, `scan::LinkEstimate` (`host.rs:139`).
8. Limits are stated twice: `Config.memory` and `reads` (`host.rs:93,101`) and the bank's, `scan::Bank` around `core::Bank`, `flying` and `outstanding` beside the balance.
9. Options no host sets: `Lookahead`, `resident`; `max_reads` is ignored by the cursor.
10. Rows are selected in `selected` (`cursor/planning.rs:69`), in the page cache of `device/advice.rs:13`, and in `region::values::compact`.
11. Two image hosts: `drive_cursors` (`cursor/mod.rs:40`, public but for tests) and `tests/support/image.rs`.
12. `fail` after the end still sets a cause, so a scan that is cancelled when done fails (`core/cursor/mod.rs:130`).
13. The feature `join-counts` of `scandal-next-vortex` is `counters` by another name.
