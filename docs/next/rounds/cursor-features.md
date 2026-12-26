# Cursor: validity, deletes and heaps

Three types still: Cursor, Stretch, Slot. The driver has no new counter.

## How each works

- **Rows of the host, tests over several columns.** The rows are the
  first facts of a stretch. A test waits for the pages of all its columns.
- **Validity, nesting.** Validity is an input of a page. A struct's own
  validity is a column. Both may cut at other rows than the values do.
- **Input found late.** A take that lacks bytes names all of them,
  subscribes and runs again. Describe opens footers and deferred layouts
  this way. Open does the same for pages that ask for more.
- **Deletes.** A hidden last column with a required test. A part without
  deletes carries a constant zone, so the test costs it no work.
- **Heaps.** The catalog's zones put the groups with the best keys first.
  A stretch hands over its k best rows. The rest stay in the stretch and
  are tested again under the bound the host answers with. The amount
  grows with the rows already handed over. The host owns the order:
  a wrong guess here costs work, never an answer. Keys that aren't
  numbers go in row order.

## Falls back

Lists, unnest and fallible tests. The host tests show 3 fallbacks for
fallible tests and 2 for unnest on DataFusion, 1 for unnest on DuckDB.
Deletes below other deletes return an error, not a fallback.

## Checks

The two generated suites cover nulls, nesting, host rows and deletes at
0, 0.1, 50, 99.9 and 100%, pages that ask for more and files of several
groups. They compare with brute force. Injected mistakes in each
feature failed a test. Only one directed test catches a reversed rank.

- `scandal-next` library: 690 pass. Cursor tests at 2,000 cases: 28 pass.
- DuckDB with cursor: 389 pass. `next_rechecks_the_local_revision_after_output_starts`
  fails in some runs, also without these features.
- DataFusion with cursor: 3 fail, also without these features:
  `a_read_that_never_runs_is_a_failure`, `the_last_stream_cancels_the_scan`,
  `the_last_partition_to_leave_ends_the_execution`. Not diagnosed.
- `generated_aggregates` failed one run of five: 2 of 5,000 queries, a
  LIMIT and OFFSET without an order. Not reproduced or explained.
- Not run: Loom, clippy, tests of the format crates.

## Time at eight workers, ms

| Case | Without | With | Pairs |
|---|---|---|---|
| Replay V-T6 | 11.7, 11.8 | 11.7, 11.4 | 2 |
| Replay P-T12 | 26.2, 26.0 | 26.0, 26.6 | 2 |
| Replay V-sparse | 11.6, 11.6 | 11.9, 12.2 | 2 |
| P-C20 DataFusion / DuckDB | 1270 / 1192 | 1225 / 1151 | 5 |
| V-C24 DataFusion / DuckDB | 94.1 / 64.7 | 95.6 / 61.9 | 20 |

C24 hands over 160 rows instead of 146,000 and more. Its first k rows
instead of its best made DataFusion 10% slower.
