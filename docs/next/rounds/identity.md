# identity: cells are their allocation, declared by the plan node

Part 1 is identity and lifetimes. Part 2, on top of `sn-integrate` at 9a293eac, visits each child once.

A cell is found by the address of its allocation, in one weak table per scan. The table never decides how
long anything lives. That is `Holds`: the values that a node declares with `Plan::holding` or names itself,
kept while somebody works below the node. Formats write no names. `Key`, `CellId`, `place`,
`Cell::shared` and `SHARED_PART` do not exist here.

## Findings of the review

The tests for 1 to 5 fail on `sn-keys`.

| finding | outcome | test |
|---|---|---|
| 1, packed offsets of DuckDB | cannot be written: nothing packs a place | `place(7, 0, 524304) == place(7, 1, 16)` on `sn-keys` |
| 2, zoned column in a zoned column; 3, page zones of two columns | each table is its own value | `tables_made_of_the_same_bytes_are_apart` |
| 4, two table names with one hash | the opening cell is the identity | `two_tables_of_one_file_are_apart` |
| 5, a long string in a foreign block | checked against the segment before it is asked for, at the start and further on | `a_string_in_a_block_that_is_not_its_own_is_an_error` |
| 6, inputs of private values stay for the whole scan | they go with their user | `what_a_private_value_was_made_of_goes_with_its_user` |
| 7, buffers that a value refers to are not counted | the input stays with the value and counts once | `a_value_counts_while_what_was_made_of_it_refers_to_it` |
| 8, a speculative value is read twice | both ask for one allocation, so there is one slot | the scan-wide table |
| 9, a failed optional load spoils a needed one | whoever asks next tries again | `a_failed_value_is_read_again_for_whoever_asks_next`, `an_optional_read_that_failed_is_repeated_for_what_is_required` |
| 10, values that need each other | fail, and are let go | `values_that_need_each_other_are_let_go` |

- **7** needs a rule for formats: a value that keeps an input alive must hold the `Arc` it was given. The scan
  looks at the reference count when the value is made. A copy of the `ByteBuffer` inside is not seen.
- **10** catches a value that is above itself. A format that makes new cells without end, or answers `More`
  for ever, is not caught. Cycles that nobody drives are broken when the scan closes.

## Findings of the second review

`reviews/codex-identity-code.md`. The four below were fixed here. Each test failed before its fix.

| finding | outcome | test |
|---|---|---|
| 1, statistics of dictionary codes | a Vortex column has one function for layouts of values and one for layouts of codes, and only the first knows evidence | `a_zone_map_of_codes_says_nothing_about_the_values` |
| 2, a table of another type proves "no nulls" | nothing is taken from a table that could not be evaluated, its null counts included (the fix of `sn-integrate`, which replaced mine) | `failed_zones_cannot_rule_out_nulls_for_a_dictionary` |
| 5, inputs of evidence die before the field is visited | the field is visited first, and its evidence hangs below that visit (part 2) | `what_evidence_was_made_from_stays_for_the_field` |
| 4, resident blocks in a chain of long strings | the chain is followed through listed blocks only | `a_string_in_a_block_that_is_not_its_own_is_an_error` |
| 7, a failed read that nobody has parsed | the cell fails when its first read does, and what becomes required asks again for inputs that failed as an option | `an_optional_read_that_failed_is_repeated_for_what_is_required` |

- **1 cannot be made impossible by the evidence type.** Evidence carries its type already, and codes can have the
  type of the values: `u8` codes of `u8` values. A plan node has the type and the rows of the values even where
  its bytes are codes, so nothing in the core can tell. That would take a shape for dictionaries, whose
  codes are a node of their own with their own type. The separate function makes the mistake impossible in
  Vortex. The other readers take no statistics of codes.

## Findings of the third review

`reviews/codex-visit.md`. All five reproduced, each with a test that failed before its fix. 6 is D38.

| finding | outcome | test |
|---|---|---|
| 1, a node in place of two fields | where a node is visited is one value (`Place`: allocation, base and depth), compared as a whole | `a_node_may_stand_for_two_fields`, and the oracle's `twins` |
| 2, a lost wake | a subscription is a guard, and dropping it is its event | `a_failure_wakes_whoever_waits_for_the_rest_too`, and a Loom model of the same name |
| 3, required failures disappear, and retries wait for nothing | a slot knows whether its inputs were asked for by somebody who insisted; what is missing is looked up, not counted; what is replaced is not charged any more | `a_required_read_that_failed_is_not_repeated`, `an_optional_read_that_failed_may_be_lent_later` |
| 4, a marker of a long string in a segment that lists no blocks | refused by the decoder | `a_long_string_in_a_segment_that_lists_none_is_an_error` |
| 5, a child built twice by a split that is given up | the child stays with its column until the walk gets there | `dividing_a_struct_costs_the_same_per_leaf` with statistics on the pages |

- **1.** In half of the oracle's cases one node now stands for both `n.t` and `q`. Without the depth in `Place`, 182
  of 1,000 cases fail. The columns of such a node have leaves of their own, so its bytes are read for each.
- **2.** The last event to go puts the task on a list in the registry, under the last of all locks. Whoever calls
  into the scan readies what is on it before it leaves, under the scan lock. The functions that passed waiters
  around are gone. A task still waits for all of its events. The check for tasks that wait for nothing also
  sees that list, and slots that are being dropped.
- **3.** A failure under a required demand is reported, and one under an optional demand is asked for again, once.

The review of these fixes, `reviews/codex-visit-fixes.md`, left three more. Each test failed first.

| finding | outcome | test |
|---|---|---|
| an optional failure still spoils required work | the first who insists has failed inputs asked for again, also those that a lent leaf was found with | `an_optional_read_that_failed_before_the_first_use_is_repeated` |
| a child that waits for a read is built twice | nothing is cut through a node that some column waits at | `a_page_that_is_not_open_is_built_once` |
| waiters stay after the scan is closed | closing takes the list away | `nobody_is_woken_once_the_scan_is_closed` |

## Part 2: one visit

- **A field.** `Visit::field` visits a field of the root struct for the first who needs it, evidence or columns.
  The cursor of each column starts from that visit. Statistics of a column hang on the plan of the column. The
  struct collects those of all fields into one offer, so a condition on two columns still sees both tables
  (`tables_of_two_columns_decide_a_condition_together`). This now works in Vortex too.
- **A chunk of a nested struct.** A column takes the child that another column has reached from the same parent.
- **A cut.** Both sides take the slot of the leaf that is cut before either is published, as before. The side
  before the cut now takes that slot without going down to it again. No other leaf slot is shared, so nothing
  here stands in the way of leaves private to their batch.
- **Gone.** The tables of built fields in Parquet and DuckDB, `Group`, `Chunks` and both `Field` types, and the
  walk down to a row that estimated what evidence costs. The estimate now uses what the node and the field
  declare. `AnyCell` is sealed.

`a_chunk_of_a_struct_is_built_once` and `dividing_a_struct_costs_the_same_per_leaf` count: 20 chunks built for
three columns, and with 8 workers as many leaves built as opened (816 to 8,279).

**Reads are not joined by span, because nothing would use it.** A counter in the registry (not committed)
compared every registered span with the reads in flight and with all that had arrived. The scan of a comparison
case starts after its footer:

| | spans | inside a read in flight | inside a read that had arrived |
|---|---|---|---|
| `long`, `wide`, `one`, `q1`, `hits_full` | 4,477 | 0 | 0 |
| readers' tests, small random files | 199,000 | 28 (0.45 MB) | 19,144 (7.1 MB) |

- Users of one cell already join its read, and a read in flight keeps its cells.
- Of the 19,144, 17,350 are Parquet. All but 13 are bytes that nobody had asked for by themselves: they lie in the first
  read of a file's end, or in a gap that was read along. Vortex and Lance keep the end of the file and serve
  segments from it. Parquet keeps it too, and serves page indexes, pages and dictionaries from it
  (`Footer::need`). A file of up to 64 KiB is read once, which its test checks for every query.

## Where memory goes

One counting allocator, 2 workers, MB of heap growth at the peak. `long` and `wide` are DuckDB files.

| | base 9601e2b2 | `sn-keys` | here |
|---|---|---|---|
| `long`, limit 1 GiB | 721 | 80 | 301 |
| `long`, limit 64 MiB | 112 to 157 | 16 to 30 | 109 to 134 |
| `wide`, limit 1 GiB | 173 | 70 | 156 |
| `wide`, limit 64 MiB | 79 | 6 | 68 |
| `one`, limit 1 GiB | 17 to 19 | 14 to 17 | 14 to 15 |
| `q1`, limit 1 GiB | 34 | 24 to 28 | 27 |
| `hits_full`, limit 1 GiB | 63 to 67 | 59 to 65 | 59 to 60 |

`long` reads 713.3 MB and `wide` 156.0 MB in every column, but for up to 1.0 MB more in `sn-keys` at 64 MiB.

**Blocks with several users stay while there is room.** `long` and `wide` read no fewer bytes for it than
`sn-keys`, which keeps at most 1/16 of the limit. But kept values are used again. Counted are lookups that
found a finished value that nothing but the queue held:

| | scans | with reuse | lookups | bytes |
|---|---|---|---|---|
| `long`, 1 GiB, 2 workers | 1 | 1 | 7 | 1.8 MB |
| `long`, 64 MiB, 1, 2, 4 and 8 workers | 4 | 4 | 2, 10, 29, 67 | 0.5 to 17.6 MB |
| `wide`, 1 GiB, 2 workers | 1 | 1 | 334 | 87.6 MB |
| `one`, `q1` | 2 | 2 | 36 | 0.2 MB |
| `hits_full` | 1 | 0 | 0 | 0 |
| DuckDB tests, random files | 896 | 562 | 2,286 | 39.2 MB |
| oracle, simulated and threaded, reruns included | 33,861 | 9,109 | 39,332 | 15.2 MB |

So without any retention `wide` would read up to 87.6 MB again. The reuse is close by: `sn-keys` needs only 4 MB
of kept values for it at 64 MiB.

**The overrun at 64 MiB is reads that cannot be freed.** Reads are coalesced to a few MB. The values are slices
of them, and one kept slice keeps the whole allocation. `long`, MB at the peak of one run:

| workers | heap | allocated by reads | of these in flight | charged cells | parsed | decoded, running batches and output |
|---|---|---|---|---|---|---|
| 1 | 104 | 101 | 0 | 66 | 1.7 | 1.1 |
| 2 | 111 | 108 | 2.9 | 65 | 1.7 | 1.1 |
| 4 | 134 | 131 | 5.2 | 63 | 1.7 | 1.5 |
| 8 | 156 | 153 | 6.6 | 60 | 1.8 | 1.1 |

Leaf inputs and opened leaves were 0. Read memory that nobody is charged for, without what is in flight: 35, 40,
62 and 86 MB, so about 35 MB plus 7 MB per worker. It isn't decoded columns, as I first thought. At 1 GiB there
is no overrun, because nothing is evicted. Charging the backing allocation (finding 6, D38) would show it, and
evicting by read instead of by slice would fix it.

Part 2 changes none of this. MB at the peak of three runs, part 1 against part 2, limit 1 GiB: `long` 301 to 303
and 301 to 302, `wide` 157 and 157, `one` 14 to 15 and 11 to 15, `q1` 27 to 34 and 27 to 30, `hits_full` 58 to 62 and
56 to 66. At 64 MiB: `long` 111 to 124 and 110 to 123, `wide` 70 to 71 and 70 to 71. Bytes read are equal, but for the
gaps read along, which vary by up to 0.05 MB between runs.

In `hits_full`, 39 of 56 MB are decoded columns, which are not charged once their leaves are released.

## Instructions

Callgrind over the scan, millions, base 9601e2b2 against here before the fixes of the second review: `hits_full`
3,045.1 and 3,044.3, `q1` 2,255.2 and 2,253.5, `one` 1,128.3 and 1,126.9, `wide` 1,072.8 and 1,073.7, `long`
2,250.3 and 2,279.5. Row hashes of all five agree.

Part 2, millions, after the merge and with one visit: `hits_full` 3,043.5 and 3,044.2, `q1` 2,251.2 and 2,256.5, `one`
1,127.4 and 1,127.7, `wide` 1,076.9 and 1,065.0, `long` 2,280.2 and 2,279.6.

## Size

Part 2: `scandal-next` 74 lines more, Parquet 33 less and DuckDB 35 less, so 6 more. The growth is in
`evidence.rs` (40): evidence of several fields taken together, which the readers did with their tables of
fields. Taking a child that another column has reached costs about 12 in `explore.rs`. Part 1:

`src` without tests against 9601e2b2: `scandal-next` 105 lines more, the readers 27 less, so 78 more in all.

- `resolve.rs` has all of the growth (106). About a third is `Holds`, lifetimes that a node declares. The rest
  is what a scan-wide slot has to survive: failing and being asked for again, needing itself, and being
  referred to by values made of it.
- `plan.rs` and the tables of cells in the readers shrink.

## Checked in part 1

- Oracle, release: 10,000 simulated and 10,000 threaded cases pass, and the naive reader agrees on 10,000. Bytes are
  read twice in 2,928 simulated cases and metadata is parsed twice in 1,000, because evicted values are made again.
- Unit tests: 61 pass, `a_chunk_that_describes_itself` fails (D23).
- Loom, six models: 778, 40, 26, 12, 7 and 4 interleavings.
- The readers' tests, release, `SCANDAL_CASE_COUNT=200`: all pass.

## Checked in part 2

- Oracle, release: 10,000 simulated and 10,000 threaded cases pass, and the naive reader agrees on 10,000. Among the
  simulated ones bytes are read twice in 3,741 cases and metadata is parsed twice in 831. The merged tree without
  part 2 has 3,819 and 1,120.
- Unit tests: 81 pass. `a_chunk_that_describes_itself` is ignored in `sn-integrate` and untouched here (D23).
- `a_chunk_of_a_struct_is_built_once` (60 instead of 20), `tables_of_two_columns_decide_a_condition_together` and
  `what_evidence_was_made_from_stays_for_the_field` fail without part 2.
- Loom, seven models. The readers' tests, release, `SCANDAL_CASE_COUNT=200`: all pass. DataFusion's six, in debug, pass too.
- Row hashes of all five cases equal the base.

## Checked after the reviews

- Oracle, release: 10,000 simulated, 10,000 threaded and 10,000 naive cases pass, half of them with one node in two
  places.
- Unit tests: 89 pass, one is ignored (D23). Loom: eight models. All crates' tests pass in debug, and the readers'
  in release: `SCANDAL_CASE_COUNT=200`, and 1,000 for Parquet and Vortex.
- Row hashes and bytes of the five cases equal the base, before the last three fixes and the change to Parquet. With
  them, `hits_full`, `q1` and `one` still have the same hashes, reads and bytes; `wide` and `long` were not rerun.
- Callgrind, millions, before and after the third review's fixes: `hits_full` 3,044.2 and 3,044.7, `q1` 2,256.5 and
  2,253.6, `one` 1,127.7 and 1,127.9, `wide` 1,065.0 and 1,063.7, `long` 2,280.1 and 2,282.7. Not measured again for the last three fixes or Parquet.

## Limits

- Bytes are charged by slice and not by allocation, and decoded columns of a running batch are not charged.
- The parts of a Parquet dictionary that are decoded when first used are not in its weight.
- D33 is not built: evidence of one node is still applied together.
