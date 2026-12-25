# identity: cells are their allocation, declared by the plan node

Part 1. Part 2 (one visit per child, one field for evidence and descent, joining reads by span) waits for
the integration.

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
| 1, statistics of dictionary codes | a Vortex column has one function for layouts of values and one for layouts of codes, and only the first knows evidence | `a_dictionary_with_statistics_of_its_codes` |
| 2, a table of another type proves "no nulls" | `Visit::describes` compares the type of all evidence with the node's field before anything is derived from it | `a_table_of_another_type_proves_nothing_about_nulls` |
| 4, resident blocks in a chain of long strings | the chain is followed through listed blocks only | `a_string_in_a_block_that_is_not_its_own_is_an_error` |
| 7, a failed read that nobody has parsed | the cell fails when its first read does, and what becomes required asks again for inputs that failed as an option | `an_optional_read_that_failed_is_repeated_for_what_is_required` |

- **1 cannot be made impossible by the evidence type.** Evidence carries its type already, and codes can have the
  type of the values: `u8` codes of `u8` values. A plan node has the type and the rows of the values even where
  its bytes are codes, so nothing in the core can tell. That would take a shape for dictionaries, whose
  codes are a node of their own with their own type. The separate function makes the mistake impossible in
  Vortex. The other readers take no statistics of codes.
- **5** (inputs of evidence are let go before the field that declares them is visited) is left to part 2.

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

In `hits_full`, 39 of 56 MB are decoded columns, which are not charged once their leaves are released.

## Instructions

Callgrind over the scan, millions, base 9601e2b2 against here before the fixes of the second review: `hits_full`
3,045.1 and 3,044.3, `q1` 2,255.2 and 2,253.5, `one` 1,128.3 and 1,126.9, `wide` 1,072.8 and 1,073.7, `long`
2,250.3 and 2,279.5. Row hashes of all five agree.

## Size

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

## Limits

- Bytes are charged by slice and not by allocation, and decoded columns of a running batch are not charged.
- The parts of a Parquet dictionary that are decoded when first used are not in its weight.
- D33 is not built: evidence of one node is still applied together.
