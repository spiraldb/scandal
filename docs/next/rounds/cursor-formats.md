# Which formats run on the cursor

Every format runs on the cursor. Lists, unnest and fallible tests go to the owner core and print why.
`SCANDAL_NEXT_ENGINE=cursor` selects it for all tests of a crate; no test takes a parameter.
Passed and failed count tests of one crate. A crate can both run and fall back, by query.

| Format or host | Runs | Falls back | Fails |
|---|---|---|---|
| Iceberg on Parquet, with position deletes and vectors | 9 of 9 | - | - |
| Lance files | all | lists | - |
| Lance tables, with deletes and added columns | 6 of 6 | - | - |
| .duckdb files | all | - | - |
| tablet | 9 of 9 | lists | - |
| toy | 8 of 8 | - | - |
| Vortex files | all, with `join-counts` too | lists | - |
| Parquet files | all but 3 | lists | see 1 to 3 |
| Arrow files | all but 1 | - | see 4 |
| `scandal-next-format` contracts | 5 of 5 | - | - |
| `scandal-next-list` | kernels only, no engine | - | - |
| DataFusion: Parquet, Vortex | 38 of 38 | unnest, fallible tests | see 5 |
| DuckDB: Parquet, Vortex, .duckdb | all | unnest | - |

Iceberg, Lance, tablet, toy and Arrow have no host on this engine. Their own tests drive a scan.

The four that fail return the right rows and miss an expectation about work or damage.
1. `membership_can_exclude_a_key…`: the cursor does not read a Bloom filter below a file. The owner core fails it too.
2. `a_page_with_other_rows_than_the_offset_index_says`: the cursor reads whole column chunks and ignores
   `refinement()`, the page index, so it never sees the damaged index. One row of a chunk costs the chunk.
3. `exact_list_count_uses_parent_rows`: it falls back, and the owner core does not count the page it opens.
4. `two_columns_exclude_unused_buffer…`: the cursor reads across a gap of 128 bytes and reports no `bytes_bridged`.
5. `advice_does_not_run_before_its_guard` missed its 5 s limit once with all suites running together. In 200
   runs on a loaded machine the cursor missed it 0 times and the owner core 50, so it measures load.

## What the engine does for formats
- A scan without a bank gets its reads from `Worker::step`. This uses `Bank`'s submit callback in one place:
  `Handed`, `hand` and `Scan::start` in `scan/host.rs`. It has to follow when hosts pull reads by `next_read`.
- `Scope` (`lattice/device/plan.rs`) holds what is shared below a node: object names, held cells, lent bytes. Each
  file has one under that of its table. It is a new concept: a delete file or tail serves several files, so neither
  can belong to one file.
- Zones at hand exclude a file before the format is asked for it, and again before its layouts are read.
- Exact zones of a whole file answer a scalar aggregate without a page.
- A test that needs no read runs first.
- `ColumnPlan::constant` states the zone of a constant column, for Iceberg defaults and absent Lance fields.

## Answers
`crates/scandal-next/tests/support/shares.rs` runs a file of each of the nine formats on both cores at 0, 0.1, 50,
99.9 and 100% kept, each also with no rows, every thousandth row, or all others selected by the host. Rows and
addresses agree everywhere. A fallback fails this check.

Not run: clippy, Loom, `generated_cases` of the present engine, real tables and any timing. Deletes below deletes are an error.
