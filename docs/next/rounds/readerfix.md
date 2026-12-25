# Reader fixes

Findings from `reviews/readers.md` and `reviews/pruning.md`, one commit each.

| Finding | Fix | Test, and what it did before the fix |
|---|---|---|
| Vortex zone map of dictionary codes | No evidence from a `Zoned` layout below a dictionary | `a_zone_map_of_codes_says_nothing_about_the_values`: `a = 1000` lost its rows |
| Parquet page rows differ from the offset index | The codec of a paged chunk has the page index, and `open` compares. This replaces the `WHOLE` part number | `a_page_with_other_rows_than_the_offset_index_says`: wrong rows, no error |
| Parquet page header encoding | Checked wherever a page is made. An encoding that the footer hides is an error, not a fallback | `a_page_in_an_encoding_that_the_footer_does_not_list`: wrong values, no error |
| Parquet weights | A whole chunk weighs what its page headers say. A dictionary weighs its page and an upper bound of both decoded forms | `a_footer_that_overstates_the_size_of_its_chunks`: peak of 9.2 EB. `the_weight_covers_both_decoded_forms` |
| Parquet chunk over 4 GiB | `Plan::unopened` with the page refinement | `a_chunk_over_4_gib`: failed to open |
| DuckDB deletes | Position is `vector_idx * 2048`; `start` is ignored | `deletes_are_rows_of_the_group_whoever_wrote_them`: no deletes in groups after the first |
| DuckDB WAL | `wal_paths` and `ensure_checkpointed` in `scandal-duckdb-format`, for the host to call | `commits_outside_the_file_are_refused` shows that the file alone silently lacks the row |

## Bugs that the current DuckDB reader shares

- **Deletes: confirmed, and fixed for both readers**, as they share `scandal-duckdb-format/src/catalog/storage.rs`.
  The DuckDB sources of v1.0.0, v1.3.2 and v1.4.0 (`src/storage/table/row_version_manager.cpp`, `SetStart` and
  `AppendVersionInfo`; `chunk_info.cpp`, `Write`) store `start + vector_idx * 2048`, where `start` is the row group's
  first row in the table. v1.5.2 has no such field in `RowVersionManager`. All versions find the vector by
  `vector_idx`. There is no bundled DuckDB source in the cargo registry, so these files were read from DuckDB's GitHub
  repository. The test builds the record by hand. No file from a 1.0 to 1.4 binary was tried.
- **WAL: the current reader and its hosts do not check either.** They are not changed. Only `scandal-next-compare`
  calls the new check. DataFusion, FFI and benchmark hosts that open `.duckdb` files should.

## Left open

- Rows that a wrong page index *excludes* are never opened, so the check cannot see them.
- A chunk over 4 GiB without an offset index, or with an encoding that only parquet-rs decodes, is still an error.
- One page header can still claim up to 2 GiB and have that much allocated by the decompressor (also in the current reader).
- The WAL check is advisory: `open` sees one object and cannot enforce it. A log whose commits are all checkpointed
  already, as after some crashes, is refused too.

