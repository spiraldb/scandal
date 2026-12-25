# Review of the new readers (reading only; nothing was built or run)

Paths: `next-parquet` = crates/scandal-next-parquet/src, `next-vortex` = crates/scandal-next-vortex/src in /mnt/nvme/scandal-next-review.
`next-duckdb` = crates/scandal-next-duckdb/src, `duckdb-format` = crates/scandal-duckdb-format/src in /mnt/nvme/scandal-next-parquet.

## Correctness

### High: wrong rows silently
1. **Page leaves never compare the page's row count with the offset index.** next-parquet/pages.rs:55-59, chunk.rs:267-290 (`open` page branch), select at 360.
   Input: an offset index that passes `offset_index_is_sound` but has a shifted `first_row_index`, e.g. pages of 100+100 rows listed as starting at 0 and 90. Rows 90..100 of page 0 vanish and page 1 is shifted by 10 against the other columns. The core's length check (scandal-next/src/batch.rs:310) only fires if a selected row lies past the real end of a page, so most filters return wrong rows. Whether the bug shows also depends on whether the core refined or read the whole chunk.
   The current reader fails here: pages/skipped.rs:138, vortex_page/dict_array.rs:165, and a test with a shifted index at scandal-parquet/src/pages/tests.rs:512.
   Fix: `open` must know the leaf's rows (give the paged codec the `PageIndex`, or pass the leaf's rows to `Codec::open`) and require equality.

2. **DuckDB deletes in every row group but the first may be ignored for files of older writers.** duckdb-format/catalog/storage.rs:112-120 and 127-134, called from next-duckdb/file.rs:42-46. Shared with the current reader.
   The record's `start` is used as a row in the group when it is not 0. From memory of the DuckDB 0.10 to 1.3 sources, `RowVersionManager(start)` holds the table-absolute start of the row group and writes `start + vector_idx * 2048`. Then `base >= tuple_count`, the range clips to nothing, and deleted rows come back. Storage version 64 is accepted (header.rs:27), so such files open. NOT CONFIRMED: only DuckDB 1.5.2 files and 2.0 headers are on this machine, and in 2.0 the constructor has no start. The tests set STORAGE_VERSION 'v1.0.0' but use the new writer, so they cannot see it.
   Fix, right in either case: `base = vector_idx * 2048`, ignore `start`. Add a fixture from a 1.0 to 1.3 binary with deletes in group 1.

### Medium
3. **The encoding in the page header is not checked.** next-parquet/chunk.rs:299-340. Only the footer's list is (`has_known_encodings`), and `append_page` decodes all that is not dictionary as PLAIN.
   Input: a BYTE_STREAM_SPLIT page in a chunk whose footer lists only PLAIN. The payload has PLAIN's length, so values are garbage without an error. DELTA pages mostly fail the length check. The current reader looks at each page and falls back (vortex_page/stream.rs:153, 167).
   Fix: check `head.encoding` against the layout where `Page` is made (chunk.rs:202 and 286); error, or use `decode_whole`.
4. **A column chunk over 4 GiB cannot be read even with an offset index.** next-parquet/file.rs:103 calls `chunk.whole()?`, whose span is u32 (chunk.rs:168, footer.rs:37). Legal file, clear error.
   The current reader splits large ranges (`ParquetRangeSlicer`, chunk/leaf.rs:167).
   Fix: if the span does not fit and there is an index, `Plan::unopened` with the refinement. Without an index, several byte needs.
5. **DuckDB files with a WAL.** next-duckdb/table.rs:30 takes one object and cannot know. Input: committed rows or deletes not yet checkpointed. They are missing silently. No WAL check found in the current crates either.
   Fix: the host refuses or warns when `<file>.wal` is non-empty; say so on `open`.
6. **Dictionary weight leaves out most of it.** next-parquet/dictionary.rs:20-46: `values` and `lookup` are filled later through OnceLock, while `weight()` is the page buffer. Input: a large string dictionary used both ways; memory is about 2 to 3 times what the core counts.
   Fix: weigh an upper bound for both, or make them cells.
7. **Weight comes unchecked from the footer.** next-parquet/chunk.rs:273. Input: `total_uncompressed_size = i64::MAX`. The core adds it as `isize` (scandal-next/src/resolve.rs:191, 259), so two such chunks overflow the sum; one makes the memory limit look full. Also `PageBufferPool::acquire` takes up to 2 GiB from one page header (scandal-parquet/src/pages/decompress.rs, `decode_parsed_page`; current reader too).
   Fix: sum the page headers in `open_whole`, and reject a page larger than the chunk's stated uncompressed size.

### Low
8. Vortex zone maps below a dictionary: next-vortex/column.rs:48-51. `Zoned` under `Dict` codes attaches statistics of the codes as statistics of the values. If the column is u8 or u16 like its codes, rows are pruned wrongly; otherwise the scan fails in `Condition::prove`. The default Vortex writer never makes this layout; custom strategies can. Fix: skip the evidence when `self.dictionary.is_some()`.
9. DuckDB list lengths: storage.rs `data.reserve(seg_cnt)`, `column_pointers.reserve(n)` take a count from the file. A crafted file with valid checksums aborts the process instead of returning an error. Fix: do not reserve, or cap it by bytes left.
10. DuckDB zones do not check that segments cover the row group (next-duckdb/file.rs:93-97), while refine does (102). A short table with everything pruned is never noticed. Fix: the same check in both.
11. An INDEX_PAGE or unknown page type in a Parquet chunk is an error (chunk.rs:196). The current reader falls back to parquet-rs.
12. next-parquet/file.rs:50: `rows += n` can overflow with corrupt counts (panic in debug).

### Checked and fine
Unsound offset index or unreadable column index (the core keeps the coarse leaf, evidence is optional); equal `first_row_index`; null pages; empty row groups; zero-row pages in a whole chunk; no infinite loops found (page head is never empty, DuckDB chains have a hop limit); dictionary fallback in mixed chunks; dictionary located or not by the footer; codes out of range; v1 RLE and BIT_PACKED levels; v2 uncompressed; CRC checked when present; deprecated and unordered statistics unused; INT96, unsigned, decimals in INT32/INT64/FIXED; UTF-8 truncated bounds; DuckDB checksums on every block; `Empty` validity delegating to DICT_FSST; encrypted Parquet and DuckDB files fail with an error; file offsets over 4 GiB are u64.

Not covered by the Parquet differential test: INT96, page indexes that lie, damaged bytes, footers without encoding statistics. The Vortex and DuckDB tests were not checked for damage cases beyond a skim.

## Declarative?
Mostly yes: no I/O, futures, conditions or thresholds on pending work. Exceptions:
- **Tail size is a read policy inside the format.** next-parquet/footer.rs:45-55 (64 KiB, 512 KiB, 4 MiB by file size), next-vortex/file.rs:84 (64 KiB). The host cannot override it or pass a footer it has. Fix: a parameter or a suffix need whose size the core picks.
- **Hidden decode caches:** Dictionary (6 above) and `Page.data` (chunk.rs:66, 235). `part_data` (354-357) drops a page if one batch covers it, which assumes how the core cuts batches. If the core decodes such a page twice, it is decompressed twice, unseen by the ledger. Fix: decompress in `open`, or give the core pages as separate leaves once headers are known.
- **Plan memos are not in any weight:** next-parquet/file.rs:23,28, next-duckdb/file.rs:26, next-vortex/file.rs:28-29. Row-group zone tables and one plan per group and column live as long as the file's plan. Matters for wide files held across scans.
- **DuckDB metadata is a chain of dependent reads.** next-duckdb/table.rs:62-65, 151-154 ask for one missing block at a time and parse again from the start. The free list, read first, already names all metadata blocks (67), but the format uses that only for sharing. The current reader reads them in a wave (duckdb-format/discovery.rs:80). Fix: name the registered blocks as `likely`, or return them together in `More`.
- next-duckdb/column.rs:142 ignores the scan's allocator.

## Gaps against the current readers
- All: nested columns (struct, list, map), aggregates from metadata, sorted-key probes, reuse of metadata a host already has.
- Parquet: decimals in BYTE_ARRAY and Float16 (both are routed to `ShreddedPack` today, for which I found no test, and fail in `supports_flat_column` here), Bloom filters, page-by-page reads for DELTA, BYTE_STREAM_SPLIT and boolean RLE (here the whole chunk, chunk.rs:191, although an offset index exists).
- Vortex: list, list view, indexed, plugin layouts, statistics of legacy `vortex.stats` (the current reader drops those too).
- DuckDB: metadata reads in a wave.
