**I would fix the remaining reader-owned panics, unchecked allocations and validity coverage before merging.** The branch closes several real holes, but the conclusion in `corrupt.md` that the remaining problems are all in libraries is too strong.

I reviewed `ngates/sn-corrupt` against merge base `24fe32616376f5f808e471bacab243841903bdda`. This was a read-only review, including the pinned dependency sources. I ran no builds or tests. The inputs below are derived from code inspection, not reproduced failures.

## Findings

Paths are relative to `crates/`. **Both** means the shipped engine is affected too.

1. **High · Both — DuckDB still allocates from an unchecked metadata count.**  
   `scandal-duckdb-format/src/catalog/directory.rs:285–294,313–320`  
   A reservoir sample containing a serialized `DataChunk` with a type count of `2^62` reaches `Vec::with_capacity(col_cnt)` before reading a single type. This can panic with capacity overflow. Repeated `CONSTANT_VECTOR` tags also cause unbounded recursion while skipping one vector. The small-file mutations cannot construct a deeply nested sample from scratch.  
   **Fix:** Use `Vec::new()` here too. Consume constant-vector wrappers iteratively or reject a second wrapper.

2. **High · Both — DuckDB validity coverage is checked too late.**  
   `scandal-duckdb-format/src/codec/validity.rs:138–175`, `catalog/storage.rs:203–220`, `scandal-next-duckdb/src/file.rs:51–62`  
   Take the new 40-of-100-row regression case and mark the validity segment all-valid or all-null. Either shortcut returns before the new check. Selecting only rows 80–99 also returns `AllValid` because no segment overlaps. This can silently change values. Statistics can consume the same incomplete coverage before decoding.  
   **Fix:** Check the cumulative data and nonempty validity lengths once when parsing column segments, against the row-group count. Preserve legitimately absent validity. Remove the redundant data-length sum from next's refinement.

3. **High · Both — DuckDB codec allocations still trust file fields.**  
   `scandal-duckdb-format/src/codec/string/dict_fsst.rs:34–55,83,165–167`, `codec/validity.rs:277–285`  
   A mode-0 DictFsst header with `dict_count = u32::MAX` and zero length and index widths passes the space calculation, then requests 16 GiB for lengths. An overflow string can declare 4 GiB before its chain is checked. A Roaring segment allocates its container types before checking that the packed types exist.  
   **Fix:** Bound dictionary cardinality by the segment's representable entries, grow overflow output from verified blocks, and move the Roaring allocation after its input-size check.

4. **High · Both — Parquet allocates the declared decompressed page size.**  
   `scandal-parquet/src/pages/decompress.rs:1499–1505,1694`, `pages/buffer_pool.rs:73–75`, `pages/snappy.rs:55–60`, `scandal-next-parquet/src/chunk.rs:259–260`  
   A small compressed Snappy page declaring `uncompressed_page_size = i32::MAX` reserves almost 2 GiB before checking Snappy's own length. The new oversized-chunk test changes a different field. Next imports this decoder directly.  
   **Fix:** Validate codec-specific size information before acquiring the buffer. For codecs without such information, grow decompression output under a resource limit. A pool retention limit does not bound the initial allocation.

5. **High · Both — Row-count arithmetic can panic or wrap before the core sees a plan.**  
   `scandal-next-parquet/src/file.rs:31–35`, `scandal-parquet/src/format/mod.rs:209–211`, `scandal-next-duckdb/src/file.rs:16–18,59`, `scandal-duckdb-format/src/format/mod.rs:115–116`, `probe/mod.rs:32–39`  
   Three Parquet groups with counts `i64::MAX, i64::MAX, 2` sum to zero modulo `2^64`. DuckDB needs only two groups with counts `u64::MAX, 1`. Debug builds panic and release builds can describe an empty table. The Parquet case requires coordinated edits beyond the harness's ordinary integer mutations.  
   **Fix:** Use checked accumulation while constructing row ends and totals. Reject overflow before publishing metadata. The shipped Parquet builder already demonstrates the check at `scandal-parquet/src/builder.rs:393–398`.

6. **High · Next — Vortex can still request bytes outside the file.**  
   `scandal-next-vortex/src/file.rs:34–43,67–84`  
   In a 128 KiB file with a 64 KiB retained suffix, a segment starting at 60 KiB with length 80 KiB goes straight to `Away`. Only segments starting inside the suffix get an end check. A resident segment at `u64::MAX` with nonzero length can also overflow the addition at line 39. The pinned footer deserializer does not perform the separate file-size validation used by Vortex's normal opener.  
   **Fix:** Validate each segment's checked end against file length once, as the shipped reader already does at `scandal-vortex/src/builder/footer.rs:71–83`. Keep overlapping and empty segments legal.

7. **High · Next — Lance checks the wrong boundary and trusts fixed-page row counts.**  
   `scandal-next-lance/src/file.rs:81,96–99,116–117,136`, `page.rs:60–63`, `full_zip.rs:130–146`  
   A page pointing into a column metadata message passes because `end` is the start of the offset table. The trailer's actual metadata start was discarded. Separately, a fixed eight-byte page with eight bytes of data and `2^40` declared rows can request roughly 4 GiB of row ends before checking its first child.  
   **Fix:** Retain the first trailer word and use one bounded-range helper for descriptors and pages. Check `rows <= data.len / stride` before collecting runs, and check `rows + 1` for variable-width indexes. The shipped reader already distinguishes these boundaries at `scandal-lance-file/src/metadata.rs:129–145,220–222` and `io.rs:111–117`.

8. **High · Shipped — DuckDB's new physical block bounds are confined to next.**  
   `scandal-next-duckdb/src/table.rs:46–48`, `blocks.rs:92–95`; shipped `scandal-duckdb-format/src/discovery.rs:129–137`, `metadata.rs:189–195`, `plan/leaf.rs:136–143`  
   A checksum-correct six-block database naming block 1000 can still produce a shipped metadata or data read target. `valid_hint` at `deser/mod.rs:175–179` protects speculative alternatives only. Conversely, a forged block count weakens the shared chain limit unless the header is checked against the physical extent.  
   **Fix:** Put checked block addressing on `DatabaseHeader`, with a separate checked end-of-database calculation. Validate against the known extent at discovery and reuse the address check everywhere. This also removes the temporary store and header clone in next's `span`.

9. **Medium · Shipped — Parquet page-index bounds depend on retaining a footer suffix.**  
   `scandal-parquet/src/page_index/read.rs:155–178`, `format/page_indexes/refinement.rs:174–184`, `metadata.rs:549–563`  
   With no retained suffix, a 1 MiB file whose offset or column index starts at 2 MiB gets a synthetic tail at `u64::MAX`. Its range passes `missing_range` and becomes a read target despite the supplied extent. With a real suffix, `scandal/src/format/fetch/tail.rs:39–44` already catches it.  
   **Fix:** Use the known extent as the empty tail's start. Apply the same bound before announcing optional neighboring ranges. No second chunk-bounds implementation is needed.

10. **Medium · Shipped — Lance's integer-width protection is next-only.**  
    `scandal-next-lance/src/values.rs:48–63`, `mini_block.rs:168,180`; shipped `scandal-lance-file/src/metadata.rs:387–394`, `lib.rs:440–463`  
    A nonempty miniblock with inline-bitpacked definition levels declaring a 72-bit uncompressed word reaches the shipped Lance decoder without next's check. Pinned `lance-encoding-14.0.3/src/compression.rs:1339–1341` constructs that block decoder unchecked, and `encodings/physical/bitpacking.rs:409–414` panics.  
    **Fix:** Validate block encodings once in the shared column-metadata path, including dictionary and definition-level encodings, until Lance validates them itself.

## What I found sound

- **No demonstrated new rejection of a valid file.** DuckDB's `end <= len` permits trailing bytes and an appended tail beyond the active checkpoint. The existing default for old headers with zero block size remains intact (`scandal-duckdb-format/src/header.rs:115–118`). A length sampled before a newer checkpoint is published can cause an error, but those observations describe different snapshots. I would retain that error.
- **Empty and unusual layouts.** Empty DuckDB and Parquet groups remain skipped. The new range checks permit zero-length ranges at the boundary, unaligned ranges and shared physical blocks. I found no new ordering, uniqueness or alignment restriction. I could not establish compatibility with every historical writer by inspection alone.
- **The core knows less than the readers.** `scandal-next/src/plan.rs:21–25` contains an object ID, offset and length, without the object's extent. Keep EOF and format-region checks in readers. The core can enforce representable span ends before coalescing (`reads.rs:387–388,443`) and exact returned lengths, including resident loans (`resolve.rs:193–196,463–465`). It already checks completed reads at `reads.rs:279–283`.
- **Hot-path cost looks modest by inspection.** The new range comparisons and final bitmap-length comparison are constant-time. The avoidable work is at open and planning time. Lance converts and validates the schema twice (`scandal-next-lance/src/file.rs:140–141`, `scandal-lance-file/src/bridge.rs:70–86`). Derive the dtype from the Arrow schema already produced. DuckDB's block-address helper can avoid allocating a temporary metadata store. I have no timing measurements.
- **The harness is useful evidence, with a defined limit.** Process isolation, repaired DuckDB checksums, and separate out-of-file reporting are good choices. It accepts any successful rows, and its damage generator makes at most two mutations (`scandal-next-parquet/tests/common/corrupt.rs:174–207,242–250`). The reported runs establish coverage of those cases, not general corruption safety.