# Correctness review of the format readers

I only read code: no edits, builds, tests or commits. I also downloaded public source files from Arrow, DuckDB, parquet-java and Iceberg into the session scratchpad. "Verified" means read in the reader and in the writer or specification. "Inferred" is marked.

The reader paths are in `/mnt/nvme/scandal-next/crates` unless noted. There is no `scandal-next-directory` crate in that checkout or in the worktrees. I read `Directory` in `scandal-next/src/plan.rs` instead.

## Findings

### 1. High, wrong rows: old Arrow C++ decimal statistics are trusted
- **Where:** `scandal-next-parquet/src/stats.rs:62-66,125-131`, through `scandal-parquet/src/stats/mod.rs:54-87`. Any `TYPE_DEFINED_ORDER` counts as sound, and nothing reads `created_by`.
- **Writer:** Arrow C++ 0.15.1, 2.0.0 and 3.0.0 (pyarrow too). They compare every byte of a FIXED_LEN_BYTE_ARRAY decimal as signed, yet write `min_value`/`max_value` with a type-defined order (PARQUET-1655). 4.0.0 fixed this.
- **Example:** a `decimal(9,2)` group with 0.01, 1.28 and 2.56 stores min 1.28 and max 2.56. `d = 0.01` then drops the group.
- **Test misses it:** it only uses the current parquet-rs writer.
- **Fix:** ignore these bounds when `created_by` starts with `parquet-cpp version`. The fixed writers say `parquet-cpp-arrow`. Keep the null counts.
- **Shipping engine:** same defect, same function.
- **Status:** verified on both sides, not reproduced.

### 2. High, valid files fail: a view, index, macro, DEFAULT or CHECK makes every DuckDB table unreadable
- **Where:** `scandal-duckdb-format/src/catalog/entry.rs:103-105` (entry types other than 1, 2, 6 and 8), `:203-209` (DEFAULT or generated columns) and `:422-426` (other constraints). `catalog/mod.rs` stops at the first error.
- **File:** `CREATE TABLE t(...); CREATE VIEW v AS SELECT ...; CHECKPOINT`. Reading `t` fails. So does a `DEFAULT 0` in an unrelated table.
- **Already stated:** `BOARD.md` covers unknown types only, not these.
- **Test misses it:** it only creates plain tables.
- **Fix:** views, indexes and expressions need a skipping parser. As a first step, keep the tables parsed before the unknown entry and fail only if the requested one is missing.
- **Shipping engine:** same parser.
- **Status:** verified.

### 3. Medium, valid tables fail: a deletion vector whose data file is gone stops the Iceberg scan
- **Where:** `/mnt/nvme/sn/iceberg/crates/scandal-iceberg/src/metadata/resolve.rs:349-350`.
- **Writer:** Iceberg Java 1.8.1 and 1.9.2. Their `MergingSnapshotProducer` only drops delete files older than the minimum sequence number. `removeDanglingDeletesFor` first appears in 1.10.0. Removing a whole data file by overwrite or DELETE can therefore leave its vector listed. The specification makes writers remove it, but real tables have it.
- **Test misses it:** the generated tables always keep the data file.
- **Fix:** ignore vectors that have no live target, as is already done for position files.
- **Shipping engine:** same resolver.
- **Status:** the reader and the missing cleanup are verified. That an overwrite leaves the vector is inferred.

### 4. Medium, valid tables fail: v1 manifests in upgraded Iceberg tables
- **Where:** `metadata/manifest.rs:49` in the same crate. `data_file.content` is mandatory. Also `resolve.rs:246-255`: an EXISTING entry without a sequence number is an error.
- **File:** a table created as v1 and upgraded to v2 and then v3, with its first manifests never rewritten. The specification says both values default to 0.
- **Test misses it:** its Avro schemas always have the field.
- **Fix:** `#[serde(default)]` on `content`, and sequence number 0 when the manifest has no such columns. `content` in the manifest list (`:16`) needs the same for old snapshots.
- **Shipping engine:** same parser.
- **Status:** verified by reading the parser and the specification.

### 5. Medium, valid tables fail: identity partitions on decimal, uuid or fixed columns
- **Where:** `lowering/partition.rs:145-181` in the same crate. `partition_scalar` has no case for these types and returns an error. The new reader applies partitions to all files while planning (`scandal-next-iceberg/src/lib.rs:50`), so the whole table fails, even if the column is stored in every file.
- **File:** a table with `PARTITIONED BY (price)` where `price` is `decimal(9,2)`.
- **Test misses it:** the partition column is always an int.
- **Fix:** decode decimal (big-endian two's complement), uuid and fixed. Alternatively, skip the constant and fail only if a file lacks the column.
- **Shipping engine:** same function, called per file.
- **Status:** verified.

### 6. Medium, valid tables fail: a Lance column made nullable later
- **Where:** `/mnt/nvme/sn/lancetable/crates/scandal-next-lance-table/src/lib.rs:134-135`. The plan has the manifest's type but is refined to the file's. `scandal-next/src/evidence.rs:150` requires them to be equal, nullability included.
- **Writer:** `alter_columns` with `set_nullable(true)`. Lance 14.0.3 only changes the manifest (`schema_evolution.rs:910`, `Operation::Project`), so old files keep the required field. Reading that column fails with "refinement changed the type". `set_nullable(false)` fails the same way.
- **Test misses it:** it drops, renames and adds columns, but never changes nullability.
- **Fix:** give `open_columns` the table's type and decode pages with it. Require that levels hold no null if the table says required.
- **Shipping engine:** not affected, it decodes with the manifest's fields.
- **Status:** verified.

### 7. Medium, valid files fail: one unsupported column refuses a whole Lance file
- **Where:** `scandal-next-lance/src/file.rs:138`, and the same call in the new table reader's `Table::new`. `schema_dtype` converts the entire schema.
- **File:** any Lance file with a `FixedSizeBinary(16)` id (UUID) or an interval column next to ordinary ones. This Vortex revision returns "Arrow data type not supported" (`vortex-arrow/src/dtype.rs:178`).
- **Inconsistent with nested fields:** those deliberately fail only when read.
- **Test misses it:** it filters out `FixedSizeBinary` with the comment "Vortex has no array for the type".
- **Fix:** map `FixedSizeBinary` to `Binary`, as the Parquet reader does, or put a placeholder type on fields that fail when read.
- **Shipping engine:** same function, in both the file and the table crate.
- **Status:** verified.

### 8. Low to medium, valid column refused: Arrow `date64` from pyarrow
- **Where:** `scandal-next-parquet/src/chunk.rs:80-85`.
- **Writer:** Arrow C++ stores `date64` as INT32 DATE and records the Arrow type in `ARROW:schema`. parquet-rs restores `Date64`, whose storage is i64, and `supports_flat_column` refuses i64 over INT32.
- **Test misses it:** the type list has only `Date32`, and parquet-rs itself writes `Date64` as INT64.
- **Fix:** widen from days to milliseconds in the codec, or drop this hint in the schema map.
- **Shipping engine:** routes such columns to its `ShreddedPack` fallback instead of refusing. That the fallback decodes them correctly is inferred.
- **Status:** refusal verified.

### 9. Low, valid old files fail: compressed sizes from parquet-mr 1.2.8 and earlier
- **Where:** `scandal-parquet/src/pages/decompress.rs:36-89`, used by `chunk.rs:86`.
- **Writer:** those versions leave the dictionary page header out of `total_compressed_size` (PARQUET-816, IMPALA-694). Arrow C++ pads the range for them. Here the last page is cut, which gives "malformed Parquet page".
- **Test misses it:** it has only the current writer.
- **Fix:** for `parquet-mr` before 1.2.9, extend the range by up to 100 bytes within the file.
- **Shipping engine:** same function.
- **Status:** the missing padding is verified. The writer bug is taken from Arrow's source comment.

### 10. Low: `dictionary_page_offset = 0` is taken as an offset
- **Where:** `decompress.rs:59-70` and `chunk.rs:102-106`. The chunk then starts at byte 0, and the bytes from the file magic on are parsed as a dictionary.
- **Reference:** Arrow C++ uses the offset only if it is greater than 0.
- **Writer:** inferred from that guard. I found no named writer, and parquet-java 1.8 to 1.12 does not appear to do this.
- **Fix:** treat offsets below 4 as absent.
- **Shipping engine:** same function.
- **Status:** reader behaviour verified.

### 11. Low, unnecessary reads: Parquet null counts and struct statistics go unused
- **All-null chunks and pages:** they are read and decoded even though `null_count` or `null_pages` shows there is nothing in them. This matters for wide, sparse schemas (`scandal-next-parquet/src/file.rs:58-85`).
- **Fields in structs:** in the nested worktree, `root_field` gives no zones for paths below the root. `s.a > 5` therefore reads every group, although the footer has bounds for the leaf. A code comment says so, but `pqnested.md` does not.
- **Test misses it:** it compares rows, not reads.
- **Fix:** use a null constant leaf when the count equals the rows. Return zones for leaves that are only below structs. The core already handles nullable ancestors.
- **Shipping engine:** not checked.
- **Status:** verified.

## Checked and found sound

**Parquet, flat**
- Levels: V1 RLE and BIT_PACKED, V2 uncompressed pages and null counts, empty pages.
- Dictionaries: codes are bounds-checked, plain fallback in the middle of a chunk works, and "all dictionary" detection is conservative.
- Statistics:
  - Deprecated or unordered ones are ignored for strings, unsigned and INT96.
  - NaN on either side drops both bounds.
  - Missing null counts stay unknown.
- A page index missing for one column affects only that column. Unsound offset indexes fall back to the whole chunk.
- Empty row groups are skipped. Float16 and odd FLBA types are refused, not misread.

**Parquet, nested**
- Row counts are checked per window, page cuts are intersected, and struct validity comes from the same decoded batch.
- I read only the start of `shredded_pack/page_io.rs`.

**Vortex**
- No new defect.
- Codes below a dictionary give no zones, zone table lengths are checked, and a missing NaN count stays unknown.

**DuckDB**
- I compared the null flags of 1.2.2, 1.3.2, 1.4.0 and 1.5.2. Only DICT_FSST delegates its nulls, and the EMPTY validity segment still records both flags, so null evidence holds.
- Also sound:
  - delete vectors and constant vectors;
  - validity segments with other cuts;
  - truncated string bounds, NaN, and roaring;
  - overflow strings.
- Zstd strings are refused, as documented.
- Not settled: HUGEINT is typed as `Decimal(38,0)` although values can need 39 digits.

**Lance files** (against `lance-encoding` 14.0.3)
- Chunk words of both widths, the row count of the last chunk, level counts and the position of the dictionary buffer.
- Raw and compressed levels in constant pages, inline and stored constants, one-byte booleans.
- Full-zip nulls without a length, and the row index.
- Constant pages with nulls claim only their value.

**Lance tables**
- Arrow and Roaring deletes are bounded by the fragment and checked against the count, which may be absent.
- Dropped fields, multi-file fragments and missing nullable columns are handled. Feature flags are checked.

**Iceberg**
- Embedded IDs win over partition values, then name mapping, then `initial-default`. The default is used only when the column is absent.
- `write-default` is not used, and equality deletes are refused.
- Position deletes follow sequence number, spec and partition.
- Bounds are never treated as exact, and 4-byte bounds are widened correctly. Spatial bounds are ignored.
- Deleted rows do not make counts unsound.

**Directory**
- Addresses, the file limit and the stride for null counts are consistent. Every file must have exactly the table's type.
