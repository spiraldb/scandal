# Plans

A file reader behind `next_batch` hides byte ranges and optional metadata inside an opaque pull. The query engine can neither merge reads across columns nor weigh an index against reading the data directly, because those choices are buried inside the reader. In ScanDAL, a format implements [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) to describe a file as an immutable tree, a *plan*, without performing I/O or seeing the query. The tree names rows, columns, byte spans, facts about the data and synchronous decoders, so the engine sees what to read next as the tree expands.

## Encodings and masks as tree nodes

If a format hides dictionary encoding inside a page decoder, the engine cannot fetch or test the dictionary on its own. We instead split a dictionary column into two subplans: its values and its integer codes. On the `orders` table filtered by `status = 'refunded'`, ScanDAL can test the predicate once per dictionary entry. Filtering then tests integer codes and output can stay dictionary-encoded ([decoding](decoding.md)). If the dictionary covers the whole row group and is available before we request the codes, a miss can rule out the group without reading a code page.

Null flags follow the same idea. Where Vortex and Lance store null flags apart from values, they wrap a non-nullable column in a validity node whose boolean child is a subplan of its own. A `COUNT(a)` aggregate or an `IS NULL` filter then needs only the flags and leaves the values untouched, for scalars and structs alike.

Deletes are exposed in the same way. A deletion node pairs a row plan with a lazy boolean mask that can carry its own statistics, so the same pruning applies before the mask is read. When a manifest reports zero deletes, a scan uses that statistic to settle the check as `in` without opening the mask ([the evidence lattice](evidence.md)).

Parquet row groups expose fields through lazy callbacks, so unused columns like `note` never build nodes. Below is one 1,000,000-row Parquet row group of `orders` beneath a delete mask, with dashed edges for optional finer layouts and unvisited fields.

```mermaid
flowchart TD
    D["Deletes"] --> DM["deleted mask"]
    D --> RG["orders row group"]
    RG --> DAY["day: packed chunk"]
    DAY -. "refine" .-> DAYP["50 data pages"]
    RG --> ST["status: dictionary"]
    ST --> STV["values (cell)"]
    ST --> STC["codes"]
    RG --> CA["customer, amount"]
    RG -. "unvisited" .-> NOTE["note"]
```

## Unread structure

A plan tree can be built before all its metadata has been read. Any deferred parse, such as a footer or an offset index, is a *cell*: a stateless recipe naming the byte spans or other cells it needs, paired with a pure function that turns them into a value. If a footer extends beyond the initial tail read, the function asks for the missing bytes instead of performing I/O itself ([I/O scheduling](io.md)). Clones of a cell share one identity within a scan, so an offset index needed by both page statistics and page layout is read and parsed once.

Leaving structure unread is ordinary in the tree. An unopened node gives a schema, a row bound and the cell that will expand it. A packed node wraps a contiguous chunk of self-describing bytes whose page headers are parsed only if rows survive into it. A coarse column can also carry an optional *refinement*, a cell that reveals a finer layout, which [the cost model](cost.md) may take or decline.

Because the tree exposes both the coarse chunk and its finer layout, one plan produces different read patterns as the query and the storage change. Consider a 600,000-row `Int64` Parquet column written in 50,000-row pages, with its offset index attached as a refinement. Table 1 shows the reads issued after the footer is loaded, with one reader and an initial throughput of 3 GB/s.

| Selection | Latency | Refinement | Reads issued |
| --- | ---: | --- | --- |
| All 600,000 rows | 0.1 ms | declined | 1 (whole chunk) |
| 2 rows (2nd and last pages) | 0.1 ms | taken | 3 (offset index, 2 pages) |
| 1 row | 30 ms | declined | 1 (whole chunk) |

*Table 1. Three read patterns from one plan for a 600,000-row Parquet column in 50,000-row pages.*

When every row is needed, reading the chunk whole takes one request and skips the index. Selecting two rows on a fast link buys the offset index instead, leaving intervening pages unread and unconstructed; on a warm repeat against a shared value cache ([memory and caching](memory.md)), the index is reused and only the needed pages are fetched. At 30 ms latency, an extra round trip costs more than transferring the whole chunk, so a single-row lookup declines the refinement. The format reader makes none of these choices; it only exposes both layouts.

## Row addresses with holes

Without row counts, assigning dense row numbers across thousands of files would force planning to open every footer. In a directory we instead give each file a fixed slot of `2^40` addresses in a 64-bit space, so a file has a place before it is opened. A lazy listing takes the schema from the first file and estimates cardinality from the first and last files, leaving the rest unopened. When a file later opens with 1,000,000 rows, the first 1,000,000 addresses in its slot hold records and the rest are holes.

Deletes work the same way, masking rows without renumbering what remains. Because addresses never shift, partition values and catalog statistics attach to a file's slot before its footer opens, and file statistics still describe the physical rows beneath deletes. Separate delete masks compose by set union in one coordinate space, and a saved row position maps straight back to its file and offset ([row positions and Gather](positions.md)). Because an address range bounds live rows only from above, plans track *density* separately so counts can combine dense subtrees, manifest counts and delete statistics.

## Schema evolution as a tree rewrite

Tables outlive their initial schema, so files in one snapshot often disagree on column names and types ([table formats](../extend/table-format.md)). Rather than reshaping batches after decoding, we rewrite each file's plan tree into the target schema as the file opens. Target fields with an ID match strictly by ID and fields without one match by storage name. A reused name never overrides identity, so dropping field 1 and reusing its name for field 2 resolves field 2 as missing on older files. A missing column becomes a constant subplan yielding its default value or, for a nullable column without a default, `NULL`. Its statistics can settle filters without reading column data. A missing required column without a default fails binding.

Safe widenings, such as wider numeric types or added nullability, rewrite the tree rather than casting finished batches. Readers that accept a target type decode scalar columns directly into the wider type, while others wrap the decoder to cast each run. Widening a dictionary column transforms its values cell once and leaves the code pages untouched. File binding defers errors on incompatible columns until use, so queries that ignore them still succeed.

Attached facts move with the rewrite so pruning survives schema change. Statistics remap to physical columns, and sort keys re-index or drop when their leading column vanishes. Numeric widenings cast `min` and `max` bounds and clear stored `sum` values, whose accumulator type can change. Membership filters such as Parquet Bloom filters narrow each query literal to the physical type and probe only when casting back is lossless.

## Limitations

Sharing a cell within a scan depends on which ancestor holds it: declared too low in the tree, another branch may read it again; declared too high, its memory stays resident longer than needed. Byte spans use a 32-bit length, so a single read can cover at most 4 GiB minus one byte. A Parquet chunk whose data pages exceed that limit needs an offset index and a page decoder. Rewriting a plan for schema evolution drops sidecar indexes bound to a snapshot, because their predicates reference the physical schema.

---

Source: [`plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), [`plan/schema_evolution.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs), [`plan/project.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/project.rs), [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/file.rs).
