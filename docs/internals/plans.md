# Plans

A file reader behind a pull interface such as `next_batch` hides byte ranges and optional metadata inside an opaque call. The query engine can neither merge reads across columns nor weigh an index against reading the data directly, because those choices sit inside the reader. In ScanDAL, a library embedded in a query engine or other *host*, each format implements [`FileFormat`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/format.rs) to describe a file as an immutable tree, a *plan*, without doing I/O or seeing the query. The tree names rows, columns, byte ranges, facts about stored values (statistics, dictionaries, Bloom filters) and synchronous decoders, so ScanDAL sees what to read next as the tree expands.

## Encodings and masks as tree nodes

If a format hides dictionary encoding inside the decoder for a *page* (Parquet's term for the smallest independently decoded piece of a column; other formats use their own), ScanDAL cannot fetch or test the dictionary separately. We instead split a dictionary column into two subplans: its values and its integer codes. Consider a Parquet table `orders` with `day`, dictionary-encoded `status`, `customer`, `amount` and a wide `note`, filtered by `status = 'refunded'`. ScanDAL tests the condition once per dictionary entry, filters on integer codes, and can leave output dictionary-encoded ([decoding](decoding.md)). If the dictionary covers the whole row group and is available before we request the codes, a miss can rule out the group without reading a code page.

Null flags follow the same idea. Formats such as Vortex and Lance that store null flags apart from values wrap a non-nullable column in a validity node whose boolean child holds the flags as a subplan of its own. A `COUNT(a)` aggregate or an `IS NULL` filter then needs only the flags and leaves the values untouched, for scalars and structs alike.

Deletes are exposed in the same way. A deletion node pairs a file or table plan with a lazy boolean delete mask that can carry its own statistics, so the same pruning applies before the mask is read. When a table manifest reports zero deletes, a scan uses that statistic to mark the check as passing (`in` in [the evidence lattice](evidence.md)) without opening the mask.

Parquet row groups expose fields on demand through callbacks, so unused columns like `note` never build nodes. Below is one 1,000,000-row Parquet row group of `orders` beneath a delete mask, with dashed edges for optional finer layouts and unvisited fields.

```mermaid
flowchart TD
    D["Deletes"] --> DM["deleted mask"]
    D --> RG["orders row group"]
    RG --> DAY["day: column chunk"]
    DAY -. "refine" .-> DAYP["50 data pages"]
    RG --> ST["status: dictionary"]
    ST --> STV["values (deferred read)"]
    ST --> STC["codes"]
    RG --> CA["customer, amount"]
    RG -. "unvisited" .-> NOTE["note"]
```

## Unread structure

A plan tree can be built before all its metadata has been read. Any deferred parse, such as a footer or an offset index, is a *cell*: a stateless recipe naming the byte ranges or other cells it needs, paired with a pure function that turns them into a value. If a footer extends beyond the initial read at the end of the file, the function asks for the missing bytes instead of performing I/O itself ([I/O scheduling](io.md)). Copies of a cell share one identity within a scan, so an offset index needed by both page statistics and page layout is read and parsed once.

Leaving structure unread is ordinary in the tree. An unopened node gives a schema, an upper bound on its row count and the cell that will expand it. A whole column chunk can sit in a single node whose internal page headers are parsed only if rows survive into it. A coarse column can also carry an optional *refinement*, a cell that reveals a finer layout, which ScanDAL's [cost model](cost.md) may take or decline.

Because the tree exposes both the coarse chunk and its finer layout, one plan produces different read patterns as the query and the storage change. Consider a 600,000-row `Int64` Parquet column written in 50,000-row pages, with its offset index attached as a refinement. Table 1 shows the reads issued after the footer is loaded, with at most one read in flight at a time and an initial throughput of 3 GB/s.

| Selection | Latency | Refinement | Reads issued |
| --- | ---: | --- | --- |
| All 600,000 rows | 0.1 ms | declined | 1 (whole chunk) |
| 2 rows (2nd and last pages) | 0.1 ms | taken | 3 (offset index, 2 pages) |
| 1 row | 30 ms | declined | 1 (whole chunk) |

*Table 1. Three read patterns from one plan for a 600,000-row Parquet column in 50,000-row pages.*

When every row is needed, reading the chunk whole takes one request and skips the index. Selecting two rows at 0.1 ms latency buys the offset index instead, leaving intervening pages unread; on a repeat scan with a shared cache ([memory and caching](memory.md)), the parsed index is reused and only the needed pages are fetched. At 30 ms latency, an extra round trip costs more than transferring the whole chunk, so a single-row lookup declines the refinement. The format reader makes none of these choices; it only exposes both layouts.

## Row addresses with holes

Without row counts, assigning contiguous row numbers across thousands of files would force planning to open every footer. For a multi-file table we instead give each file a fixed slot of `2^40` row numbers in a 64-bit address space, so every file has a place before it is opened. When listing files, ScanDAL takes the schema from the first file and estimates the total row count from the first and last files, leaving the rest unopened. When a file later opens with 1,000,000 rows, the first 1,000,000 addresses in its slot hold records and the rest are holes.

Deletes work the same way, masking rows without renumbering what remains. Because addresses never shift, partition values and catalog statistics attach to a file's slot before its footer opens, and file statistics still describe the physical rows beneath deletes. Separate delete masks compose by set union in one address space, and a saved row position maps straight back to its file and offset ([row positions and Gather](positions.md)). Because an address range bounds live rows only from above, each plan node also records whether its addresses have no holes, so counts can combine hole-free subtrees, manifest counts and delete statistics.

## Schema evolution as a tree rewrite

Tables outlive their initial schema, so files in one snapshot often disagree on column names and types ([table formats](../extend/table-format.md)). Rather than reshaping output *batches* (chunks of rows handed to the host) after decoding, we rewrite each file's plan tree into the target schema as it opens. Target fields with a field ID (as in Iceberg or Parquet) match strictly by ID, and others match by storage name. A reused name never overrides identity, so dropping field 1 and reusing its name for field 2 resolves field 2 as missing on older files. A missing column becomes a constant subplan yielding its default or, if nullable without one, `NULL`. Its statistics can decide filters without reading column data. A missing required column without a default fails schema matching.

Safe widenings, such as wider numeric types or added nullability, rewrite the tree rather than casting finished batches. Readers that accept a target type decode scalar columns straight into it, while others wrap the decoder to cast each decoded page. Widening a dictionary column transforms its values cell once and leaves the code pages untouched. Errors on incompatible columns are deferred until use, so queries that ignore them still succeed.

Attached facts move with the rewrite so pruning survives schema change. Statistics remap to the file's physical columns, and sort order metadata updates its column positions or drops when its leading column is missing. Numeric widenings cast `min` and `max` bounds and clear stored `sum` values, whose accumulator type can change. Membership filters such as Parquet Bloom filters narrow each query literal to the physical type and probe only when casting back is lossless.

## Limitations

Sharing a cell within a scan depends on which ancestor holds it: declared too low in the tree, another branch may read it again; declared too high, its memory stays in use longer than needed. Byte ranges use a 32-bit length, so a single read can cover at most 4 GiB minus one byte. A Parquet chunk whose data pages exceed that limit needs an offset index and a page decoder. Rewriting a plan for schema evolution drops external sidecar indexes tied to a snapshot, because their conditions reference the physical schema.

---

Source: [`plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), [`plan/schema_evolution.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs), [`plan/project.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/project.rs), [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/file.rs).
