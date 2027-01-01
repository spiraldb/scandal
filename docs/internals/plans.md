# Plans

Most file readers hide I/O behind a pull interface such as `next_batch`. The engine cannot merge reads across columns, weigh an index against a direct read, or schedule files together.

In ScanDAL, a format returns a plan rather than batches ([Add a file format](../extend/file-format.md)). The tree names byte ranges, [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter."), and synchronous decoders without doing I/O. A tree can be inspected and expanded piece by piece, so the choice of what to read moves to ScanDAL, which knows the query and the storage.

## Separate nodes for separate reads

We split a dictionary column into two subplans: entries and integer codes. Hiding the dictionary inside a page decoder would force the scan to fetch the codes first. With two subplans, ScanDAL can test the entries first, filter on codes, and keep results dictionary-encoded ([Staying encoded](encoded.md)). If no entry in a row-group dictionary matches, the code pages need no decoding and often no read.

Where a Vortex or Lance layout stores null flags apart from the values, we use the same split. The nullable column wraps non-nullable values with a boolean subplan for the flags, so `COUNT` and `IS NULL` read only the flags, for scalars and structs alike.

A deletion node pairs a file or table plan with a boolean delete mask that carries its own statistics. When a manifest reports zero deletes, that statistic settles the check without opening the mask ([The evidence lattice](evidence.md)).

## Unread structure and refinements

A plan exists before footers and page indexes are read. Parsing them up front would spend round trips and memory on unused metadata. Instead, the plan wraps any structure that can wait in a [cell](../reference/glossary.md#cell "A part of a plan that may still have to be read. Until then it holds the bytes it needs and the function that turns them into a value."), a placeholder for a value that ScanDAL resolves only when the query needs it.

A cell names the byte ranges or other cells it needs and gives a pure parser to build the value. ScanDAL stores the resolved result in the scan under the cell's identity. Copies of a cell share that identity, so an index used for both statistics and layout is read and parsed once. When the initial read falls short, as with a large Parquet footer, the parser asks for the missing range ([I/O scheduling](io.md)).

An unopened node gives a schema, a row-count upper bound, and the cell that expands it, so the tree is usable before the file opens.

A coarse node, such as a Parquet column chunk, can attach a finer layout as an optional [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index."). The format never chooses; ScanDAL's [cost model](cost.md) decides from the query and measured storage speed.

Table 1 shows the reads one plan produces for a 600,000-row 64-bit integer Parquet column in 50,000-row pages, at 3 GB/s throughput with one read in flight.

| Selection | Latency | Refinement | Reads issued |
| --- | ---: | --- | --- |
| All 600,000 rows | 0.1 ms | declined | 1 (whole chunk) |
| 2 rows (2nd and last pages) | 0.1 ms | taken | 3 (offset index, 2 pages) |
| 1 row | 30 ms | declined | 1 (whole chunk) |

*Table 1. Reads after the footer loads for one refinable Parquet column.*

Selecting two rows at 0.1 ms latency buys the index to skip the other ten pages. On repeat scans, a shared [metadata cache](caching.md) reuses the parsed index. At 30 ms latency, an extra round trip costs more than the whole chunk, so a one-row lookup reads it whole.

## Row addresses with holes

Assigning contiguous row numbers across files requires every file's row count, which forces planning to open every footer. We instead reserve a `2^40`-row slot per file in a 64-bit address space. Partition values and catalog statistics can then attach to a file's slot before its footer opens. When the file opens with 1,000,000 rows, the remaining addresses are holes.

Deletes leave holes in the same space rather than renumbering surviving rows. Because addresses never shift, file statistics still describe the physical rows beneath deletes, delete masks compose by set union, and a saved position maps back to its file and offset ([Random access](positions.md)).

Because an address range bounds live rows only from above, each node records whether it has no holes. Row counts can then combine hole-free subtrees, manifest counts, and delete statistics without scanning.

## Schema evolution

When a file's schema differs from the table's, we rewrite the file's plan into the target schema as it opens. Reshaping decoded batches afterwards would leave filters, encodings, and statistics on the wrong side of the conversion.

A missing column becomes a constant subplan holding its default or `NULL`, whose statistics can settle filters without reading data. Safe widenings push into the tree: decoders that accept the target type produce it directly, and others wrap their output with a cast. Widening a dictionary column transforms its values cell once and leaves its code pages untouched. Incompatible columns fail only when read, so queries over other columns succeed.

Attached facts move with the rewrite, so pruning survives schema change. Statistics remap to the physical columns. On a numeric widening, we cast `min` and `max` bounds to the target type and clear stored `sum` values, because the accumulator type can change.

## Limits

Parquet stores null flags as definition levels inside each value page, so when statistics cannot settle `IS NULL` or `COUNT`, the scan still reads the page.

Rewriting a plan for schema evolution drops external row indexes tied to a snapshot, because their conditions refer to the physical schema.

Source: [`plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), [`plan/schema_evolution.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs), [`plan/project.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/project.rs), [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-parquet/src/file.rs).
