# Plans

A pull interface such as `next_batch` hides a file's reads from the engine, preventing cross-column coalescing, costed index lookups, and multi-file scheduling. In ScanDAL, a format returns a [plan](../reference/glossary.md#plan "The tree with which a format describes a file or a table.") instead ([Add a file format](../extend/file-format.md)). The tree names byte ranges, [facts](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter."), and synchronous decoders without doing I/O. ScanDAL expands the tree piece by piece, keeping read choices where query and storage are known.

## Separate nodes for separate reads

We split a dictionary column into entries and integer codes so ScanDAL can read entries without fetching code pages first ([Staying encoded](encoded.md)).

Where Vortex or Lance stores null flags apart from values, a nullable column wraps non-nullable values with a boolean flag subplan. Flags alone answer `IS NULL` and eligible ungrouped non-float `COUNT(col)`. A floating-point `COUNT` can still need values for `NaN`, and `COUNT(*)` needs neither.

A deletion node pairs a plan with a boolean delete mask carrying its own statistics. A manifest count of zero deletes settles the check without opening the mask ([The evidence lattice](evidence.md)).

## Unread structure and refinements

Plans represent unopened files and unread indexes without upfront round trips. Before footers open, the schema comes from a manifest or from sampling directory endpoints at bind ([Planner estimates](estimates.md)). A single raw file opens its footer first to produce a plan ([Embed it in an engine](../extend/engine.md)).

Deferred structure sits in a [cell](../reference/glossary.md#cell "A part of a plan that may still have to be read. Until then it names the bytes it needs and the function that turns them into a value."), which names the byte ranges or prerequisite cells it needs and supplies a pure parser. Clones share identity, and declaring the cell on a common ancestor retains its value across users such as statistics and layout. Declared too locally, a value can drop and be reread ([File format API](../reference/file-format-api.md)). If an initial read falls short, as with a large Parquet footer, the parser asks for the missing range ([I/O scheduling](io.md)).

An unopened node exposes a schema, a row-count upper bound, and the cell that expands it. A coarse node, such as a Parquet column chunk, can attach a finer layout as an optional [refinement](../reference/glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index."). ScanDAL's [cost model](cost.md) decides between them from the query and measured storage speed.

Table 1 shows reads for one 600,000-row 64-bit integer Parquet column in 50,000-row pages at 3 GB/s with one read in flight.

| Selection | Latency | Refinement | Reads issued |
| --- | ---: | --- | --- |
| All 600,000 rows | 0.1 ms | declined | 1: whole chunk |
| 2 rows, 2nd and last pages | 0.1 ms | taken | 3: offset index, 2 pages |
| 1 row | 30 ms | declined | 1: whole chunk |

*Table 1. Reads after the footer loads for one refinable Parquet column.*

At 0.1 ms latency, two rows justify the index to skip ten pages, and repeat scans reuse it from the [metadata cache](caching.md). At 30 ms latency, an extra round trip exceeds the whole chunk, so a one-row lookup reads it whole.

## Row addresses with holes

Multi-file plans use one of two physical address layouts. When a manifest knows every file's row count, `Plan::lazy` places files back to back with cumulative row ends. Before reading footers, a directory reserves `2^40` addresses per file in a 64-bit address space so catalog facts attach immediately. File `i` starts at `i × 2^40`, counting files from zero. A million-row file uses offsets `0` through `999,999`, leaving the rest of its slot empty.

Deletes leave holes in the same space instead of renumbering rows. Within one pinned plan, addresses never shift: file statistics still match physical rows beneath deletes, delete masks union cleanly, and saved positions stay valid for that revision. [Random access](positions.md) covers address arithmetic, revisions, and how physical addresses differ from live ordinals.

Because an address range bounds live rows from above, hole-free nodes mark themselves dense so row counts combine them with manifest counts and delete statistics without scanning.

## Schema evolution

When a file's schema differs from the table's, we rewrite its plan on open so filters, encodings, and statistics stay on the right side of conversions.

A missing column becomes a constant subplan holding its supplied default, or `NULL` if nullable, whose statistics can settle filters without reading data. A missing required column with no default fails binding regardless of projection. Safe widenings push into decoders or wrap output with a cast, widening a dictionary's values cell once without touching codes. Present incompatible columns fail only when read, so queries over other columns succeed.

Attached facts remap with the rewrite. Numeric widenings cast `min` and `max` to the target type and clear stored `sum` values because the accumulator type can change.

## Limits

Parquet stores null flags as definition levels inside each value page, so when statistics cannot settle `IS NULL` or `COUNT`, the scan still reads the page.

Rewriting a plan for schema evolution drops external row indexes tied to a snapshot, because their conditions refer to the physical schema.

Source: [`plan.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan.rs), [`plan/schema_evolution.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/schema_evolution.rs), [`plan/project.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/project.rs), [`scandal-parquet/src/file.rs`](https://github.com/spiraldb/scandal-parquet/src/file.rs).
