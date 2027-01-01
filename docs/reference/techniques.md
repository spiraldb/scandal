# Techniques

Most techniques below are shared across formats and [hosts](glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop."), while a few belong to a single decoder or storage adapter. Each technique name links to its explanation or source, and [Supported engines and formats](../support.md) lists availability by format and host.

## Avoiding reads

| Technique | What ScanDAL does |
| --- | --- |
| [Projection pushdown](../internals/plans.md) | Requests only the fields the query references instead of reading every column in the plan. |
| [Zone maps](../internals/evidence.md) | Uses column statistics to skip excluded ranges and drop conditions already proved for a range. |
| [Dictionary pruning](../internals/encoded.md) | Tests single-column filters that cannot fail against dictionary entries to skip code pages with no matches. |
| [Bloom filters](../internals/evidence.md) | Probes column Bloom filters on literal lookups when expected savings beat their cost. |
| [Secondary bitmap indexes](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/index.rs) | Within its coverage, a format-supplied index rules out noncandidates and can prove exact matches. |
| [Separate validity bitmaps](../internals/plans.md) | Reads only separate null flags when nothing else needs the values, such as for a single scalar `COUNT(col)` on a non-float column. |
| [Page indexes](../internals/plans.md) | Treats a page index as an optional [refinement](glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index."), fetching it only when finer reads are expected to save time. |
| [Predicate ordering](../internals/cost.md) | Orders `AND` conditions per [stretch](glossary.md#stretch "A range of rows in a file that is filtered together.") by the work each is expected to eliminate per unit of cost, keeping fallible conditions behind their guards. |
| [`LIMIT` pushdown](../internals/workers.md) | Stops opening stretches and withdraws queued reads once enough surviving rows are found. |
| [List predicate pushdown](../internals/lists.md) | Filters list elements in element space so non-matching element pages and dropped parent pages stay unread. |

## Scheduling reads

| Technique | What ScanDAL does |
| --- | --- |
| [Late read binding](../internals/overview.md) | Forms each read only when the host can start one, dropping ranges eliminated by filters or `LIMIT` beforehand. |
| [Online storage modeling](../internals/io.md) | Estimates storage latency, throughput and useful concurrency online from completed reads. |
| [Read coalescing](../internals/io.md) | Merges nearby byte ranges of a file when bridging the gap costs less than another round trip. |
| [Speculative prefetching](../internals/io.md) | Fetches output columns alongside filter columns when the expected wait saved outweighs transfer wasted on empty stretches. |
| [Adaptive read-ahead](../internals/io.md) | Adjusts read-ahead under `LIMIT` or runtime filters, growing on useful output and shrinking on wasted stretches. |
| [Object-store suffix reads](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-store/src/lib.rs) | On a cold open, fetches a file's tail to discover its revision and trailer together, issuing another read if the footer is larger. |
| [Batched random access](../internals/positions.md) | Groups lookahead batches of row positions to share page reads and decodes before returning each batch in request order. |

## Avoiding decoding

| Technique | What ScanDAL does |
| --- | --- |
| [Late materialization](../internals/decoding.md) | Decodes each output-only page once for the surviving rows across all stretches that touch it, skipping empty pages. |
| [Compressed execution](../internals/encoded.md) | Runs eligible filters, functions and aggregates on encoded columns such as dictionaries and runs, expanding only when plain values are needed. |
| [Run-end `UNNEST` expansion](../internals/lists.md) | Stores each parent value once per list in `UNNEST` output as a run instead of copying it for every element. |

## Faster decoding

| Technique | What ScanDAL does |
| --- | --- |
| [Direct-to-buffer decoding](../internals/decoding.md) | Expands compatible non-null plain and dictionary pages straight into host-allocated output buffers in one pass. |
| [Selective SIMD bit-pack unpacking](../internals/decoding.md) | Unpacks Parquet dictionary codes with SIMD, skipping untouched RLE runs and empty bit-packed blocks on sparse selections. |

## Dividing work

| Technique | What ScanDAL does |
| --- | --- |
| [Dynamic work splitting](../internals/workers.md) | Splits a stretch across workers before and after filtering only while the parallelism gained outweighs coordination cost. |
| [Order-preserving parallel scans](../internals/workers.md) | Runs filtering, decoding and batch assembly in parallel while releasing batches in file order when ordered output is requested. |

## Aggregates

| Technique | What ScanDAL does |
| --- | --- |
| [Metadata-only aggregation](../internals/aggregates.md) | Emits partial `COUNT`, `MIN`, `MAX`, overflow-safe integer `SUM` and reassociable floating-point `SUM` and `AVG` from statistics when every row passes. |
| [Min/max group pruning](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/pages.rs) | For a scalar integer aggregate over all rows with one use of the column, such as unfiltered `MIN(x)`, shares the running extremum to skip worse groups. |
| [Conditional aggregate pruning](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/query.rs) | Derives a scan filter from eligible scalar aggregate guards to skip rows that contribute to no measure. |
| [Adaptive partial aggregation](../internals/aggregates.md) | Turns off local grouping and streams one-row partials to the host once partial aggregation barely reduces the row count. |
| [Direct-indexed and run-based grouping](../internals/encoded.md) | Groups directly by dictionary codes, booleans, dense integers or consecutive runs before falling back to hashing. |

## Joins and Top-N

| Technique | What ScanDAL does |
| --- | --- |
| [Runtime join filters](../internals/runtime-filters.md) | Starts scanning before the join build arrives and applies tightening bounds to open files and pages as soon as they appear. |
| [Join-key gap pruning](../internals/runtime-filters.md) | Tests page bounds against sorted join keys or an integer bitmap to skip ranges falling in gaps between keys. |
| [Galloping search](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/keys.rs) | Uses exponential and binary search for `IN` and `NOT IN` tests over sorted bounds, runs and values. |
| [Late materialization across joins](../internals/positions.md) | Carries a row position through an inner join and fetches wide payload columns only for matching rows. |
| [Top-N pushdown](../internals/runtime-filters.md) | Visits ranges in best-bound order to prune worse candidates for the host to sort and slice, keeping boundary ties when the key prefix is incomplete. Eligible top-level output fields wait until ranking settles. |
| [Grouped Top-N pruning](../internals/runtime-filters.md) | Shares a bounded set of grouping keys across workers so ordered grouped `LIMIT` queries prune worse ranges before aggregates finish. |

## Metadata and planning

| Technique | What ScanDAL does |
| --- | --- |
| [Lazy footer loading](../internals/plans.md) | Prunes unopened files using partition values and catalog statistics before reading their footers. |
| [Adaptive metadata fetching](../internals/cost.md) | Prices optional metadata such as Bloom filters and page indexes in time, fetching them only when expected savings beat scanning. |
| [Cardinality estimation](../internals/estimates.md) | Estimates surviving rows and distinct counts from already-loaded metadata, sampling only the first and last files of a directory. |
| [Metadata caching](../internals/caching.md) | Scans share no metadata store by default. A host can supply one to reuse parsed footers, page indexes, dictionaries and Bloom filters across scans. |
| [Schema evolution pushdown](../internals/plans.md) | Rewrites file plans and their statistics into the target schema on open so pruning survives schema change. |

## Memory

| Technique | What ScanDAL does |
| --- | --- |
| [Shared memory budgets](../internals/memory.md) | Each scan defaults to a private budget. A host can instead share one soft budget across concurrent scans and lookups to pause speculative work without deadlocking. |
| [Zero-copy page borrowing](../internals/decoding.md) | Allocates pages, codes and output buffers through the host's allocator so compatible output can borrow aligned uncompressed pages without copying. |
| [Sparse-slice buffer compaction](../internals/decoding.md) | Copies surviving rows out of a sparse page or string buffer when copying frees more retained memory than it uses. |
