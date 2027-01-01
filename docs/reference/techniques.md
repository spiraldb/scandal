# Techniques

Most techniques below work across formats and [hosts](glossary.md#host "The program that ScanDAL runs inside: a query engine such as DuckDB, or an application such as a training loop."), while a few belong to one decoder or storage adapter. See [Supported engines and formats](../support.md) for coverage.

## Avoiding reads

| Technique | What ScanDAL does |
| --- | --- |
| [Projection pushdown](../internals/plans.md) | Decodes only columns needed for filtering or output, leaving other columns unrequested unless coalesced. |
| [Zone maps](../internals/evidence.md) | Uses column statistics to skip excluded ranges and drop conditions already proved for a range. |
| [Dictionary pruning](../internals/encoded.md) | Tests infallible single-column filters on dictionary entries to skip code pages when no entry matches. |
| [Bloom filters](../internals/evidence.md) | Probes column Bloom filters on literal lookups when expected savings beat their cost. |
| [Secondary bitmap indexes](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/plan/index.rs) | Within its coverage, a format-supplied index rules out noncandidates and can prove exact matches. |
| [Separate validity bitmaps](../internals/plans.md) | Reads only separate null flags when nothing else needs values, as in `IS NULL` or an ungrouped non-float `COUNT(col)`. |
| [Page indexes](../internals/plans.md) | Treats a page index as an optional [refinement](glossary.md#refinement "A finer layout of rows that a plan already describes, such as the pages listed in a Parquet offset index."), fetching it only when finer reads save time. |
| [Predicate ordering](../internals/cost.md) | Orders `AND` conditions per [stretch](glossary.md#stretch "A range of rows in a file that is filtered together.") by expected work eliminated per cost, keeping fallible conditions behind guards. |
| [`LIMIT` pushdown](../internals/workers.md) | Stops opening stretches and drops unstarted reads once enough surviving rows are found. |
| [List predicate pushdown](../internals/lists.md) | Filters eligible list predicates in element space so excluded element and parent pages skip decoding and need not be requested. |

## Scheduling reads

| Technique | What ScanDAL does |
| --- | --- |
| [Late read binding](../internals/overview.md) | Forms each read only when the host can start one, dropping ranges ruled out beforehand. |
| [Online storage modeling](../internals/io.md) | Estimates storage latency, throughput, and useful concurrency online from completed reads. |
| [Read coalescing](../internals/io.md) | Merges nearby byte ranges of a file when bridging the gap costs less than another round trip. |
| [Speculative prefetching](../internals/io.md) | Reads output columns with filter columns when expected wait saved beats wasted transfer on empty stretches. |
| [Adaptive read-ahead](../internals/io.md) | Adjusts read-ahead under `LIMIT` or runtime filters, growing on useful output and shrinking on wasted stretches. |
| [Object-store suffix reads](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-store/src/lib.rs) | On a cold open, fetches a file tail to learn revision and trailer together, reading again if the footer is larger. |
| [Batched random access](../internals/positions.md) | Groups lookahead row-position batches to share page reads and retained decodes, returning each batch in request order. |

## Avoiding decoding

| Technique | What ScanDAL does |
| --- | --- |
| [Late materialization](../internals/decoding.md) | Combines surviving rows across overlapping stretches to skip empty output pages and share retained decodes when memory permits. |
| [Compressed execution](../internals/encoded.md) | Runs eligible filters, functions, and aggregates on dictionaries and runs, expanding only when plain values are needed. |
| [Run-end `UNNEST` expansion](../internals/lists.md) | Emits each parent value once per list as a run instead of copying it per element. |

## Faster decoding

| Technique | What ScanDAL does |
| --- | --- |
| [Direct-to-buffer decoding](../internals/decoding.md) | Expands eligible non-null plain and dictionary pages straight into host-allocated output buffers. |
| [Selective SIMD bit-pack unpacking](../internals/decoding.md) | Unpacks Parquet dictionary codes with SIMD, skipping untouched RLE runs and empty bit-packed blocks. |

## Dividing work

| Technique | What ScanDAL does |
| --- | --- |
| [Dynamic work splitting](../internals/workers.md) | Splits a stretch across workers before and after filtering only while the parallelism gained outweighs coordination cost. |
| [Order-preserving parallel scans](../internals/workers.md) | Filters, decodes, and builds batches in parallel while assigning contiguous row-order sequence numbers for parallel hosts to reorder. |

## Aggregates

| Technique | What ScanDAL does |
| --- | --- |
| [Metadata-only aggregation](../internals/aggregates.md) | Emits partial `COUNT`, `MIN`, `MAX`, overflow-safe integer `SUM`, and reassociable float `SUM` and `AVG` from exact statistics when every row passes. |
| [Min/max group pruning](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/pages.rs) | For a scalar integer aggregate over all rows with one use of the column, shares the running extremum to skip worse groups. |
| [Conditional aggregate pruning](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/query.rs) | Derives a scan filter from eligible scalar aggregate guards to skip rows that contribute to no measure. |
| [Adaptive partial aggregation](../internals/aggregates.md) | Switches to streaming one-row partials for the host to merge once local grouping barely reduces row count. |
| [Direct-indexed and run-based grouping](../internals/encoded.md) | Groups directly by dictionary codes, booleans, dense integers, or consecutive runs before falling back to hashing. |

## Joins and Top-N

| Technique | What ScanDAL does |
| --- | --- |
| [Runtime join filters](../internals/runtime-filters.md) | Can scan before the join build arrives and apply tightening bounds as they arrive, while DataFusion may defer probes. |
| [Join-key gap pruning](../internals/runtime-filters.md) | Tests page bounds against sorted join keys or an integer bitmap to skip ranges falling in gaps between keys. |
| [Galloping search](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/keys.rs) | Uses exponential and binary search for `IN` and `NOT IN` tests over sorted bounds, runs, and values. |
| [Late materialization across joins](../internals/positions.md) | Rewrites explicit inner joins on a virtual `position` column to lookups in [DataFusion](datafusion-pushdown.md#joins-on-row-position) and [DuckDB](duckdb-pushdown.md#joins-on-row-position). Polars rewrites [`.gather`](polars-pushdown.md#row-position-gathers). |
| [Top-N pushdown](../internals/runtime-filters.md) | Visits ranges in best-bound order to prune candidates for host sorting, keeping ties on incomplete prefixes and deferring eligible payload columns. |
| [Grouped Top-N pruning](../internals/runtime-filters.md) | Shares a bounded set of grouping keys across workers so ordered grouped `LIMIT` queries prune worse ranges before aggregates finish. |

## Metadata and planning

| Technique | What ScanDAL does |
| --- | --- |
| [Lazy footer loading](../internals/plans.md) | Prunes unopened files using partition values and catalog statistics before reading their footers. |
| [Adaptive metadata fetching](../internals/cost.md) | Prices optional metadata such as Bloom filters and page indexes, fetching them only when expected savings beat scanning. |
| [Cardinality estimation](../internals/estimates.md) | Estimates surviving rows and distinct counts from loaded metadata, sampling a directory's first and last files unless schema union or stronger counts apply. |
| [Metadata caching](../internals/caching.md) | Uses no shared store by default. Hosts can supply one to reuse parsed footers, page indexes, dictionaries, and Bloom filters. |
| [Schema evolution pushdown](../internals/plans.md) | Rewrites file plans and their statistics into the target schema on open so pruning survives schema change. |

## Memory

| Technique | What ScanDAL does |
| --- | --- |
| [Shared memory budgets](../internals/memory.md) | Uses a private budget per scan by default. Hosts can share one soft budget across scans and lookups to pause speculative work without deadlock. |
| [Zero-copy page borrowing](../internals/decoding.md) | Allocates pages, codes, and output buffers through the host's allocator so aligned uncompressed pages can be borrowed without copying. |
| [Sparse-slice buffer compaction](../internals/decoding.md) | Copies surviving rows out of a sparse page or string buffer when copying frees more retained memory than it uses. |
