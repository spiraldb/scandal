# Techniques

ScanDAL shares these optimizations across formats and query engines (hosts); which ones run depends on the format and host.

## Avoiding reads

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Projection pushdown | Attaches only referenced columns so unused columns need no separate reads. | Queries reading every column. | [Plans](../internals/plans.md) |
| Zone-map pruning | Checks comparisons, null tests, and string prefixes against stats to skip excluded ranges and drop proved conditions. | Overlapping bounds or fallible filters. | [Evidence](../internals/evidence.md), [`prefix.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/prefix.rs) |
| Dictionary pruning | Tests infallible filters on dictionary values to drop empty row groups or skip all-matching code pages. | Mixed matches or multi-column filters. | [Evidence](../internals/evidence.md) |
| Bloom-filter pruning | Probes column Bloom filters on equality, `IN`, and same-column `OR` literals when savings beat probe cost. | Ranges or high match rates. | [Evidence](../internals/evidence.md) |
| Sidecar index pruning | Uses snapshot-verified bitmap indexes to exclude non-matches and skip testing the indexed condition on exact hits. | Unversioned, evolved, or lossy high-hit indexes. | [Evidence](../internals/evidence.md) |
| Separate validity reads | Reads only the separate null flags for null tests and scalar `COUNT(col)` on non-floats. | Interleaved nulls or value reads. | [Plans](../internals/plans.md) |
| Zero-delete short-circuit | Skips reading deletion vectors when file or group statistics report zero deletes. | Active deletes or missing counts. | [Evidence](../internals/evidence.md) |
| Cost-based refinement | Fetches a finer layout (such as Parquet's offset index) when the index plus selected pages beats the whole chunk. | Unfiltered or scattered scans. | [Cost](../internals/cost.md) |
| Cost-based filter order | Orders `AND` conditions by how cheaply they eliminate whole ranges and individual rows, keeping fallible filters behind their guards. | Single conditions or correlated columns. | [Cost](../internals/cost.md) |
| Prefix `LIMIT` cutoff | Counts surviving rows in file order, dropping trailing row ranges and files once `LIMIT n` is filled. | Late matches. | [Overview](../internals/overview.md) |
| List offset pruning | Reads parent list offsets to prune element pages, and skips later pages for lists already matched in a non-null, single-column `list_contains` projection. | Full-list projections or late matches. | [Decoding](../internals/decoding.md) |

## Scheduling reads

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Pull-based late binding | Forms reads when the host asks for the next read, dropping byte ranges cleared by filters or `LIMIT`. | Reads already in flight. | [I/O](../internals/io.md) |
| Online storage speed estimation | Fits storage latency, throughput, and concurrency from completed read timestamps, weighting recent reads more heavily. | Mixed tiers or one-read scans. | [I/O](../internals/io.md) |
| Adaptive coalescing | Merges nearby byte ranges of one file version into one read, discounting round-trip savings for concurrency and gap bytes. | High concurrency or wider gaps. | [I/O](../internals/io.md) |
| Speculative column prefetch | Queues output columns alongside filters when the expected wait saved outweighs the transfer wasted on pages with no matches. | Local disks or wide columns. | [I/O](../internals/io.md) |
| Adaptive read-ahead | For filters or `LIMIT`, doubles the window as ranges reach output or contribute Top-N candidates and cuts it on waste, down to one range per worker. | Memory-limited or single-range scans. | [I/O](../internals/io.md) |
| Single-trip suffix opens | Reads the last 65,535 bytes (or small files whole) for length, version, and trailer. | Large footers or a `HEAD` request to check for reuse. | [I/O](../internals/io.md) |
| Live-buffer reuse | Slices byte ranges still in memory from recent reads (including coalesced gaps) before issuing reads. | Buffers already freed. | [Memory](../internals/memory.md) |
| Page-cache fast path | Tries Linux `preadv2` (`RWF_NOWAIT`) before dispatching local reads to blocking threads. | Cold disk or object storage. | [I/O](../internals/io.md) |
| Multi-batch [`Gather`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs) | Batches row-position lookups (`Gather`) together to share page reads and decodes. | Small windows over many pages. | [Positions](../internals/positions.md) |

## Avoiding decoding

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Misaligned late materialization | Decodes misaligned output pages once across overlapping filtered ranges and reuses filter pages. | Unfiltered or aligned scans. | [Decoding](../internals/decoding.md) |
| Dictionary expression pushdown | Evaluates infallible filters and size-reducing expressions on dictionary entries once, reusing codes for output values. | Fewer survivors than entries. | [Decoding](../internals/decoding.md), [`dict_projection.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_projection.rs) |
| Bit-pack block skipping | Skips unselected Parquet dictionary blocks when fewer than one row per 32 codes is selected from the page start through the end of the slice. | Higher selectivity. | [Decoding](../internals/decoding.md) |
| Cross-batch `Gather` page cache | Caches decoded pages across row-position (`Gather`) batches while later batches need them and memory permits. | Unshared pages or tight memory. | [Positions](../internals/positions.md) |
| Shared aggregate expressions | Reuses shared batch aggregate inputs and conditional masks across measures. | Single or disjoint measures. | [`agg.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg.rs) |
| Run-end `UNNEST` parents | Wraps parent columns emitted by `UNNEST` in run-end arrays instead of copying per element. | Single-element lists. | [Aggregates](../internals/aggregates.md) |

## Faster decoding

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Direct host-buffer decode | Writes selected row runs, dictionary lookups, and widened decimals directly into host-allocated buffers. | Incompatible host layouts. | [Decoding](../internals/decoding.md) |
| Direct Zstd inflation | Inflates whole non-nullable Zstd `PLAIN` Parquet pages directly into 4- or 8-byte values or string-view buffers. | Filtered or nullable pages. | [Decoding](../internals/decoding.md) |
| Adaptive dictionary filtering | Can compare codes directly for a single match or miss. Otherwise the ratio of codes to entries decides between a bitset and a byte table. Integer comparisons between columns look up values by code. | Non-dictionary or fallible filters. | [Decoding](../internals/decoding.md), [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_filter.rs) |
| SIMD bit-pack unpacking | Unpacks Parquet dictionary codes with AVX2 (1–24 bits) or NEON (7–24 bits), tracking the maximum code. | Other widths. | [Decoding](../internals/decoding.md) |
| Sorted key search | Gallops and binary-searches `IN` and `NOT IN` over sorted min/max bounds, runs, and value sequences. | Unsorted columns or tiny sets. | [`keys.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/keys.rs) |
| Inline ASCII prefix `IN` | Matches ASCII `SUBSTRING(col, 1, k) IN (...)` on 4-byte string-view prefixes. | Non-ASCII or `k > 4`. | [`utf8_prefix_in.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/expr/utf8_prefix_in.rs) |
| Widened and fused sums | Sums `CAST(int AS f64)` directly in up to 16 interleaved lanes and fuses grouped arithmetic in 512-row blocks. | Checked-overflow fallbacks. | [`widen.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg/widen.rs), [`fused.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by/fused.rs) |

## Dividing work

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Cost-based range splitting | Splits a range of rows across available workers when CPU savings exceed dispatch and handoff. | Small ranges or busy queues. | [Workers](../internals/workers.md) |
| Sticky worker roles | Favors each worker's last role (feeding files/ranges vs draining CPU work) by read demand and drain times. | Single-worker scans. | [Workers](../internals/workers.md) |
| Parallel ordered scans | Runs ordered projections in parallel, releasing batches in file order as earlier ranges finish. | Slow early row ranges. | [Workers](../internals/workers.md) |

## Aggregates

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Metadata-answered aggregates | Answers `COUNT`, `MIN`, `MAX`, overflow-safe integer `SUM` and compatible floating-point `SUM` and `AVG` from file stats when every row passes the filter. | Partial deletes for value aggregates, ordered floating-point reductions or missing counts for averages. | [Aggregates](../internals/aggregates.md) |
| Cross-worker extremum pruning | Shares current scalar integer `MIN`/`MAX` across workers atomically so peers can skip reading that column in groups with worse bounds. | Filters, grouping, or `LIMIT`. | [Aggregates](../internals/aggregates.md) |
| Conditional filter hoisting | Hoists the `OR` of infallible `FILTER`/`CASE` guards into `WHERE` when they cover every scalar measure. | Grouped aggregates, `ELSE 0`, or `LIMIT`. | [Aggregates](../internals/aggregates.md) |
| Adaptive pre-aggregation | Drops batch grouping for single-row partials once workers have seen 16,384 rows and emitted over 75% as many partials. | High cardinality under 16,384 rows. | [Aggregates](../internals/aggregates.md) |
| Specialized group-by kernels | Uses direct-indexed arrays (boolean, dense integer, dictionary, timestamp minute) or sampled runs before hashing. | Wide or unsorted high-cardinality keys. | [Aggregates](../internals/aggregates.md), [`group_by.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by.rs) |
| Dictionary `DISTINCT` | Emits the dictionary of a single key directly when every entry is used and the codes are known to be non-null and in range. | Unreferenced entries or nulls. | [Aggregates](../internals/aggregates.md) |

## Joins and Top-N

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Runtime join filters | Lets a scan start before a join filter arrives and checks updated bounds against available statistics and decoded inputs. | Late builds or non-key grouped columns. | [Runtime filters](../internals/runtime-filters.md) |
| Integer gap pruning | Prunes pages whose bounds fall in a gap between integer join keys via sorted `IN` or bitmap probes. | Dense ranges or `NULL` matches. | [Runtime filters](../internals/runtime-filters.md) |
| Cost-based runtime filter checks | Measures runtime filter pruning, skipping per-row probes (retrying quadratically) when savings fall short. | Selectivity shifts between retries. | [Runtime filters](../internals/runtime-filters.md) |
| Late materialization across joins | Looks up output columns by row position (`Gather`) for an inner join on a position column. | High join selectivity or narrow rows. | [Positions](../internals/positions.md) |
| Promising-first Top-N | Uses sort-key bounds to prioritize promising files and row ranges so `ORDER BY ... LIMIT` tightens cutoffs early. | Missing stats or ordered scans. | [Runtime filters](../internals/runtime-filters.md) |
| Lock-free Top-N cutoffs | Shares an atomic Top-N threshold across workers so leading sort keys can rule out later files. Only winners need output-only columns decoded. | Fallible filters or large `K`. | [Runtime filters](../internals/runtime-filters.md) |

## Metadata and planning

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Lazy directory opening | Gives each file a `2^40`-row address slot so unopened files prune, and samples only the first and last files on open. | Single files or exact pre-scan counts. | [Plans](../internals/plans.md) |
| Cost-based optional metadata | Prices optional metadata against scanning data in nanoseconds, spacing retries quadratically in trials without hits. | Short scans finishing on initial estimates. | [Cost](../internals/cost.md) |
| Zero-I/O cardinality estimates | Estimates surviving rows and distinctness from already-loaded footers, dictionary sizes, and geometric-mean `AND` combinations. | Skewed columns or unsampled middle files. | [Estimates](../internals/estimates.md) |
| Cross-scan metadata cache ([`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs)) | Caches parsed metadata via sharded GreedyDual-Size-Frequency eviction, waiting for reuse if the added memory for a value from a shared read exceeds both its byte range and the [gap budget](../internals/io.md#coalescing). | Missing file version or local timestamps under one second old. | [Memory](../internals/memory.md) |
| Schema-evolution fast paths | Turns missing columns into constants, widens min/max bounds, narrows Bloom literals, and converts dictionaries once. | Incompatible types or sidecar indexes. | [Plans](../internals/plans.md) |

## Memory

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Deadlock-free memory borrowing | Lets scans share a memory budget while each scan's oldest unfinished row range can borrow past it to avoid deadlock. | Oversized pages or post-handoff queues. | [Memory](../internals/memory.md) |
| Session allocation | Allocates pages, codes and values together so compatible output can borrow page storage. The host may reuse idle blocks by size and alignment. | Buffers allocated by outside decoders pass through unchanged and count against the scan budget. | [Memory](../internals/memory.md) |
| Buffer compaction | Compacts sparse post-filter pages, out-of-line string-view buffers, and coalesced gaps once a row-position (`Gather`) stream closes. | High selectivity or open `Gather` streams. | [Positions](../internals/positions.md), [`prepare.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode/prepare.rs) |
