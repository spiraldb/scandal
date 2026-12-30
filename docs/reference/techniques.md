# Techniques

The available optimizations depend on the format and host engine.

## Avoiding reads

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Projection pushdown | Binds only referenced columns so unused fields queue no independent reads. | Full-column queries. | [Plans](../internals/plans.md) |
| Zone-map pruning | Judges comparisons, null tests, and prefixes against stats to skip `out` ranges and tests proved `in`. | Overlapping bounds or fallible filters. | [Evidence](../internals/evidence.md), [`prefix.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/prefix.rs) |
| Dictionary pruning | Tests infallible filters on entries to drop empty groups or skip all-pass code pages. | Mixed matches or multi-column filters. | [Evidence](../internals/evidence.md) |
| Bloom-filter pruning | Probes membership filters on equality, `IN`, and same-column `OR` literals when savings beat probe cost. | Ranges or high match rates. | [Evidence](../internals/evidence.md) |
| Sidecar index pruning | Uses snapshot-verified bitmap indexes to exclude non-candidates and skip columns on exact hits. | Unversioned, evolved, or lossy high-hit indexes. | [Evidence](../internals/evidence.md) |
| Separate validity reads | Reads only the null-flag stream for null tests and scalar `COUNT(col)` on non-floats. | Interleaved validity or value reads. | [Plans](../internals/plans.md) |
| Zero-delete short-circuit | Settles deletion masks `in` without reading vectors when statistics report zero deletes. | Active deletes or missing counts. | [Evidence](../internals/evidence.md) |
| Cost-based refinement | Fetches a finer index (like Parquet offset indexes) when selected runs beat the coarse chunk. | Unfiltered or scattered scans. | [Cost](../internals/cost.md) |
| Cost-based filter order | Orders conjuncts by page-clearing and row-cut cost while keeping fallible guards ordered. | Single conjuncts or correlated columns. | [Cost](../internals/cost.md) |
| Prefix `LIMIT` cutoff | Counts survivors in address order, dropping trailing spans and files past `n`. | Late matches. | [Overview](../internals/overview.md) |
| List offset pruning | Reads bounding parent offsets, prunes element pages, and skips later pages for lists with a match in a non-null, single-column `list_contains` projection. | Full-list projections or late witnesses. | [Decoding](../internals/decoding.md) |

## Scheduling reads

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Pull-based late binding | Forms reads on host pull, dropping spans cleared by filters or `LIMIT`. | Reads already in flight. | [I/O](../internals/io.md) |
| Online link estimation | Fits latency, throughput, and concurrency from read timestamps, decaying older waves. | Mixed tiers or one-read scans. | [I/O](../internals/io.md) |
| Adaptive coalescing | Merges nearby spans of one file revision, discounting round-trip bytes for concurrency and wasted transfer. | High concurrency or wider gaps. | [I/O](../internals/io.md) |
| Speculative column prefetch | Queues projected columns alongside filters when wait saved beats wasted transfer. | Local disks or wide columns. | [I/O](../internals/io.md) |
| Adaptive read-ahead | For filters or `LIMIT`, doubles the window as work settles and halves it on waste, down to one stretch per worker. | Memory-limited or single-stretch scans. | [I/O](../internals/io.md) |
| Single-trip suffix opens | Reads the last 65,535 bytes (or small files whole) for length, revision and trailer. | Large footers or warm `HEAD` binds. | [I/O](../internals/io.md) |
| Live-buffer lending | Slices still-live landed reads (including bridged gaps) for queued spans before issuing I/O. | Buffers already dropped. | [Memory](../internals/memory.md) |
| Page-cache fast path | Tries Linux `preadv2` (`RWF_NOWAIT`) before dispatching local reads to blocking threads. | Cold disk or object storage. | [I/O](../internals/io.md) |
| Multi-batch [`Gather`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/gather/mod.rs) | Admits waves of position batches so overlapping pages read and decode once. | Small windows over many pages. | [Positions](../internals/positions.md) |

## Avoiding decoding

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Misaligned late materialization | Decodes misaligned projected pages once across overlapping stretches, reusing filter pages. | Unfiltered or aligned scans. | [Decoding](../internals/decoding.md) |
| Dictionary expression pushdown | Evaluates infallible filters and size-reducing expressions on entries, reusing codes for projected values. | Fewer survivors than entries. | [Decoding](../internals/decoding.md), [`dict_projection.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_projection.rs) |
| Bit-pack block skipping | Skips unselected Parquet dictionary blocks when fewer than one row per 32 codes is selected through the slice end. | Higher selectivity. | [Decoding](../internals/decoding.md) |
| Cross-wave page cache | Caches decoded pages across `Gather` waves while later batches need them and memory permits. | Unshared pages or tight memory. | [Positions](../internals/positions.md) |
| Shared aggregate expressions | Reuses shared full-batch measure expressions and conditional masks. | Single or disjoint measures. | [`agg.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg.rs) |
| Run-end `UNNEST` parents | Wraps `UNNEST` parent columns in run-end arrays instead of copying per element. | Single-element lists. | [Aggregates](../internals/aggregates.md) |

## Faster decoding

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Direct host-buffer decode | Writes selected runs, dictionary lookups, and widened decimals directly into host buffers. | Incompatible host layouts. | [Decoding](../internals/decoding.md) |
| Direct Zstd inflation | Inflates whole required Zstd `PLAIN` Parquet pages directly into 4- or 8-byte values or string-view buffers. | Filtered or nullable pages. | [Decoding](../internals/decoding.md) |
| Adaptive dictionary filtering | Chooses compare, bitset, or byte table by code/entry ratio; compares integer columns over codes. | Non-dictionary or fallible filters. | [Decoding](../internals/decoding.md), [`dict_filter.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/dict_filter.rs) |
| SIMD bit-pack unpacking | Unpacks Parquet codes with AVX2 (1–24 bits) or NEON (7–24 bits), tracking the maximum. | Other widths. | [Decoding](../internals/decoding.md) |
| Sorted key search | Gallops and binary-searches `IN` and `NOT IN` over sorted zones, runs, and sequences. | Unsorted columns or tiny sets. | [`keys.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/condition/keys.rs) |
| Inline ASCII prefix `IN` | Matches ASCII `SUBSTRING(col, 1, k) IN (...)` on 4-byte string-view prefixes. | Non-ASCII or `k > 4`. | [`utf8_prefix_in.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/expr/utf8_prefix_in.rs) |
| Widened and fused sums | Sums `CAST(int AS f64)` directly in 16 lanes; fuses grouped arithmetic in 512-row blocks. | Checked-overflow fallbacks. | [`widen.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/agg/widen.rs), [`fused.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by/fused.rs) |

## Dividing work

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Cost-based stretch splitting | Splits stretches across idle workers when CPU savings exceed dispatch and handoff. | Small stretches or busy queues. | [Workers](../internals/workers.md) |
| Sticky worker roles | Favors the previous role according to read demand and queue drain times. | Single-worker scans. | [Workers](../internals/workers.md) |
| Parallel ordered scans | Executes ordered projection stretches in parallel, publishing in address order at a join gate. | Straggler early stretches. | [Workers](../internals/workers.md) |

## Aggregates

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Metadata-answered aggregates | Answers `COUNT`, `MIN`, `MAX`, and safe integer `SUM` from `in` file stats. | Partial deletes for value aggregates, or float sums. | [Aggregates](../internals/aggregates.md) |
| Cross-worker extremum pruning | Shares attained scalar extrema on integer storage atomically so peers can skip values with worse bounds. | Filters, grouping or `LIMIT`. | [Aggregates](../internals/aggregates.md) |
| Conditional filter hoisting | Hoists the union of infallible `FILTER`/`CASE` guards into `WHERE` when they cover every scalar measure. | Grouped aggregates, `ELSE 0`, or `LIMIT`. | [Aggregates](../internals/aggregates.md) |
| Adaptive pre-aggregation | Switches from batch grouping to singletons once workers have seen at least 16,384 rows and emitted over 75% as many partials. | High cardinality under 16,384 rows. | [Aggregates](../internals/aggregates.md) |
| Specialized group-by kernels | Uses direct arrays (boolean, dense-int, dictionary, minute) or sampled runs before hashing. | Wide or unsorted high-cardinality keys. | [Aggregates](../internals/aggregates.md), [`group_by.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/kernel/group_by.rs) |
| Dictionary `DISTINCT` | Emits a single integer key’s dictionary when the exact distinct count equals its size and there are no nulls. | Unreferenced entries or nulls. | [Aggregates](../internals/aggregates.md) |

## Joins and Top-N

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Runtime join filters | Scans during join build, re-judging stats, keys, and queued pages on updates. | Late builds or non-key grouped columns. | [Runtime filters](../internals/runtime-filters.md) |
| Integer gap pruning | Prunes gaps between integer join keys via sorted `IN` or bitmap probes. | Dense ranges or `NULL` matches. | [Runtime filters](../internals/runtime-filters.md) |
| Cost-based advice gating | Trials runtime filters, skipping row probes (with quadratic retries) when savings fall short. | Selectivity shifts between probes. | [Runtime filters](../internals/runtime-filters.md) |
| Late materialization across joins | Fetches projected columns via `Gather` for row positions supplied by the other join input. | High join selectivity or narrow rows. | [Positions](../internals/positions.md) |
| Promising-first Top-N | Visits files and stretches by leading sort-key bounds to tighten cutoffs early. | Missing catalog stats or ordered scans. | [Runtime filters](../internals/runtime-filters.md) |
| Lock-free Top-N cutoffs | Shares an atomic cutoff across workers so leading keys can rule out trailing reads and only winners need payload. | Fallible filters or large `K`. | [Runtime filters](../internals/runtime-filters.md) |

## Metadata and planning

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Lazy directory opening | Uses `2^40`-row slots so unopened files prune and bind samples only endpoints. | Single files or exact pre-scan counts. | [Plans](../internals/plans.md) |
| Cost-based metadata bidding | Prices cold metadata against data scans in nanoseconds, retrying quadratically after misses. | Short scans finishing on priors. | [Cost](../internals/cost.md) |
| Zero-I/O cardinality estimates | Estimates rows and distinctness from resident footers, dictionary widths, and geometric-mean conjunctions. | Skewed columns or unsampled middle files. | [Estimates](../internals/estimates.md) |
| Cross-scan metadata cache ([`Store`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/values.rs)) | Caches parsed metadata via sharded GreedyDual-Size-Frequency eviction, admitting large byproducts on reuse. | Missing revision or local timestamps less than a second old. | [Memory](../internals/memory.md) |
| Schema-evolution fast paths | Turns missing columns into constants, widens bounds, narrows Bloom literals, and converts dictionaries once. | Incompatible types or sidecar indexes. | [Plans](../internals/plans.md) |

## Memory

| Technique | What it does | When it doesn't help | Where |
| --- | --- | --- | --- |
| Delivery-head borrowing | Shares one pool budget while each client's delivery head borrows against deadlock. | Oversized pages or post-handoff queues. | [Memory](../internals/memory.md) |
| Host-allocator output | Allocates output buffers via the host allocator for zero-copy handoff of compatible layouts. | Hosts without a value allocator. | [Memory](../internals/memory.md) |
| Buffer compaction | Compacts sparse post-filter pages, outlined strings, and closed `Gather` gaps. | High selectivity or open streams. | [Positions](../internals/positions.md), [`prepare.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/decode/prepare.rs) |
