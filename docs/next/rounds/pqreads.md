# Parquet reads at eight workers

[Per query](pqreads.csv) and [offsets](pqreads-offsets.csv) compare the first engine and new core
on joined5 SF1. These are fresh runs, not a replay of sn-advice. On that branch the largest deltas
were DataFusion T9/21/15 (+433/421/411) and DuckDB T12/19/8 (+456/377/330).
The trace covers all six on both hosts. Sequence follows syscall completion within a query,
starting at zero. Offsets and lengths are bytes. Group and page numbers start at zero.
F includes footer suffixes. I is a separate page index. D is dictionary alone. C starts
at the first data page after a separate dictionary. P starts inside the data. W starts
a single chunk, possibly partial. J spans neighbours including any gaps.
DataFusion used pread64 and preadv2 tracing after warmup. DuckDB used pread interception
on the first pass after registration. All DuckDB ranges sum to its file counters.

Across 22 queries DataFusion added 3,493 reads, including 2,525 indexes, 549 standalone
dictionaries and 266 interior starts. DuckDB added 3,791 including 2,558/728/341. No extra footers.
Cold workers all tried the same kind of evidence before any region published a return.
Separate goals buy separate index pairs. The two arrays are about 99 KB apart on lineitem.
T9 DataFusion added 294 indexes (three pairs × 49 groups) and 48 data reads. Group zero
split [4,1781098) around [964882,987134), the unused linenumber before quantity's 208-byte dictionary.
T21 added 293 indexes and zero interior starts. There is no need for a filter change between waves.
T12 DuckDB added 353 indexes and 144 standalone dictionaries. Another conjunct blocked
even the selected dictionary's code offer. T19 added 263 indexes and 130 lone dictionaries.
T8 added 122 indexes. The real page splits stand out on T15, with 219/213 interior starts.
Group 7 extendedprice starts at 26503475. The next five pages arrive separately on DataFusion
at events 153/162/172/208/212. Refinement exposed page boundaries to the grouped gather.

A quiet five-round alternating warm pread probe gave 0.86 µs at 128 B with copy and 14 µs
through a second thread with condition-variable park/wake (last four medians). At 64 KiB
it was 4.8/17.8 µs. This isolates handoff, not the entire host. The planner previously priced
an extra request at zero under CPU cover. It now keeps the issuer's observed completion spacing
bounded by the mean wait. This stops small predicted savings buying another wave.
Unproven multi-input zone maps share the retry sampler after the leading trial.
A selected dictionary's codes can join it while other predicates still gate projection.
