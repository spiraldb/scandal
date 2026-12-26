# Parquet reads at eight workers

[Per query](pqreads.csv) and [offsets](pqreads-offsets.csv) compare the first engine and new core
on SF1 before (joined5) and after (fixed, a5065706). On sn-advice the largest read increases
were DataFusion T9/21/15 (+433/421/411) and DuckDB T12/19/8 (+456/377/330).
The trace covers all six on both hosts. Sequence follows syscall completion within a query,
starting at zero. Offsets and lengths are bytes. Group and page numbers start at zero.
F includes footer suffixes. I is a separate page index. D is dictionary alone. C starts
at the first data page after a separate dictionary. P starts inside the data. W starts
a single chunk, possibly partial. J spans neighbours including any gaps.
DataFusion used pread64 and preadv2 tracing after warmup. DuckDB used pread interception
on the first pass after registration. All DuckDB ranges sum to its file counters.

Across 22 queries DataFusion added 3,493 reads, including 2,525 indexes, 549 standalone
dictionaries and 266 interior starts. DuckDB added 3,791 including 2,558/728/341. Footer counts matched.
Cold workers all tried the same kind of evidence before any region published a return.
Separate goals buy separate index pairs. The two arrays are about 99 KB apart on lineitem.
T9 DataFusion added 294 indexes (three pairs × 49 groups) and 48 data reads. Group zero
split [4,1781098) around [964882,987134), the unused linenumber before quantity's 208-byte dictionary.
T21 added 293 indexes and zero interior starts. Advisory filters can trigger fresh trials,
but the offset trace alone cannot identify an intervening filter update.
T12 DuckDB added 353 indexes and 144 standalone dictionaries. Another conjunct blocked
even the selected dictionary's code offer. T19 added 263 indexes and 130 lone dictionaries.
T8 added 122 indexes. The real page splits stand out on T15, with 219/213 interior starts.
Group 7 extendedprice starts at 26503475. The next five pages arrive separately on DataFusion
at events 153/162/172/208/212. Refinement exposed page boundaries to the grouped gather.

A quiet five-round alternating warm pread probe gave 0.86 µs at 128 B with copy and 14 µs
through a second thread with condition-variable park/wake (last four medians). At 64 KiB
it was 4.8/17.8 µs. This isolates the handoff. The planner previously priced
an extra request at zero under CPU cover. It now keeps the issuer's observed completion spacing
bounded by the mean wait. This stops small predicted savings buying another wave.
Until a multi-input zone map pays, later groups and advisory predicates sample 1 in 32 trials.
The planner offers the selected dictionary’s codes first while other tests gate projection.
The issuer used to drop all offers in a backlog. Adjacent codes can now use the head’s slot.
Private required runs now count as contiguous demands before pricing their alignment.
The request and smaller-neighbour tests remain. Charging only padding against current
credit let T14 read 10.63% extra. A reader's initial flight share now also bounds it
(37,500 bytes at eight local slots). Both runs must already exceed that share.

In the fixed trace, separate indexes fell to 100/80 and interior starts to 7/26. T15 had zero.
[Three-run medians](pqreads-median.csv) without tracing, first engine → new core, Ohm release.
All 44 answers matched. Join reads fell 3,824 → 3,406 (DataFusion), 3,339 → 3,128 (DuckDB).
Largest read increases were T17 +4.83% and T9 +5.26%. Largest byte increase was T20 +1.11%.
[Controls](pqreads-controls.csv) compare the new core before and after, three-run medians.
No increase in reads or bytes on 43 ClickBench queries per host (hits_0 only) or 14 simulated
30 ms cases (remote-64, REMOTE_SEED=1, SF1 lineitem and hits_0). No host wall-time claim.
Both serial files matched at one and eight partitions. Generated execution passed 2,000 cases.
Core and scandal-next passed, as did both host suites with SCANDAL_NEXT_ENGINE=owner.
