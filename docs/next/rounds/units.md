# Wide units

**Five of 16 pairs met both targets.** Nine met the elapsed-time target
and nine used no more live Rust heap. The strict 1 GiB charge limit
remains open. Hits Parquet at 32 workers took 23.7% longer ordered
and 22.5% longer unordered despite a smaller heap in both modes.
See the [paired full scans](#paired-full-scans).

## Prediction before measurement

Both engines receive ordered full scans today. Removing that requirement
should reduce waiting output most on hits Parquet at 32 workers. I expect
the extra host thread to use little CPU beside 105 decoders but to delay
refunds when descheduled. Measure its thread CPU separately. Compare both
delivery contracts on each engine, with the same worker count.

Chunk::split already walks the headers of packed flat chunks. I expect a
decision before wiring the full pack, with shared crossing pages, to reduce
the high water mark and increase useful parallel work. Splitting also risks
extra copies, more recipes and retaining whole joined reads through slices.
Check physical page opens, releases, rows and bank charges. The narrow cases
should still take one pack per group with no extra planner turn or read wave.

## Contract

* The example's present engine is scandal-next/src/scan.rs. It delivers
  the first live task when ordered, assigning a sequence inside the lock.
  With several callers sequence can differ from return order. Joined
  Live::output holds ordered gaps and publishes a contiguous prefix to
  Scan::next. Both take completed batches immediately when unordered.
  Both had ordered=true for full and false for top. Use full,unordered
  with join-counts or join-time. Small unordered results compare by physical
  start after the scan. Large full results check totals against the footer.
* NextExec in scandal-next-datafusion/src/exec.rs shares one unordered scan
  across partitions, also for First. The shipped scandal-datafusion
  exec/traversal.rs advertises physical ordering only with one partition
  and a surviving key prefix. Columns and projections preserving that
  contract request RowOrdered. An ordinary partition or best-first hint
  needs no global prefix. [DataFusion LIMIT](https://datafusion.apache.org/user-guide/sql/select.html#limit-and-offset-clauses)
  without ORDER BY may take any qualifying rows.
* [DuckDB](https://duckdb.org/docs/sql/dialect/order_preservation)
  preserves insertion order by default for supporting sources and
  order-preserving operations, including LIMIT. With preservation disabled
  the host can accept any order absent another requirement. Scandal's
  adapter/cpp/table_scan.cpp explicitly declares NO_ORDER and
  adapter/src/table_scan/mod.rs requests Unordered on every root. Turning
  preservation on cannot restore an order this source disclaims.
  Physical order alone cannot satisfy an arbitrary SQL sort.

## Counts before changes

With Ohm 1.100.0-18, defaults disabled, LTO off and 16 codegen units,
HP 32 full charged 1,108 / 2,779 MB and unordered 1,867 / 4,124 MB.
The host used 0.596 of 90.69 joined CPU seconds ordered and 0.438 of
95.65 unordered. Present used under 2 ms on its host because workers
took results themselves. Joined pays for the extra handoff and for freeing
arrays on another thread. This does not explain a 20% gap in CPU terms.

Prediction was lower queued output without ordering. That does not bound
the peak. The false assumption was that the ready queue accounts for all
upcoming values. Thirty-two active owners can outspend it before any one
closes. Count the running owners against measured decode demand too.
Both modes read 14,484,014,772 bytes, with 94,500 joined codec calls and
900 batches. Values agreed on the first million rows in both modes.

## Crossing cost

The first cut increased HP full 32 from 900 to 1,700 batches. It still
used just 94,500 codec calls and the same bytes in both modes. Peak charge
was 1,355 / 1,937 MB (ordered / unordered). Three ordered pairs in a
quiet session gave median 9.34 / 18.71 s present / joined. The prediction
that cuts would buy more parallelism failed. The false assumption was
that a midpoint would leave some independent pages. When every column
crosses the cut, every decoded value still has to live through both halves.
There are 107,181 more recipes and two workers meet on the same slots.
Look for an actual interior page end before crossing a non-sliceable
page. Fuse a complete resident page with its single decode also when
there is no cut. I predict fewer recipes and much less live scratch.

The one-million-row HP sample has 945 codec calls in 9 batches even
at 32 workers when cuts need a page end. Fusing complete pages brought
recipes down from 4,420 to 2,403. In a cold admission test a bank with
room for three results accepted all 16 groups. Measured weights cannot
help before the first close. Seed the forecast with direct output width
times the first waiting region's rows. Filtered work still learns from
observations. I expect this to lower the cold peak.

A closing turn added its output to its producer weights, then the scheduler
forecast that total again for every running region while charging its
produced values and queued outputs. I predict that pricing the longer-lived
of the two sets by bytes, keeping both charges live while they coexist,
will improve occupancy. The test observes 256 forecast after a turn with
128 held for handoff and 128 of retired scratch.

Drain prediction. A worker dropping the result at handoff should lower
host CPU, but may add worker CPU. Compare the two on the same code with
JOIN_HOST_DRAIN=1 as the dedicated poller control. The default counting
sink can consume already sequenced outputs on any worker.

The real staggered Snappy test gives four correct batches from six
page decodes with no offset index. HP 32 still peaked at 1,243 / 1,126
MB ordered / unordered. A StructArray can own the very same ArrayRefs
as the producer slots. Forecasting only one copy does not fix charging
two. I predict retaining identical child charges through handoff will
remove a full batch from the peak in a two-column shallow pack and
reduce credit stalls on HP. Newly computed fields still cost their size.

The pack test peaked at 1,048,576 bytes before and 524,288 after, with
524,288 still drawn before delivery and zero afterwards. The two engines
have different charge coverage. I expect the disparity on lineitem to
shrink when both measure the same live Rust allocation sizes. Measure
that separately, outside the timing binary, including worker scratch.

An independent walk of the 100 hits Parquet footers and page headers
found **94,500 chunks with one data page each**, zero offset indexes.
All 105 pages of every group have exactly the group's row count.
684 of the 900 groups have 122,880 rows. Walking multi-page chunks
helps other files. On this input every internal row cut crosses every
field. The lower bound with whole-page decoding is a complete group.

Before the pack accounting change, on the first 20 hits files (20M
rows, ordered, 32 workers) the worker
and dedicated drains used 17.34 and 17.38 process CPU seconds with
18,900 codecs and 180 batches each. The dedicated thread used 54 ms
versus 1.1 ms on the host with worker drain. In one quiet session the
joined medians over three scans each were 2.147 s for workers and
2.065 s for dedicated drain. Below 5%. The CPU
cost exists but the predicted effect on throughput is unresolved.

## Where the cut lives

The format already supplies `Chunk::whole` and `Chunk::split` in
scandal-next-parquet/src/chunk.rs. A packed column is an unopened
column plan. Its input is the chunk. It walks `page_head`, checks
physical lengths and row counts, and supplies either a single leaf or
a concat, with dictionary nodes where needed. No decompression or
additional index fetch is needed for that description.

The change is in the consumer. Before committing a dense wide projection
to a selection, division asks together for the packed descriptions and
their dictionaries. It prices surviving rows by element width against
the worker share of the bank. It prefers common ends. An interior cut
through a resident non-sliceable leaf uses one full-selection decode
key whose reach includes both children. Each child consumes its rows
with a narrow recipe. Non-crossing runs still go to their codecs together.
The fixed-input property comes from the existing typed Requests contract.
An opening which could request another span cannot be fused this way.

This bounds pieces at useful physical ends subject to kernel grain.
It does **not** bound an indivisible group to the worker share. A
temporary decompression buffer can die inside the page recipe. A raw
slice of a coalesced read keeps its backing, and packed descriptions
hold those slices. The bank cannot refund that allocation page by page.
Releasing it independently needs independent backing allocations and
page-local input lifetimes, or a copy with its own cost and charge.

## Narrow checks

At eight workers, against the current rows of
[planstep-work.csv](planstep-work.csv), hits one percent kept 9,072
frontier turns, 7,236 recipes, 1,800 reads, 879,092,239 bytes, 1,800
codec calls and 900 batches. Lineitem LIKE took 17,834 turns against
17,850, 33,879 recipes against 33,897 and 3,032 reads against 3,081.
Both used 2,930 codecs and 1,465 batches. No extra description pass
for either filter. Adaptive evidence requests vary. At 32 workers the
same comparison within this round gave 3,048 then 3,056 LIKE reads
and 101,234,539 then 101,235,607 bytes. Exact equality of those counts
does not hold. The returned 1,005,457 and 51,428,430 rows agreed with
present by value.

## Admission

The cold forecast multiplies the width of a direct projection by the
first parked region's rows. On close the sample is the larger of the
scratch bytes and the handoff bytes. Active turns now compete for the
same available balance as waiting ones. That protects against a wave
of workers each seeing credit the others are about to spend. It still
does not reserve an upper bound on a result before the recipe runs.

Prediction was enough credit for every concurrent decode. HP unordered
peaked at 1,078,558,331 and 1,115,616,761 bytes at 8 and 32 workers.
The assumption that the recent mean bounds the next group is false.
Check the distribution of compressed and uncompressed page lengths.
I expect both to vary at the same row count, with a short group at
each file end lowering the forecast for the start of the next file.

Across the 684 equal-length groups the page bodies ranged from
6.50 to 43.99 MB compressed and 43.74 to 135.87 MB uncompressed.
Median uncompressed bytes fell from 55.53 MB in a first group to
7.10 MB in a last group. These are header sizes, before dictionary
expansion, validity and view allocations. They explain why neither
row count nor a recent mean gives a hard bound. For a strict limit
the core would need an upper bound before granting a recipe, or
a way for a recipe to request credit before allocating. Today it
learns the weight from `Step::Ready` after the work. The oldest
parked position can also borrow device credit independently of
delivery order. No excess here can be attributed exclusively to
the ordered head.

The timing prediction also missed on ordered HP at 32. In the middle
pair by joined elapsed time, 80.84 CPU seconds in 13.29 s is 6.08 busy
cores. The corresponding present run used 122.52 in 10.75 s, or 11.40.
The false assumption was that lower decode CPU translates into shorter
elapsed time at the same worker count. The group is the available unit
of parallelism when there is no page end. More simultaneous groups
compete with the byte limit. Giving workers independent column recipes
of the same group would need coordination below region ownership.

## Paired full scans

LV is lineitem SF10 Vortex (59,986,052 rows), LP lineitem SF30
Parquet (179,998,372), HV and HP the 100 hits files in Vortex
and Parquet (99,997,497 each). These are four separate inputs.
The lineitem Parquet file has 23,440 indexed chunks, each with
five to seven data pages. A direct group there fits the estimated
worker share. Neither large Parquet input exercises the staggered
unindexed cut in the differential test.

Each cell gives **present / joined**. Both start with resolved footers,
a 1 GiB budget, two readers, the same query and a counting sink on
workers. Present takes up to 128 reads per step. Joined has 128
device slots and idle workers can help the readers. Counts check
total rows on each scan. The pair also compared values in both modes
on the first million HP rows.

Reads, decimal GB, batches, process CPU seconds and peak bank charge
in decimal MB are from `join-counts`. Present reports the read registry's
peak including opens. Joined includes raw backings, values and queued
outputs. These counters have different coverage. Heap is the peak
increase in live requested Rust allocation bytes in a separate
`join-heap` counts run, measured identically on both engines. It
includes scratch and allocations on the readers. It excludes allocator
overhead, retained free pages and non-Rust allocations. It is not RSS.
Instrumentation can change the schedule.

Wall seconds are medians from three pairs per row, counters off.
Each row ran in its own `quiet.sh timeout 110` session on node 1.
Pair order was joined first, present first, joined first. Compare
only within a row. Pass requires joined elapsed time at most 105%
of present and no higher peak live heap, using unrounded values.
The separate hard charge requirement applies regardless of heap.

| Input | Workers | Delivery | Reads | GB | Batches | CPU s | Charge MB | Heap MB | Wall s | Δ wall | Pass |
|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---|
| LV | 8 | ordered | 5404 / 2978 | 1.595 / 1.595 | 1835 / 182 | 2.7 / 2.1 | 72 / 454 | 95 / 218 | 0.317 / 0.208 | -34.5% | no |
| LV | 8 | unordered | 5407 / 2737 | 1.595 / 1.595 | 1831 / 146 | 2.3 / 1.9 | 55 / 450 | 36 / 218 | 0.333 / 0.205 | -38.4% | no |
| LV | 32 | ordered | 5455 / 3661 | 1.595 / 1.595 | 1831 / 457 | 2.7 / 2.5 | 222 / 722 | 173 / 433 | 0.425 / 0.255 | -39.8% | no |
| LV | 32 | unordered | 5582 / 3539 | 1.595 / 1.596 | 1845 / 457 | 2.6 / 2.2 | 256 / 526 | 43 / 333 | 0.405 / 0.263 | -35.1% | no |
| LP | 8 | ordered | 1464 / 1406 | 6.034 / 6.034 | 1465 / 1465 | 54.9 / 54.3 | 174 / 552 | 314 / 410 | 4.254 / 4.599 | +8.1% | no |
| LP | 8 | unordered | 1464 / 1417 | 6.034 / 6.034 | 1465 / 1465 | 54.0 / 54.1 | 187 / 446 | 204 / 352 | 4.185 / 4.522 | +8.1% | no |
| LP | 32 | ordered | 1428 / 1444 | 6.034 / 6.034 | 1465 / 1465 | 55.0 / 54.5 | 728 / 949 | 1073 / 580 | 3.469 / 3.564 | +2.7% | yes |
| LP | 32 | unordered | 1440 / 1443 | 6.034 / 6.034 | 1465 / 1465 | 54.4 / 54.1 | 737 / 692 | 605 / 490 | 3.523 / 3.675 | +4.3% | yes |
| HV | 8 | ordered | 30355 / 32634 | 11.554 / 11.690 | 3414 / 800 | 24.3 / 22.2 | 375 / 1078 | 459 / 443 | 3.159 / 3.097 | -2.0% | yes |
| HV | 8 | unordered | 30035 / 33572 | 11.556 / 11.635 | 3466 / 800 | 23.0 / 21.1 | 378 / 1143 | 235 / 367 | 2.279 / 3.279 | +43.9% | no |
| HV | 32 | ordered | 31777 / 41167 | 11.556 / 11.601 | 4163 / 1938 | 26.7 / 27.3 | 726 / 1111 | 1025 / 479 | 6.941 / 2.896 | -58.3% | yes |
| HV | 32 | unordered | 30337 / 40391 | 11.556 / 11.613 | 3631 / 1938 | 23.1 / 26.8 | 840 / 1105 | 405 / 368 | 2.623 / 2.897 | +10.4% | no |
| HP | 8 | ordered | 2309 / 876 | 14.484 / 14.484 | 3055 / 900 | 117.9 / 91.6 | 912 / 1183 | 1322 / 1074 | 11.958 / 12.603 | +5.4% | no |
| HP | 8 | unordered | 2310 / 894 | 14.484 / 14.484 | 3066 / 900 | 115.1 / 90.3 | 1013 / 1079 | 1236 / 871 | 11.695 / 11.834 | +1.2% | yes |
| HP | 32 | ordered | 2310 / 878 | 14.484 / 14.484 | 6333 / 900 | 144.2 / 90.2 | 1394 / 1155 | 3172 / 1035 | 10.747 / 13.295 | +23.7% | no |
| HP | 32 | unordered | 2313 / 890 | 14.484 / 14.484 | 6292 / 900 | 135.8 / 87.7 | 1576 / 1116 | 2057 / 883 | 8.365 / 10.246 | +22.5% | no |

[Raw counts, charges and three pairs of CPU and elapsed samples](units-paired.csv)
use bytes and nanoseconds. The example is `scandal-next-vortex`'s
`lattice FILE MODE CASE`. Use `full` or `unordered` for CASE,
`JOIN_WORKERS` for the worker count, `join-counts` for MODE with
the join-counts or join-heap feature, and `join-time` with neither
feature and `JOIN_WARM=1`. Both sides used Ohm 1.100.0-18,
`-Zohm-defaults=no`, release LTO off, 16 codegen units,
`MALLOC_MMAP_THRESHOLD_=1000000000` and
`MALLOC_TRIM_THRESHOLD_=100000000000`.

The heap prediction held only in part. The charge disparity overstates
the heap gap on LV, but the larger groups still use more heap even
when they save CPU. At eight workers LV unordered made 146 batches
against 1,831. Smaller batches can be efficient well below a worker's
bank share. LV needs a cut price that accounts for bytes kept
alive until the last consumer in addition to the work of a cut.

HV shows why a declaration count cannot stand in for I/O. At 32
workers unordered the joined engine made 209,735 codec calls against
386,571, yet issued 40,391 reads against 30,337. The physical layout
and which sibling requests coexist at issue still matter. The result
does not isolate one cause of the elapsed difference.

## Checks

* Core passed 128 tests by default and 133 with counts. The Loom log
  check passed for one link and five review models.
* The release judge passed 20,000 generated scans, 20,000 reference
  cases and 2,000 parallel cases each with generated worker counts
  and with 2, 8 and 32 workers.
* The planner library passed 520 tests. The existing ignored
  zero-column lookahead test remains ignored. Parquet differential
  passed 20 with the environment-specific exact_reads test ignored.
  The lattice example passed five with join-heap.
* Generated execution passed 2,000 seeds, 6,250 executions and zero
  skips. All 16 table rows were checked against the recorded samples.
