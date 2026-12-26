# Wide units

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

On the first 20 hits files (20M rows, ordered, 32 workers) the worker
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
