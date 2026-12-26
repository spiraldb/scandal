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
