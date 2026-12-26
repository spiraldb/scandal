# Remote reads

The gate serves required reads and purchased evidence across regions before
it buys any page ahead. An offer carries a probability and borrows the
current scope’s lifetime. It creates no result, error dependency or decode.
The gate judges free slots, memory and exposed delay at issue. A later
consumer claims its exact portion of the range. Released unused bytes still
count against the scan’s allowance. [Planner](../planner.md) describes
page coverage and trailer learning.

A packed column counts against the ranked worker wave. Only structure
descriptions are exempt. The gate asks the frontier to recheck a changed
bound before resuming waiting recipes. It can discard a fully excluded
region. A partially excluded result can still reach the host, which checks
the current heap.

## Measurement

The [checks](remote-checks.csv) compare ordered filter output, aggregate
states, Top 100 keys and full-scan row counts. P is the present engine
and J is joined. The two letters in a data set denote hits or lineitem
and Parquet or Vortex. Full 4 reads WatchID, CounterID, RegionID and UserID
on hits and orderkey, returnflag, linenumber and shipmode on lineitem.
LIKE matches SearchPhrase against `%a%` or shipmode against `%AIR%`.

Counts run separately from timing. P reports `Stats::bytes_wasted`. For J
a counts-only build records the device edges passed to recipes in
`Slot::make`, excluding the old fetch-only slot on 7a624209. Unused bytes
are total transfer less the union of those ranges per source. This charges
padding, repeat transfers and reads whose recipes never ran. It treats an
input passed to a parser as used, including its initial suffix. It cannot
tell which individual bytes the parser inspected. A packed callback that
ran before a bound moved also counts as use even when the host discards
its result. Skipping such a callback after the GET can increase measured
unused bytes while saving decode work.

## Reproduction

H uses hits files 0–19 (20 million rows). L uses SF10 lineitem parts 00–15
plus 00, 05, 10 and 15 under distinct keys (74,986,247 rows), with
`REMOTE_BOUNDS=375000,30000000`. The `lattice` example with feature `remote`
takes a list and `remote-64` or `remote-256`. Both engines use the same
in-memory store, eight workers, two Tokio threads, cold files and default
link estimates. GETs take 30 ms plus transfer, with a deterministic 1%
taking 200 ms plus transfer. Each connection gets up to 100 MB/s and the
link gets 2 GB/s.
