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

## Physical work

Across 56 checks both engines agreed on the results. The joined engine
transferred 107,188,318 fewer bytes than on 7a624209 and made 673 more
requests. The counts include real work that depends on completion order.

| Version | Engine | GETs | Transferred bytes | Unused bytes | Peak charge |
|---|---|---:|---:|---:|---:|
| 7a624209 | P | 21,738 | 4,309,732,409 | 136,308,716 | 202,963,944 |
| 7a624209 | J | 23,877 | 4,244,143,628 | 3,531,503 | 740,916,509 |
| ee867b90 | P | 21,627 | 4,313,129,596 | 141,189,952 | 176,649,654 |
| ee867b90 | J | 24,550 | 4,136,955,310 | 21,891,227 | 627,487,532 |

Joined Top 100 dropped from 908 requests for 549.0 MB to 751 for
440.9 MB. It left 16,941,312 transferred bytes unused. Earlier it
consumed every input, including payloads that could no longer contribute
to the heap. LIKE now uses 6,412 requests across the eight cells, up
from 5,245, with almost the same total bytes. In particular, a dictionary
test that can exclude its codes waits for a separate read when the gate
cannot fund the adjacent bytes ahead.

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

## Paired runs

Joined won 33 of 56 comparisons by over 5%, tied 11 within 5% and lost
12 by over 5%. The target allows eight losses. The [summary](remote-summary.csv)
gives the before and after medians and unused bytes per cell. The earlier
medians are from 7a624209’s report (37 wins, 15 ties, four losses).
Compare only the two engines within a single session.
[Three alternating pairs](remote-paired.csv) ran through quiet.sh in
sessions capped at 108 seconds, with REMOTE_TIME and REMOTE_TRACE set
to 1. Both engines ran in one binary built with Ohm 1.100.0-18, defaults
and LTO off, 16 codegen units and raised glibc mmap and trim thresholds.

Local Parquet counts compare three alternating runs with eight workers
using join-counts on SF30 lineitem and the hits directory. Against the
[merged branch](remote-local.csv) (855658f7) LIKE on lineitem took 3,160
reads at the median against 3,152. Against [739daae1](remote-latest.csv)
it took 3,326 against 3,049. The other five medians met the read target.
