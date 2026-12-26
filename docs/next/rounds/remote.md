# Remote reads

The gate serves required reads and purchased evidence across regions before
it buys any page ahead. An offer carries a probability and borrows the
current scope’s lifetime. It creates no result, error dependency or decode.
The gate judges free slots, memory and exposed delay at issue. A later
consumer claims its exact portion of the range. Released unused bytes still
count against the scan’s allowance. [Planner](../planner.md) describes
page coverage and trailer learning.

A packed column counts against the ranked worker wave. Only structure
descriptions are exempt. A worker asks the frontier to recheck a changed
bound before resuming waiting recipes. It can discard a fully excluded
region. A partially excluded result can still reach the host, which checks
the current heap.

## Physical work

Across 56 checks both engines agreed on the results. The joined engine
transferred 114,964,467 fewer bytes than on 7a624209 and made 1,360 fewer
requests. The counts include real work that depends on completion order.

| Version | Engine | GETs | Transferred bytes | Unused bytes | Peak charge |
|---|---|---:|---:|---:|---:|
| 7a624209 | P | 21,738 | 4,309,732,409 | 136,308,716 | 202,963,944 |
| 7a624209 | J | 23,877 | 4,244,143,628 | 3,531,503 | 740,916,509 |
| 164e7dcd | P | 21,515 | 4,304,665,067 | 130,739,972 | 168,222,936 |
| 164e7dcd | J | 22,517 | 4,129,179,161 | 16,256,454 | 519,326,551 |

Joined Top 100 dropped from 908 requests for 549.0 MB to 738 for
434.4 MB. It left 13,020,995 transferred bytes unused. Earlier it
consumed every input, including payloads that could no longer contribute
to the heap. Across the eight LIKE cases, requests fell from
5,245 to 5,060. For grouped sum they fell from 5,175 to 4,169. On Vortex
the gate can join equally likely pages over small alignment gaps. It
charges the gaps to the waste allowance as soon as the request leaves.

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

Joined won 30 of 56 comparisons by over 5%, tied 18 within 5% and lost
eight by over 5%, exactly the maximum allowed. The [summary](remote-summary.csv)
gives the before and after medians and unused bytes per cell. The earlier
medians are from 7a624209’s report (37 wins, 15 ties, four losses).
Compare only the two engines within a single session.
[Three alternating pairs](remote-paired.csv) ran through quiet.sh in
sessions capped at 108 seconds, with REMOTE_TIME and REMOTE_TRACE set
to 1. Both engines ran in one binary built with Ohm 1.100.0-18, defaults
and LTO off, 16 codegen units and raised glibc mmap and trim thresholds.

The losses were Top 100 on both hits formats at both slot counts,
lineitem Parquet LIKE at 64, lineitem Parquet Full 4 and grouped sum at
256, and lineitem Vortex Full 4 at 256. The ranked limit reduces payloads
in flight. Its cost shows up most clearly on hits Vortex, where both
profiles took about 360 ms joined versus 219 ms present.

One timed run exceeded the 1 GiB nominal bank budget. Lineitem Parquet
Full 4 at 256 slots reached 1,081,902,280 charged bytes in round three.
The head can borrow for required work. The peak counter excludes host,
store and worker scratch memory and does not attribute the overage to
an individual allocation.

## Local Parquet

The [five alternating count pairs](remote-counts.csv) use eight workers,
`join-counts`, SF30 lineitem and the hits directory. Both binaries check
values against the present engine. The comparison uses the joined engine
on ngates/sn-join at 6d24941b and on this branch at 164e7dcd. All six
medians met the read target after our timing sessions finished.

| Data | Filter | Join reads | Branch reads | Join bytes | Branch bytes |
|---|---|---:|---:|---:|---:|
| Lineitem | LIKE | 3,058 | 3,024 | 101,234,357 | 101,233,981 |
| Lineitem | 1% | 19 | 18 | 398,647 | 471,979 |
| Lineitem | 50% | 737 | 736 | 16,723,070 | 16,745,307 |
| Hits | LIKE | 1,799 | 1,799 | 418,153,108 | 418,153,108 |
| Hits | 1% | 1,800 | 1,800 | 879,092,239 | 879,092,239 |
| Hits | 50% | 1,800 | 1,800 | 879,092,239 | 879,092,239 |

A strict per-run guarantee is unmet. Lineitem LIKE added 35 reads in
pair one and 50% added two in pair four. Link samples, evidence costs
and which requests can join vary with completion order. The lineitem
numeric filters also transferred more bytes at the median.

Earlier three-pair checks give the scale of the variation. On lineitem
LIKE against [the same commit](remote-headjoin.csv) while the simulated
timings were running, the medians were 3,072 and 3,245. Against
[the merged revision 855658f7](remote-local.csv) they were 3,185 and
3,192. Against [739daae1](remote-latest.csv) the median 1% read count
rose from 16 to 19. The remaining medians in those checks matched or
improved.

## Verification

The planner library passed 542 tests, including all 18 review tests.
The simulation passed 15. The core tests passed, including the judge at
20,000 generated scan and reference cases and 2,000 parallel cases each
at default, 2, 8 and 32 workers. All six Loom tests passed the log check.
Generated execution passed 2,000 cases. Parquet differential passed 19
tests on the final code with default sweep sizes. The earlier 2,000-case
Parquet sweeps and Vortex differential (16 tests) also passed before the
last scheduling changes. Existing ignores were one planner test, seven
simulation studies and one file-specific case in each format. No new
independent review was run.
