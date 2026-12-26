# Remote reads

**Joined was over 5% faster in 37 of 56 pairs, within 5% in 15 and over
5% slower in four.** Peak joined charge was 900,541,023 bytes (901 MB,
83.9% of 1 GiB) on lineitem Parquet Full 4 at 256 slots. Charge excludes
worker scratch, host and store memory.

## Work and correctness

All 56 [checks before timing](remote-checks.csv) agreed. Full 4 checked
row totals, filters checked ordered values, aggregates checked merged
states and Top 100 checked the keys. Across these runs the joined engine
made 22,328 GETs for 4.23 GB and used 26.9 s of process CPU. The present
engine made 21,687 GETs for 4.29 GB and used 25.6 s of process CPU.
Joined peak charge in these checks was 878 MB.

I expected COUNT to issue 20 cold trailers together, later files to learn
from a short suffix, and Vortex filters to gain from overlapping segment
and output requests. The target was at most eight losses over 5% in 56
comparisons and a peak charge within 1 GiB.

## Simulated object storage

Cells show **present / joined** median milliseconds. Bold cells are losses
over 5% using unrounded medians. Compare only within a cell.
[Three alternating pairs per cell](remote-paired.csv) include request
counts, transfer bytes, process CPU, first output, peak charge, queue
states and active bytes by wall-time tenth. Engine P is present and J is
joined.

| Data | Query | 64 slots | 256 slots |
|---|---|---:|---:|
| HP | Full 4 | 549 / 521 | 375 / 332 |
| HP | 1% | 481 / 385 | 442 / 279 |
| HP | 50% | 460 / 386 | 440 / 280 |
| HP | LIKE | 520 / 459 | 552 / 459 |
| HP | Grouped sum | 453 / 360 | 366 / 301 |
| HP | Top 100 | 276 / 277 | 277 / 276 |
| HP | Count | 234 / 234 | 234 / 233 |
| HV | Full 4 | 389 / 380 | 314 / 278 |
| HV | 1% | 455 / 411 | 455 / 299 |
| HV | 50% | 470 / 399 | 418 / 300 |
| HV | LIKE | 384 / 360 | 384 / 303 |
| HV | Grouped sum | **311 / 338** | 310 / 268 |
| HV | Top 100 | 387 / 322 | **219 / 322** |
| HV | Count | 97 / 64 | 128 / 64 |
| LP | Full 4 | 1453 / 1438 | **571 / 675** |
| LP | 1% | 161 / 69 | 160 / 70 |
| LP | 50% | 388 / 358 | 313 / 266 |
| LP | LIKE | 969 / 852 | 535 / 477 |
| LP | Grouped sum | 845 / 818 | **438 / 511** |
| LP | Top 100 | 134 / 100 | 134 / 100 |
| LP | Count | 137 / 34 | 136 / 34 |
| LV | Full 4 | 657 / 399 | 421 / 439 |
| LV | 1% | 202 / 203 | 234 / 203 |
| LV | 50% | 203 / 204 | 202 / 203 |
| LV | LIKE | 486 / 445 | 498 / 405 |
| LV | Grouped sum | 362 / 355 | 308 / 257 |
| LV | Top 100 | 202 / 203 | 202 / 203 |
| LV | Count | 236 / 202 | 204 / 202 |

## Where time goes

Every joined COUNT started all 20 trailers within 0.7 ms of each other.
Hits Parquet needed two rounds and 40 GETs, hits Vortex 22 GETs and
both lineitem formats 20 GETs. A single delayed trailer can still
determine when the result arrives.

| Joined share of elapsed time | 64 slots | 256 slots |
|---|---:|---:|
| Partial queue | 30.3% | 38.8% |
| Metadata only | 20.3% | 22.0% |
| Full queue | 23.1% | 6.3% |
| Delayed requests only | 24.6% | 30.9% |
| No active GET | 1.8% | 2.0% |

Each run has equal weight. A delayed request is in the extra 170 ms of
latency. Delayed-only takes precedence over metadata-only, then full,
partial and empty. CPU work can overlap all five states.

On hits Vortex LIKE at 256 slots the joined median was 232 GETs for
61.4 MB, versus 142 for 61.4 MB on present. In round one on file 2,
the first data GET finished at 99 ms. The next 27 started together at
101 ms. The median longest chain of disjoint GETs per file was four
for joined and five for present.

The ranked wave still costs trips. On hits Vortex Top 100 at 256 slots
the median longest chain was six for joined and three for present.
In round one file 19's trailer landed at 31 ms, but the final 1 MB
request only started at 280 ms. On lineitem Vortex Top 100 both profiles
were within 5%, though joined still delivered over 2.6 million candidates
to the heap in the median run.

Grouped sum still made more GETs at nearly equal bytes on hits Vortex
at 64 slots (140 vs 116) and lineitem Parquet at 256 (1,747 vs 1,260).
Lineitem Parquet Full 4 at 256 cost both sides 2,500 GETs. Joined averaged
126 active connections versus 145 for present and had a median longest
chain of six versus three.

## What can overlap

* Every output can expose the next directory entry before the current footer
  lands. A chosen reduction still owns its coverage and running extrema.
  The last address owns the scalar identity when the selection is empty.
* Parquet and Vortex now declare a trailer. Ordinary spans require exact
  inputs. A trailer parser accepts a wider suffix of the same object. The
  lattice learns the largest contiguous extension requested so far in the scan
  and caps it at the file length. The three-file regression takes four GETs
  instead of six. Twenty cold trailers issued together have no history to use.
* When device slots remain after queued requests, a common physical end
  lets the next segment proceed independently. Where boundaries disagree,
  the planner can request bytes across segments, including dictionary codes
  and entries. It compares the expected waste beyond the chosen recipe with
  the exposed round trip on surviving batches. A cold guard starts with
  equal odds of excluding a batch and keeping some rows.
* The new Fetch operation needs a byte key and a lifetime. It uses an existing
  cell slot to hold the ranges without parsing them. A covered open can reuse
  the pins. Neither a speculative read nor a failed description decides the
  query. Child-local names wait for the layout that declares them.
* Ranked scans count pending outputs against the worker wave. A job waiting
  for structure alone cannot tighten the host bound. File minima derived
  from resident footer inputs can rank the work before the first bound.
  Ranking alone never pays for an extra read.

## Reproduction

H uses hits files 0–19 (20 million rows). L uses SF10 lineitem parts 00–15
plus 00, 05, 10 and 15 under distinct keys (74,986,247 rows), with key
bounds 375000 and 30000000. P in a data label means Parquet, V means Vortex.
Full 4 reads WatchID, CounterID, RegionID and UserID on hits and orderkey,
returnflag, linenumber and shipmode on lineitem. LIKE uses SearchPhrase
matching `%a%` or shipmode matching `%AIR%`.

The `lattice` example with feature `remote` takes a list and `remote-64` or
`remote-256`. Both engines share the same simulated in-memory store. Eight
workers, two Tokio threads, cold files and default link estimates. GETs
take 30 ms plus transfer, with a deterministic 1% taking 200 ms plus
transfer. Each connection gets up to 100 MB/s and the link gets 2 GB/s.
Each session ran three alternating pairs per query through `quiet.sh`
with a 108-second timeout, `REMOTE_TIME=1` and `REMOTE_TRACE=1`.
Both sides used the same binary at 4b9aef49, Ohm 1.100.0-18 with defaults
and LTO off, 16 codegen units and raised glibc mmap and trim thresholds.
Only the two remote profiles were timed.

## Verification

The planner library passed 494 tests and simulation passed 15. Parquet
differential passed 18 with 2,000 generated cases per configured sweep.
The core judge passed all 14 tests with `SCENARIO_CASES=5000`. The
2,000-case generated execution check also passed. The usual five planner
ignores (four List cases and zero-column lookahead), seven simulation
studies and one file-specific Parquet test were skipped. No independent
architectural review or Loom run was performed.
