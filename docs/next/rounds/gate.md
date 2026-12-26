# Prices and credit on ngates/sn-gate

The standalone merge is `32cf52f9`. The measured revision is `7e239295`.
The ledger now takes one writer lock per measured region. Fewer bank
locks did not remove the cost of running more workers. Binding, cuts,
issue, host polls and lease handoffs still use the scan gate.

The merge keeps the independent asked slots and binds crossing inputs once.
A sole user skips notice and claim. Both children borrow the file listing.
The scan now uses the split host and owner. The adapter takes submissions
at the bank and the benchmark uses the new footer loader.

Before changing prices, two planner visits acquired the ledger twice.
A four-row observation had already moved the prior from .5 to .1 before
either side of a cut closed. Preparing a second alternative in a turn
reentered the gate and read a changed memory share. The credit test saw
zero reserved bytes at the first recipe and admission repeated the bank
lock for one exit.

## Prices

Publish the paid union only for sources whose extent membership changed.
Dispatch captures link after cover, worker share and those immutable ranges.
Prepare intersects the paid spans with proposed reads and unions them with
local hits and device edges. Each turn borrows the published rates. Its
observations move to the prefix on division. Both drivers fold them after
Close outside the gate and reject obsolete predicate generations. Trials
still use the occurrence. The original priors and the present engine's
synchronous ledger stay in place. The new planner tests and the full
library passed (529 passed, one ignored).

## Credit

One lazy bank guard per exchange supplies the slot and byte sample. Issue
and a grant decrement that sample before admission decides whom to wake.
An idle poll can still skip the bank. The observer sees the sample after
the bank unlocks. A try-lock in the observer caught the first version
holding the bank while calling the host.

A running lease reserves the smoothed region weight (64 KiB floor) capped by
worker share and available bytes. Exact charges point to the step's local
return counter. A More settles spare bytes and keeps that return path
until the step ends. Parking closes it and a single-region lease can
reuse it on resume. No parked job holds spare bytes. Slots that outlive
the lease and physical backings refund the atomic balance on last drop.
The swap that closes local returns follows any debt draw. A Loom model
races the last alias with that swap. Oversized recipes reconcile at the
gate before more recipes. The limit remains soft.

The exit test covers one or 105 values, normal close, format error,
unwind, More, cancellation and a successful landing after cancellation.
A separate test caught individual private refunds after More. The core
suite with counters, the seven Loom models and 2,000 generated execution
cases passed during development.

One small result left an estimate of seven bytes. With 105 two-byte
values in the following region, the engine repeatedly ran out of credit
despite spare memory. Keeping the cold estimate as a floor fixes that
regression. A grant can still run short when the worker share is small
or the recipe returns a larger value than estimated.

## Failure handling

The 20,000-case run found two failures beyond the default judge range.
Scan seed 16340 kept an error alive for a later slot. Reference seed
10272 retained an extra unit of value weight. In both drivers an earlier
missing range hid an already failed range. After the inputs settle, a
maker now sees that failure even while another range is pending. A
private wait still allows the device to refill after a dropped read
without waking a worker just for the partial landing. Both seeds run in
both drivers as a permanent regression.

## Physical work first

Warm Parquet plans, ordered results, two local readers and idle helpers,
128 slots, 1 GiB. The present engine and the joined engine ran in one
process. All nine `join-counts` comparisons passed ordered value checks.
Each pair below gives present / joined. Reads, bytes and calls are totals.

| Data | Workers | Rows | Reads | Bytes | Codec calls | Recipes |
|---|---:|---:|---:|---:|---:|---:|
| Lineitem LIKE | 1 | 51,428,430 | 3,128 / 3,028 | 101,239,015 / 101,233,993 | 2,930 / 2,930 | 33,883 / 33,874 |
| Lineitem LIKE | 8 | 51,428,430 | 3,141 / 3,094 | 101,239,167 / 101,237,621 | 2,930 / 2,930 | 33,891 / 33,957 |
| Lineitem LIKE | 32 | 51,428,430 | 3,259 / 3,101 | 101,247,235 / 101,238,707 | 2,930 / 2,930 | 33,995 / 34,012 |
| Hits 1% | 8 | 1,005,457 | 1,800 / 1,800 | 879,092,239 / 879,092,239 | 1,800 / 1,800 | 8,200 / 7,454 |
| Hits 50% | 8 | 49,964,611 | 1,800 / 1,800 | 879,092,239 / 879,092,239 | 1,800 / 1,800 | 8,200 / 7,478 |
| Hits LIKE | 8 | 1,138,479 | 1,799 / 1,799 | 418,153,108 / 418,153,108 | 1,799 / 1,798 | 9,996 / 10,096 |
| Hits 1% | 32 | 1,005,457 | 1,800 / 1,800 | 879,092,239 / 879,092,239 | 1,800 / 1,800 | 8,200 / 7,496 |
| Hits 50% | 32 | 49,964,611 | 1,800 / 1,800 | 879,092,239 / 879,092,239 | 1,800 / 1,800 | 8,200 / 7,336 |
| Hits LIKE | 32 | 1,138,479 | 1,799 / 1,799 | 418,153,108 / 418,153,108 | 1,799 / 1,798 | 9,996 / 10,195 |

Hits LIKE saved one codec call with identical physical reads and bytes.
Lineitem used fewer reads than present here, with less than 0.01%
difference in bytes. Adaptive trials vary between runs.

## Synchronization and planner CPU

[Design baseline](../private.md) at `855658f7` → measured revision.
Normalize totals including ancestors by 1,465 groups for SF30 lineitem
and 900 for the 100 ClickBench files. The planner column is summed worker
thread CPU in microseconds per group, including the close fold.

| Data | Workers | Scan gate | Bank | Ledger | Planner µs |
|---|---:|---:|---:|---:|---:|
| Lineitem LIKE | 1 | 18.39 → 19.40 | 59.32 → 12.25 | 15.00 → 1.00 | 195 → 190.0 |
| Lineitem LIKE | 8 | 14.33 → 16.34 | 73.62 → 12.68 | 15.37 → 1.00 | 257 → 291.3 |
| Lineitem LIKE | 32 | 13.60 → 16.46 | 75.27 → 12.97 | 16.02 → 1.00 | 332 → 349.1 |
| Hits 1% | 8 | 13.13 → 18.25 | 49.47 → 18.12 | 8.01 → 1.00 | 126 → 151.1 |

For counts only, temporary atomic counters bracketed the joined measurement.
Count Gate::enter, engine::lock minus Gate::enter, and Published::update.
The latter counts writes outside next. These are mutex acquisitions,
excluding local atomic returns and the separate slot locks. The design
used LLVM instrumentation. Both methods perturb scheduling. The CPU runs
used neither probe. Treat baseline CPU as context from a different session.

Built both sides using Ohm 1.100.0-18, defaults disabled, release with
LTO off and 16 codegen units. The lattice example used `join-counts`
for physical work and a separate uninstrumented `join-profile` run with
the same feature for column 16. No idle observer. Timing used
`JOIN_WARM=1`, raised glibc thresholds and three alternating pairs inside
each node 1 `quiet.sh` session, capped at 105 seconds. The local CSVs and
runner are under `/mnt/nvme/sn/bench/sn-gate` with the final prefix.

## Paired timing

One `join-time` session, release without the counting feature. Each cell
shows median present / joined seconds and the percentage change from
present. CPU is process CPU across all threads. The two worker counts are
paired separately. A difference under about 5% would be indistinguishable.

| Data | Workers | CPU seconds | Wall seconds |
|---|---:|---:|---:|
| Lineitem LIKE | 8 | 2.469 / 2.751 (+11.4%) | 0.298 / 0.374 (+25.6%) |
| Lineitem LIKE | 32 | 2.996 / 3.225 (+7.7%) | 0.220 / 0.381 (+73.1%) |
| Hits 1% | 8 | 1.961 / 2.130 (+8.6%) | 0.203 / 0.234 (+15.6%) |
| Hits 1% | 32 | 2.364 / 2.491 (+5.4%) | 0.210 / 0.230 (+9.3%) |
| Hits 50% | 8 | 1.853 / 2.147 (+15.9%) | 0.191 / 0.236 (+23.4%) |
| Hits 50% | 32 | 2.406 / 2.575 (+7.1%) | 0.207 / 0.241 (+16.1%) |
| Hits LIKE | 8 | 3.346 / 3.544 (+5.9%) | 0.396 / 0.432 (+8.9%) |
| Hits LIKE | 32 | 4.107 / 4.378 (+6.6%) | 0.289 / 0.314 (+8.5%) |

## Decision

All eight pairs took more wall time on the joined engine. The clearest
case is lineitem LIKE at 32 workers. The joined engine did the same
codec work and used 7.7% more CPU but took 73% longer. There is still a
gap in how much work runs concurrently. Even within the joined planner
the CPU per group rises from 190 to 349 µs at essentially fixed work.

The lock reductions alone do not meet the design's predictions. The
scan gate still sees 16–18 entries per group at the two target points.
The counts support measuring the proposed combined exchange and local
binding next. They do not isolate slot publication as the cause. Count
debt reconciliations and costs of placement, allocations and clocks
separately before assigning the gap to any one mechanism. These pairs
compare against the present engine. They do not estimate the isolated
speedup from either patch. None of the other design steps was implemented.

## Verification

The merge passed core with the default judge, Loom, the planner library,
DataFusion and the DuckDB adapter build. Nine adapter device tests also
passed. On the final code the core suite with counters passed, followed
by 20,000 scan and 20,000 reference scenarios and 2,000 parallel scenarios
at each of 2, 8 and 32 workers. Seven Loom models passed including the
last-alias race. The planner library passed 529 tests, Parquet differential
19, and generated execution all 6,250 variants from 2,000 seeds.
DataFusion and the adapter build passed again.

Existing ignored tests stayed ignored. They cover two core measurements,
the planner's ordered lookahead for finished empty projections, and a
Parquet check requiring a specific external file, field and midpoint.
