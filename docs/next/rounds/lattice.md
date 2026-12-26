# Planner CPU on whole tables

[Planner](../planner.md) · [Large scans and test results](join3.md) · [Counts and CPU samples](join3-scale.csv)

## Prediction and isolation

I expected rebuilding the source listing to dominate growth with file count.
I also expected some cost from unused schema fields and more contention as
workers shared the ledger. The core copied the listing outside the planner timer. The largest growing cost inside the timer was pricing all
the other regions’ live transfers under the scan gate.

The control is hits Parquet 1%, filtering WatchID and projecting RegionID.
The first 1, 10 and 100 files give 9, 90 and 900 groups. The width control
opens leaves 0, 6 and 8 of those same files. The other controls use all
105 columns. The worker control always uses the same 900 groups.
Counts preceded timings. Both builds use the same example harness and
Ohm release settings as [the paired scans](join3.md). One quiet session
contains both the merge of 96daddb3 and the changed planner. Each
configuration has a warmup and three samples alternating joined and
present. The unit is median summed worker CPU inside `Lattice::next` per
output group, including turns that resume work. This excludes setup,
core dispatch, splitting facts and running the recipes.

The `scandal-next-vortex` example `lattice` takes the hits Parquet directory,
`join-counts` or `join-profile`, and `one`. Both modes use the `join-counts`
feature. Set `JOIN_FILES` to the prefix length and `JOIN_WORKERS` to the
worker count. Set `JOIN_LEAVES=0,6,8` only for the three-column control.
The CSV labels the merged and current builds `pre` and `post`.

| Files | Columns | Workers | Groups | Merged µs/group | Current µs/group |
|---:|---:|---:|---:|---:|---:|
| 1 | 105 | 8 | 9 | 217.9 | 144.9 |
| 10 | 105 | 8 | 90 | 277.9 | 130.8 |
| 100 | 105 | 8 | 900 | 411.2 | 131.0 |
| 100 | 3 | 8 | 900 | 401.9 | 137.5 |
| 100 | 105 | 1 | 900 | 138.2 | 99.6 |
| 100 | 105 | 32 | 900 | 596.4 | 191.6 |

Every 900-group count returned 1,005,457 rows from 1,800 reads,
879,092,239 bytes and 1,800 codec calls. The new count used 8,136 recipes.
Cost no longer climbs steadily with file count. The width experiment does
not support unused fields as the main cause. Worker sensitivity remains.
**The 20–40 µs target is unmet even with one worker.**

## What grows

* A job copied 800 file names for eight scopes over a 100-file listing.
  It copies 100 now and shares the result until a scope changes the listing.
* One price snapshot copied 300 extents from 100 sources for one crossing
  range. It copies the one crossing extent now. A separate instrumented
  replay attributed 5, 232 and 302 ms of worker CPU to the original link
  snapshot at 1, 8 and 32 workers. These probes include measurement overhead.
* A spent map no longer causes a price snapshot for a forced test.
  Repricing the same occurrence 64 times used to spend two exploratory
  trials. Sampling the declaration keeps the trial decision stable.
* A filter on four groups of three leaves repeated 12 expression lookups
  after binding. It now repeats zero at both widths. Each root selection
  and its parts carry their bound IDs through the group and leaf runs.
* Sixteen dictionaries with the same code and value types used to split
  one predicate 32 times. The first matching split is shared. The residual
  keeps the physical input types and each region assigns its own part IDs.

The [work trace](join3-work.csv) uses `planner-work` with `join-counts`.
Both schema widths took 9,072 frontier turns for 900 groups. Eight workers
made 128,945 planner allocations with 105 columns and 128,577 with three.
The worker sweep held turns, leaves and evaluations fixed. At 1, 8 and 32
workers the number of price queries was 33, 36 and 62. Allocations rose
from 127,457 to 141,081 between the endpoints. The planner still revisits
the live selection, checks eligibility and builds layouts
as descriptions and exact results arrive. A live cut can detach a shared
slot index on mutation. The price snapshot still inspects local scope hits.
The worker comparison includes cache and scheduling effects. It does not
isolate a residual ledger lock cost.

## Proofs and scheduling

A zone table retains its original coordinates. Its runs and conclusions
survive cuts. Literal comparisons use the joint possibilities for less,
equal, greater, NaN and null. Unsupported predicates can still need a
scalar walk. Tightening a direct inequality searches an endpoint order
and removes newly excluded zones. Rank can inspect surviving endpoints.
A table bought to exclude candidates can pay for several later reads.
When a file has already been divided, each side can credit only its live
rows. No order hint alone buys bytes.

The inventory remains **54**. There are 14 shared query and data concepts,
15 physical, six decision and output, and 11 execution. Lattice, Facts,
Goal, Candidate, Placed, Id, Slots and Layout add eight.
