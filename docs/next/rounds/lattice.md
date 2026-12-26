# Planner CPU on the joined scan

[Planner and owner requirements](../planner.md)

## Prediction and control

I predicted 0.5 µs of thread CPU to compare 734 warm pairs of i32 bounds with
one threshold and write two packed masks. The hand loop took 1.48 µs median
over four sets of 100,000 iterations. It set 434 excluded and 285 passed bits.
The prediction allowed about two cycles per pair. Variable shifts and two
read-modify-writes to the same words make that optimistic. This measures
comparison and packing alone, excluding table access and conversion to row runs.

## Lineitem Parquet 50%

The original control (96a4f816) and a211f2c3 agree on 2,999,666 rows, the order
and extent of all 27 reads (618,813 bytes), 26 decodes, 336 recipes and 25 batches.
Four alternating pairs of the two saved Ohm builds ran in one quiet session
with a warmup and three measured repeats per process. Each process alternates
joined and present scans. Numbers below are process CPU medians in µs.

| Placement and allocator | Joined control | Joined a211f2c3 | Present control | Present a211f2c3 |
|---|---:|---:|---:|---:|
| Node 1, default | 18869 | 16283 | 16872 | 14633 |
| CPU 10, default | 15753 | 15690 | 14283 | 14387 |
| CPU 10, trimming off | 14048 | 13872 | 12570 | 12758 |

A cheaper planner should reduce total CPU if other work costs the same.
That assumption fails in decode. On CPU 10 the profiled planner fell from
2091 to 1830 µs while decode rose from 7011 to 7567 µs. With glibc trimming
off, decode was 5166 and 5222 µs. Present also moved from 7482 and 7629 to
5296 and 5269 µs. The joined to present CPU ratio in the default uninstrumented
pairs was 1.11 in both builds on node 1 and 1.10 in both on CPU 10.

A separate four-pair intervention on CPU 10 counted process faults including
file setup, warmup and both engines. With MALLOC_MMAP_THRESHOLD_=1000000000
and MALLOC_TRIM_THRESHOLD_=100000000000, median minor faults fell from 56,445
to 47,791 for the control and 55,221 to 47,812 for a211f2c3. No major faults.
This identifies allocator-sensitive decode cost shared by both engines.
The old 28% increase does not reproduce as a planner effect. There are no
per-sample fault counts for that historical run, so its exact attribution
remains uncertain.

## Proofs and divisions

Each occurrence shares the result of evaluating a conjunct on a table.
The map stays in its own coordinates. The planner turns the excluded and
passed zone masks into row runs once, then clips those runs to each region.
For two maps on one field it also needs the possible relations to the
literal. A page maximum and a row-group minimum can jointly force equality.
Disjoint bounds on a slice containing only nulls are legal, so the planner
keeps less, equal, greater, NaN and null separate until the intersection.

The direct Top-N inequality keeps the surviving endpoints in order. Each
tightening searches that order and removes its new suffix. Turning those
new exclusions into runs and merging them with earlier exclusions still
costs work. Ranking a region can look up individual surviving endpoints.
Unsupported expressions use the scalar judge. This includes LIKE, which
can still cost a full walk of the map. Aggregate answers require separate
proofs of attainment and visibility.

A live split shares the placed columns, candidates, declarations and indexes.
The two children have distinct selections. A second division of fixed leaves
reuses the crossing decision. This removes copying proportional to map size
and column count from the transfer of planner state. Searching for a common
page end, declaring new crossings and detaching a changed index can still
scale with width. Splitting a list of stretches can move its prefix. Closing
a prefix still retires completed scopes.

The inventory is **54**. There are 14 shared query/data concepts, 15 physical,
6 decision/output and 11 execution. Lattice, Facts, Goal, Candidate, Placed,
Id, Slots and Layout add eight. The working vocabulary is 25. The table
result and endpoint order live in the existing Runs and Conclusion.

## Physical work

[Work counts](zones-counts.csv) compare a211f2c3 with this tree on warm local
files using one worker and two readers. HP and HV are ClickBench hits_0,
LP and LV are SF1 lineitem. P denotes Parquet and V denotes Vortex.
The file check compares each result with the present reader. All 24 pairs
agree on result cardinality, number of reads, bytes and the union of byte
ranges. Ordered ranges differ for HP 1%, HP 50%, LP LIKE and HV sum.
LP LIKE issued 1,417 recipes against 1,421. HV sum chose six batches and
eight decodes against two batches and four decodes. Its cuts are adaptive.

A turn counts a call to Lattice::next. Visits count discovery, demand,
prerequisites, release and lowering. Prices count calls to Standings::cost.
Sets count row unions, intersections and differences. Allocations include
growth and format callbacks during a turn. Separate execution, initial
binding and division are outside those counts. LV 1% still uses 12 turns,
two leaves and seven quotes. Building and combining the map results raised
row operations from 22 to 41 and allocations from 216 to 297.

## The 20 queries above 3% in the control

[CPU samples](zones-cpu.csv) · [All functions and floors](zones-sites.csv)

All builds use Ohm 1.100.0-18 with defaults disabled, release, LTO off and
16 codegen units. Counts precede timing. Each file has its own quiet.sh
session. In the unpinned diagnostic the unchanged reader moved by 44% on
LV 1%. For the table below the worker and both local readers share CPU 10.
This controls placement and changes overlap. Each query has three pairs of
processes reversing order in the middle pair. Each process alternates the
joined and present readers after warmup. The CSV numbers the nine samples
in execution order per build and mode.

Planner columns are median thread CPU in µs from join-profile. Share divides
current planner CPU by median profiled process CPU. Budget is 3% of the
latter. The two changes use median process CPU from separate join-time
processes without probes, paired within that session. Treat changes below
5% as noise. The present column measures drift in the unchanged reader.

The last column lists the three largest current functions by median exclusive
thread CPU, with their **observed floor in µs**. This is the smallest total
in three repeats after warmup in a separate nested probe run. The function
CSV includes calls, allocations, each exclusive sample and minimum average
ns per call for every active site. The floor includes probe overhead, especially
the clocks of instrumented children. It is specific to this implementation and
the sampled cuts. It can exceed the corresponding unprobed time. Do not sum
these values to estimate planner CPU. A cut itself runs outside next.

| File | Query | a211f2c3 | Current | Share | Budget | Joined Δ | Present Δ | Function floors |
|---|---|---:|---:|---:|---:|---:|---:|---|
| LV | 1% | 1384.7 | 279.6 | 24.8% | 33.9 | -53.4% | -10.9% | masks 115.4, advance 78.6, next 58.8 |
| LV | 50% | 1617.2 | 636.1 | 17.6% | 108.4 | -28.6% | -8.7% | next 264.9, advance 183.1, masks 134.5 |
| LV | LIKE | 2796.0 | 2887.8 | 8.8% | 981.0 | -2.6% | -3.4% | advance 686.2, rows.learn 567.3, split 545.8 |
| LV | count | 18.7 | 23.2 | 19.1% | 3.6 | -4.3% | -3.5% | next 17.4, advance 17.5, name 3.5 |
| LV | sum | 3996.0 | 3975.1 | 4.6% | 2591.9 | -2.8% | -4.4% | cover 1230.9, advance 735.2, next 487.3 |
| LP | 1% | 315.7 | 342.8 | 18.5% | 55.6 | +4.0% | +6.4% | advance 152.0, masks 103.6, next 96.5 |
| LP | 50% | 2415.8 | 2970.5 | 12.4% | 718.4 | -17.8% | -7.8% | advance 649.2, next 553.6, project 463.8 |
| LP | LIKE | 23714.0 | 22713.8 | 20.7% | 3286.7 | -16.0% | +1.7% | advance 10479.6, next 6101.8, choose 5332.5 |
| LP | count | 16.3 | 11.9 | 17.2% | 2.1 | +14.4% | -35.5% | next 17.9, advance 16.2, name 3.7 |
| LP | sum | 8847.8 | 9050.5 | 6.9% | 3950.2 | +9.5% | -1.0% | advance 3150.7, choose 1746.9, demand 1662.5 |
| HV | 1% | 430.1 | 533.1 | 5.7% | 282.9 | -0.8% | +12.9% | advance 110.9, masks 56.9, next 52.0 |
| HV | 50% | 419.0 | 408.0 | 5.8% | 210.1 | -15.3% | -1.4% | advance 109.6, masks 56.6, boundary 50.8 |
| HV | LIKE | 1126.5 | 1180.0 | 20.8% | 170.4 | -0.7% | +0.8% | scalar 550.5, advance 123.9, proof 84.6 |
| HV | count | 11.5 | 10.3 | 19.5% | 1.6 | -2.2% | -5.9% | next 10.7, advance 9.3, name 2.4 |
| HV | sum | 796.6 | 794.7 | 5.9% | 406.5 | -4.6% | -6.1% | cover 902.1, advance 156.1, next 95.3 |
| HP | 1% | 1109.6 | 1164.3 | 9.3% | 376.8 | +5.8% | +9.1% | advance 539.3, next 384.2, choose 182.4 |
| HP | 50% | 1218.5 | 1316.7 | 9.6% | 411.6 | +3.6% | +2.4% | advance 642.4, next 394.6, choose 204.4 |
| HP | LIKE | 1988.6 | 1990.1 | 13.8% | 432.6 | -0.5% | +1.7% | advance 777.3, next 465.2, split 379.8 |
| HP | count | 10.2 | 11.1 | 19.6% | 1.7 | -3.9% | -15.2% | next 11.0, advance 8.3, name 2.4 |
| HP | sum | 850.4 | 913.5 | 13.5% | 203.1 | +6.9% | 0.0% | advance 312.0, next 209.8, choose 155.6 |

**All 20 remain above 3%.** Only HV sum changed batch counts among the timed
samples. Its profiled cuts gave two to six batches. Restricting the comparison
to two batches gives 788 and 770 µs of planner CPU (medians rounded to µs).
The separate function run used six, five and six batches. The cuts explain why
its cover floor alone can exceed the two-batch total.

On LV 1% the planner fell about 80%. The uninstrumented joined CPU fell from
2,277 to 1,061 µs, with the median joined/present ratio falling from 1.10 to
0.60. The comparable LV 50% ratios were 1.14 and 0.81. The smaller maps
show no consistent planner gain. HP and LP sums cost 6.9% and 9.5% more query
CPU, respectively. No savings are assumed for them.

LP 50% still has 25 batches in every sample. The new profile shows higher
planner CPU and decode moving from 6,805 to 9,756 µs. Uninstrumented joined
CPU moved in the other direction, from 22,540 to 18,535 µs, while present
also fell. This remains an unreliable query for attributing CPU to planner
changes. The measured work is stable, including the order of the reads.

### What each function still does

* **masks** builds typed comparisons, accounts for validity and exceptional
  values and builds runs. Two calls on LV 1% allocated 101 times and took at
  least 115 µs. The hand loop omits all of that setup and the extra relation
  masks used for joint proofs. **Rows::learn** still intersects results with
  open rows. **scalar** on HV LIKE made 2,233 allocations in three calls.
* **next** names slots, receives completions and dispatches each turn.
  **advance** finds the live interval, checks coverage and chooses what can
  proceed. Together they still run four and two times respectively for one
  scalar count. Even the cheapest count has a budget below 4 µs.
* **choose** compares the outstanding alternatives. **demand** walks their
  required transfers. LP sum made 210 choices and 1,472 demand calls in
  each repeat. LP LIKE took 1,192–1,214 turns and 546–557 choices.
* **boundary** checks the candidate batch against physical ends. **project**
  wires covered fields and deferred inputs, 50 calls for 25 LP half batches.
  **split** binds expression fragments, including 18 splits and 963 allocator
  calls for HP LIKE. This is expression splitting, distinct from region cuts.
* **cover** checks visibility, complete coverage and aggregate answers against
  exact work. LV sum made 31 calls and 1,968 allocations per repeat.
  **cut** transfers ownership outside the planner timer. The one-worker
  samples include prefix retirement. The live-division tests check sharing
  directly, including a 256-column placement and a repeated division.

## Checks

The release library passed 454 tests with the existing ordered zero-column
lookahead test ignored. The new differential compares both decisions to
the scalar judge on single and overlapping maps, with missing and inexact
bounds, nulls, signed zeros, infinities, NaNs in total, IEEE and canonical
orders and truncated UTF-8. Separate checks cover joint page and row-group
facts in either order, 81 successive thresholds, ranking, clear flags and
one map evaluated once across eight pieces.

Allocation, lattice review, list cuts, simulation and scaling passed in their
normal modes. Both 20,000-case mixed runs passed with and without pages.
All 24 serial replays passed against the selected-row control. The serial
HV sum used two emits and eight decode slots. Core, Tokio device, 2,000
generated execution cases, 20,000 generated scans and 2,000 generated parallel
cases each at 2, 8 and 32 workers passed. Arrow, DuckDB, Lance, Parquet and
Vortex passed their seam checks on Serial and 1, 2, 8 and 32 workers.
The five release address checks passed under quiet.sh. No Loom run or
independent architectural review was performed.
