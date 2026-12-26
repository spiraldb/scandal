# Planner CPU on the joined scan

[Planner and owner requirements](../planner.md) · [Function samples](planstep-sites.csv) · [Query pairs](planstep.csv) · [Work by turn](planstep-turns.csv)

## Prediction and measurement

The control is 96a4f816, merging only 34f78057 into a8e3cca3. I expected placement and
recipe construction to dominate wide scans, and selection and splitting to dominate
selective filters. The following samples use exclusive thread CPU inside nested function
probes. Shares divide each function’s total by the sum across all probes, including
warmup and three repeats. Allocation counts are allocator calls
within those functions excluding instrumented callees. Clock and probe overhead make the
shares approximate, especially for small functions. Counts ran first, with one worker and
two local readers. The CPU probes ran through quiet.sh. All release builds use Ohm
1.100.0-18 with defaults disabled, LTO off and 16 codegen units.

| File and query | Function | CPU share | Allocations |
|---|---|---:|---:|
| hits Parquet full | collect | 9% | 26,460 |
| hits Parquet full | bind | 10% | 7,288 |
| hits Vortex full | collect | 16% | 12,495 |
| lineitem Parquet full | bind | 15% | 20,434 |
| lineitem Parquet full | push | 12% | 12,151 |
| lineitem Parquet full | Placed::new | 9% | 20,822 |
| lineitem Parquet full | fields including lazy format plans | 7% | 27,391 |
| lineitem Parquet LIKE | choose | 10% | 6,747 |
| lineitem Parquet LIKE | split | 6% | 7,595 |
| lineitem Vortex 1% | proof | 73% | 36 |
| lineitem Vortex 1% | choose | 3% | 63 |

The merge allocated both the node and frame in `Placed::new`. `Layout::bind` built
per-operation vectors for arguments and spans, then captured them in a closure.
`Layout::push` collected inputs and boxed an extra closure for counters. That last
allocation existed only in diagnostic builds. The merge executed 18,985 recipes
in the count pass, so roughly 19,000 of the apparent allocation savings come from
removing that probe. The new counters dispatch in the program itself. The wide
unit tests measure the path without that wrapper in either build.

The selective Vortex prediction assumed that small output implies little work per proof.
Two results actually carried 734 zones. A second probe isolated extraction of scalar
claims, construction and intersection of runs and predicate judgement. Reducing visits
to physical leaves alone cannot remove that floor.

## What is shared

The scan owns direct field bindings, guard paths, root splits, residuals and initial
expression identities. Placement resolves declarations at the first use of a physical
occurrence. Descendants can borrow the ancestor frame that actually holds a cell.
Each submitted program stores one list of existing plan nodes, arguments, inputs
and spans. Opens and decodes index that storage. The core can outlive the region,
so the list retains references to the format's plans. It allocates no new reference
counted wrapper or boxed function per ordinary leaf.

A direct pack has one result and a vector of input positions. Deferred arguments
subscribe by route and selection. A finished input can be wired while other inputs
wait. The planner wakes exactly the subscribers to a returning slot. A synchronous
hit also wakes its subscriber. The pack uses output order for assembly. An emitting
prefix keeps its request and result after a cut, releasing the rest of its walk.
The core still accepts Enter and Slots. Cut policy and worker scheduling are unchanged.

Under the planner-shape inventory the shared families contribute 14 query/data, 15
physical, 6 decision/output and 11 execution concepts. Lattice, Facts, Goal, Candidate,
Placed, Id, Slots and Layout bring the total to **54**, with 25 in the working vocabulary.
Scope and slot vectors replace Address. The recipe program's operations implement
the existing recipe concept. Route and Pending are aliases for the edge list and
consumer index. The ancestor link replaces a separately allocated frame on every
occurrence. Expression identities use copy on write in place of copying the interner.

## Work and correctness

A turn is one call to `Lattice::next`. The turn CSV groups equal tuples by frequency.
Leaves count newly placed and refined physical leaves. Visits count calls for discovery,
demand, prerequisites, release and lowering, including the direct leaf path. They exclude
iterations inside a call. Prices count `Standings::cost`, sets count union, intersection
and difference, and evals and emits count new slots. Allocations include growth and
lazy format callbacks during the call. The counters exclude initial binding, initial
placement, splitting regions, execution and individual zone comparisons. The function
CSV uses sample zero for warmup and assigns allocations to the innermost probed function.

| Twelve filters | Merge | Planner |
|---|---:|---:|
| Turns | 2,048 | 1,948 |
| Newly placed leaves | 871 | 871 |
| Visits | 13,520 | 9,257 |
| Byte quotes | 223 | 222 |
| Set operations | 1,136 | 1,134 |
| Allocations | 60,188 | 45,331 |

Across 24 scans visits fell from 48,312 to 34,919 and allocations from 307,793 to
161,032. On hits Parquet the most expensive description turn with no newly placed
leaves fell from 211 visits and 2,291 allocations to 105 visits and 1,319 allocations.
The turn that placed 105 leaves and wired the emit fell from 714 visits and 5,587
allocations to 483 visits and 769 allocations. On lineitem Parquet a typical
97-leaf turn made 235 allocations. The 105-field resident and deferred preparation
tests both require fewer than two allocations per field. The test delivering the last
of 105 deferred fields permits at most two visits. An unrelated open wakes no consumer
and allocates nothing. **The whole-file allocation target is unmet.** Allocations per
new leaf over full scans are 19.6 HP, 10.3 HV, 10.2 LP and 3.6 LV. That ratio includes
all the work between leaves. The 27,391 allocations in LP field construction alone
exceeded the budget for its 4,752 leaves in the control.

All 24 comparisons agree on results, requested range unions, read counts and bytes.
The counted HV sum ran 60 batches against two, with 62 versus four codec calls and
252 versus 20 recipes. Both runs read 263,472 bytes. Three further count pairs gave
60/60, 8/5 and 60/7 batches. The reduction estimate affects cuts in both builds.
LP LIKE used 1,417 recipes against 1,421 with the same 98 codec calls. Repeats gave
1,413/1,409, 1,409/1,409 and 1,417/1,417. The other 22 pairs matched on codec calls,
recipes and batches in the recorded pass.

## One-worker file measurements

H denotes hits_0, L denotes SF1 lineitem, P denotes Parquet and V denotes Vortex.
The joined worker has two local readers and 128 slots. Files are warm and the footer
resolved. `JOIN_WORKERS=1 SPANS=1 lattice FILE join-counts` with `planner-work`
precedes the CPU runs. Each file has a separate quiet.sh session capped at 108 seconds.
Each build alternates joined and present scans for three rounds after warmup.
All comparisons use the same session for both sides.

Plan CPU is median worker thread CPU inside `Lattice::next` from `join-profile` with
`join-counts`. Its share uses median process CPU from that profile. Query comparisons
use median process CPU from `join-time` without diagnostics. Positive changes cost more.
Treat differences under about 5% as noise. The CSV records nanoseconds.
Allocations come from the separate count pass.

| File | Query | Plan before µs | Plan now µs | Plan share | Query vs merge | vs present | Allocations before | Now |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| HP | full | 15766 | 9658 | 1.7% | -2.0% | -11.5% | 70671 | 18526 |
| HP | 1% | 1664 | 1329 | 9.6% | -4.0% | -1.9% | 2177 | 1326 |
| HP | 50% | 1819 | 1520 | 10.6% | -4.1% | -1.3% | 2185 | 1334 |
| HP | LIKE | 2336 | 2187 | 13.9% | -4.4% | +8.9% | 4125 | 3246 |
| HP | count | 10 | 14 | 17.4% | -20.5% | -36.8% | 25 | 25 |
| HP | sum | 1044 | 1106 | 14.0% | -5.2% | -30.6% | 1816 | 1587 |
| HV | full | 3344 | 1596 | 1.4% | +4.2% | -24.5% | 20284 | 3491 |
| HV | 1% | 528 | 443 | 6.4% | +3.6% | +1.0% | 497 | 286 |
| HV | 50% | 596 | 485 | 6.7% | +1.6% | -0.3% | 499 | 288 |
| HV | LIKE | 1363 | 1164 | 19.8% | -3.2% | -12.2% | 3085 | 2912 |
| HV | count | 11 | 11 | 15.6% | +5.0% | -34.5% | 26 | 26 |
| HV | sum | 921 | 858 | 7.6% | +2.6% | +5.6% | 2430 | 20835 |
| LP | full | 29892 | 22114 | 2.3% | -2.4% | -2.3% | 117354 | 48418 |
| LP | 1% | 385 | 294 | 16.1% | +0.3% | +7.6% | 607 | 446 |
| LP | 50% | 2384 | 1758 | 11.9% | +28.0% | +34.7% | 6180 | 4627 |
| LP | LIKE | 16538 | 14854 | 19.2% | +1.1% | +4.5% | 36669 | 28001 |
| LP | count | 17 | 11 | 14.0% | -1.7% | -83.7% | 25 | 25 |
| LP | sum | 8711 | 8150 | 7.3% | +5.5% | +17.2% | 23533 | 17226 |
| LV | full | 2817 | 1996 | 1.1% | +1.4% | -0.9% | 7633 | 2201 |
| LV | 1% | 811 | 769 | 51.7% | -9.5% | +15.6% | 303 | 216 |
| LV | 50% | 931 | 867 | 35.8% | -11.5% | +28.1% | 632 | 433 |
| LV | LIKE | 2009 | 1941 | 7.3% | +6.5% | -0.3% | 3229 | 2216 |
| LV | count | 12 | 12 | 17.1% | -21.9% | -74.3% | 26 | 26 |
| LV | sum | 2189 | 2220 | 4.3% | +4.7% | +5.5% | 3782 | 3315 |

## Remaining CPU

**Four of 24 queries meet 3%.** All four are full scans. Eleven of twelve filters
used at least 5% less planner CPU. Query CPU improved by more than 5% on two filters,
regressed on two, and stayed within noise on eight. The timed HV sum used two batches
in every round of both builds.

* **Lineitem Vortex 1%** spends 769 µs in the planner against a budget of about 45 µs.
  The scan only places two leaves. The two tables still supply 734 zone claims.
  The merge probes attributed 73% of planner samples to proof. Scalar bound extraction,
  run construction, intersection and judgement still scale with the zones in the live
  interval. Clipping the interval does little when most zones are live on arrival.
  The 50% filter has the same exposure.
* **Lineitem Parquet LIKE** still makes 1,204 turns, 7,590 visits and 144 byte quotes.
  Descriptions, evidence and opens can change the legal alternatives. The planner
  still rebuilds guard alternatives and can walk previously placed siblings when
  coverage changes. Only the direct pack has a dense list of unfinished arguments.
  The 100 ns allowance is a pricing heuristic. It has no independent
  calibration. Only one quote disappeared on the twelve filters.
* **Counts** make four turns and allocate 25 or 26 times for one scalar result.
  Even 11–14 µs for setup and delivery exceeds their budgets. **Grouped sums** still
  compare zone answers with exact arguments, bind reductions and account for coverage
  across batches. LP sum makes 469 turns and 439 quotes.
* **Live divisions** can still copy the placed walk and its offers. The planner still
  uses sparse lookup for work keys, subscribers and results. It shares the physical
  plans and root tests, but dynamic recipe binding, evidence changes and late
  declarations remain in regions. Slot publication and result handling also remain
  separate from the core's own key index.

The LP 50% query regression merits caution. In the paired diagnostics planner CPU
fell from 2,384 to 1,758 µs and process CPU fell from 15,790 to 13,907 µs. The
uninstrumented comparison in the table cost 28% more. A separate quiet.sh session
checked that query with build order reversed. Within that session the medians
were 16,263 and 17,429 µs (+7.2%). The embedded present control also moved from
14,421 to 17,307 µs (+20%). The magnitude is unstable. The same requested bytes,
26 codec calls and 25 batches do not explain the increase. LV LIKE and LP sum
also used more uninstrumented query CPU in the table.

## Checks

The 13 focused tests exercise first visits, allocations, deferred and staggered
descriptions, reuse, splitting, pricing, proof bounds and the lifetime of a submitted
prefix. The release library passed 449 tests including `a_chunk_that_describes_itself`.
The existing ordered zero-column lookahead test remains ignored. Allocation,
lattice review, list cuts, scaling and simulation tests passed in their normal modes.
Both 20,000-case mixed runs passed. Paged seeds 9342 and 13841 cover reuse of
finished inputs while other pages are outstanding. All 24 serial file replays
passed, including HV sum with two emits and eight decode slots. The five release
address tests ran through quiet.sh.

Core, Tokio device, 2,000 generated execution cases, 20,000 generated scans and
2,000 generated parallel scenarios each at 2, 8 and 32 workers passed.
Arrow, DuckDB, Lance, Parquet and Vortex passed the seam checks on Serial and
1, 2, 8 and 32 workers. No Loom run or independent review was performed.
