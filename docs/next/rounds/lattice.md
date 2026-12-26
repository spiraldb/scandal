# Lattice on the joined scan

[Planner and owner requirements](../planner.md) · [Query pairs](planstep.csv) · [Work by turn](planstep-turns.csv)

## Vocabulary

Using the planner-shape inventory, query/data contributes 14, physical 15, decision/output 6 and execution 11.
The planner uses Lattice, Facts, Goal, Candidate, Placed, Id, Address, Slots and Layout.
Eight are local and Placed comes from the seam. That makes 55 concepts and 26 in the working
vocabulary, compared with 60 and 31 at ab30152f. Enum variants count with their type.
Frame is the existing declaration scope within placement. Diagnostic counters are outside the inventory.
The review’s implementation boundary on this branch grew from 2,511 to 2,610 lines, excluding
the diagnostics module and tests. The pending consumer index and decision counters add code.
The core still receives Enter and Slots. The cut policy and inter-region scheduler are unchanged.

## Evidence and work

The three-page trace proves the first guard everywhere. The second guard passes the first page,
rejects the middle page and needs an exact test on the last. The first code page starts before
that test. Only the two survivors on the last page need more codes. Assembly reuses the two pieces.
A separate deferred-read test holds the entries back if the first page shares a leaf with undecided rows.
A partial test leaves every untested live row outstanding.

Each record in the turn table is a distinct observed combination with its frequency.
A turn is one call to `Lattice::next`. Leaves count newly placed or refined physical leaves.
Visits count calls for discovery, demand, prerequisite checks, release and expression lowering.
Prices count calls to `Standings::cost`. Set operations count intersections, differences and unions.
Allocations count worker allocator requests during the call, including growth. Eval and emit counts
are new recipe slots. These counters exclude binding, initial placement, split, core execution,
individual zone comparisons and iterations inside a visit. Summing frequencies gives the turn count.
The raw stream comes from `JOIN_WORKERS=1 SPANS=1 lattice FILE join-counts` with `planner-work` enabled.

With 128 outstanding packed pages, returning one description places one leaf and follows its route
without rediscovering the siblings. The guard for a group fitting the batch and limit can reject
before placing output-only fields. A whole dense test adopts its selection, and a proved prefix costs
zero set operations as the batch moves. A forced guard with an unusable dictionary or refinement
makes zero byte quotes. A three-argument emit with one resident statistics alternative quotes the
whole input and the remainder once each.

## One-worker file measurements

H denotes hits_0, L denotes SF1 lineitem, P denotes Parquet and V denotes Vortex.
The two builds are ngates/sn-join at ab30152f and this worktree. Each includes the present scan
as a control. The joined scan uses one worker, two local readers and 128 slots. Warm files,
footer resolved. Both builds used Ohm 1.100.0-18 release with defaults and LTO off and 16 codegen units.
Counts preceded CPU measurements. Each file’s builds ran together under quiet.sh, with a warmup
and three alternating present/joined pairs per build. No comparisons between sessions.

Query CPU is median process CPU from `join-time` without diagnostics. Plan CPU is median worker
thread CPU inside `Lattice::next` from `join-profile` with `join-counts`. The percentage uses
the median process CPU in that same profile. It excludes binding, split and the rest of core scheduling.
The raw pairs are in nanoseconds. Treat changes under about 5% as noise. Count queries are especially short.
The table gives planner CPU in microseconds, its share, and uninstrumented joined query CPU changes.
Positive changes cost more CPU.

| File | Query | Plan before | Plan now | Share | vs join | vs present |
|---|---|---:|---:|---:|---:|---:|
| HP | full | 12065 | 13886 | 2.6% | +5.9% | -6.1% |
| HP | 1% | 1745 | 1258 | 10.6% | +4.9% | +9.8% |
| HP | 50% | 1871 | 1362 | 11.2% | +4.4% | +11.6% |
| HP | LIKE | 2258 | 1856 | 13.5% | +2.1% | +17.0% |
| HP | count | 9 | 10 | 11.2% | -3.3% | -36.0% |
| HP | sum | 748 | 813 | 12.0% | +7.2% | -27.4% |
| HV | full | 2855 | 2970 | 2.5% | +2.2% | -29.1% |
| HV | 1% | 776 | 394 | 6.6% | -1.3% | +0.1% |
| HV | 50% | 799 | 562 | 7.4% | -5.1% | -1.1% |
| HV | LIKE | 1536 | 1256 | 20.6% | -7.5% | -11.8% |
| HV | count | 10 | 14 | 17.0% | -7.9% | -36.2% |
| HV | sum | 635 | 792 | 7.2% | +0.2% | +4.9% |
| LP | full | 18962 | 21678 | 2.3% | -5.1% | -1.9% |
| LP | 1% | 318 | 296 | 16.9% | -5.3% | +18.7% |
| LP | 50% | 2087 | 1912 | 13.2% | -6.7% | +11.4% |
| LP | LIKE | 18334 | 15148 | 20.2% | -2.2% | +5.5% |
| LP | count | 11 | 10 | 12.8% | -7.0% | -82.9% |
| LP | sum | 7161 | 7532 | 7.1% | -2.2% | +22.5% |
| LV | full | 2062 | 2423 | 1.4% | -6.1% | -10.3% |
| LV | 1% | 753 | 725 | 52.1% | -2.3% | +20.3% |
| LV | 50% | 932 | 851 | 34.6% | -9.7% | +33.6% |
| LV | LIKE | 4024 | 1777 | 6.5% | -7.3% | -1.9% |
| LV | count | 11 | 20 | 24.8% | +30.8% | -76.0% |
| LV | sum | 1783 | 2083 | 3.9% | +1.7% | +4.5% |

## Where the CPU goes

Only LV full meets the 2% target. All twelve filters spent less measured thread CPU in the
frontier, though the LV 1% difference is within noise. The uninstrumented query improved
by more than 5% on six filters. The remaining six were within noise. Against the present
engine LV 50% still costs 33.6% more query CPU. HP full, HP sum and LV count regressed
over 5% against the starting joined scan.

| Calls on the twelve filters | Join | Planstep |
|---|---:|---:|
| Turns | 2,048 | 2,048 |
| Newly placed leaves | 871 | 871 |
| Visits | 18,743 | 13,520 |
| Byte quotes | 5,847 | 223 |
| Set operations | 4,013 | 1,136 |
| Allocations | 64,687 | 60,188 |

Across all 24 queries, quotes fell from 7,787 to 736 and visits from 59,084 to 48,312.
Allocations rose from 284,395 to 307,793. HP and LP full together account for 24,533
additional allocations. Fewer visits did not make full scans cheaper to plan.
The declaration frame, held dependencies and candidate state have storage costs. A whole
HV projection still places 339 leaves with 1,407 visits in one turn. Changed guard
coverage can trigger a fresh walk of unrelated outputs. Discovery and exact demand
can inspect the same subtree. Some declaration lookups still search siblings, and
the core provides a new price snapshot without a change list. The general bound on
work per change is unmet. The counters cannot assign all CPU to those causes.

## Physical work and checks

All 24 pairs agreed on ordered values or merged partials. The union of requested byte
ranges matched the starting joined scan on every query. Codec calls, evals, recipes and
emits stayed equal. LP 1% used three reads instead of four, and LP 50% used 27 instead
of 28, with the same bytes. The serial recipe replay confirmed HV sum at 263,472 bytes,
two emits, eight decode slots and zero evaluations. The one-worker scan made four codec
calls there. HP sum used 11 reads and 449,648 bytes against 18 and 591,569 on present,
saving seven reads and 141,921 bytes.

The correctness runs use Ohm with experimental defaults disabled. The next suite includes
`a_chunk_that_describes_itself`, discovery failures, projection overlap and ownership across cuts.
Both 20,000-case mixed modes and all 24 serial file replays passed. Core, Tokio device,
20,000 generated scans, 2,000 generated parallel scenarios at each of 2, 8 and 32 workers,
and 2,000 generated execution cases passed. Arrow, DuckDB, Lance, Parquet and Vortex
exercise Serial and 1, 2, 8 and 32 workers. The release address suite ran through quiet.sh.
No Loom run, independent review, keyed submission or parallel scheduling change.
