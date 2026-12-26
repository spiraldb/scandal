# Per-region planning

## Prediction before measurement

Hits 1% should need two description cells, two opens, two decodes, one test
and a pack. I expect at least one extra expression result, over 100 planner
allocations and ten frontier turns per group. I expect at least 30 slot
lookups and ten selection clones, but fewer than one marginal transfer quote
per group. I expect the price of repeatedly placing pages, indexing small
layouts and returning through coverage to exceed expression splitting on hits.

On lineitem I expect a dictionary wrapper on each projected column, a separate
entry array before an entry test, and a second expression result for its gather.
I expect optional page evidence trials to explain extra reads but few recipes.
Reusing the bound predicate, wiring direct inputs to their consumer and avoiding
repeated layout construction should reduce planner CPU and leave codec counts
and answers unchanged. I expect the residual cost of core dispatch and physical
opening to prevent all six pairs reaching 5% through planner changes alone.

## Additional prediction

The serial Callgrind trace attributes 1.05 million inclusive instructions
to selection fingerprints. I expect copies made before the first hash to
walk the same sparse runs again. I also expect a two-column layout to
allocate more than 20 times because three temporary vectors mirror the
submitted layout. Sharing the digest on non-contiguous selections and
writing slots once should remove that work without changing any key.

## Dictionary prediction

Removing the three intermediate results brought lineitem LIKE down to 36,803
recipes, with 5,860 repeated expression lookups. I expect a bound split to
require only two lookups in a sequence of identical groups. I expect each
held cell to retain a full copy of all its siblings and a deferred Parquet
table to require a forwarding cell after decoding. Sharing the frame and
building the dictionary in the decoding cell should remove the quadratic
reference counts and one recipe per table. Page and decoded value charges
must stay separate.

## Single page prediction

Hits 1% makes 1,800 page opens for 1,800 packed chunks. I expect the
Parquet parser to wrap each single page in a redundant concatenation,
requiring extra placement, visits and address probes. Returning the only
page directly after validating the chunk should reduce those costs and
leave page selection and reads intact.

A fixed filter and a direct pack should each be able to borrow the recipe
compiled when the query was bound. I expect at least two avoidable allocations
on each such turn for a closure and a temporary vector of input IDs.

## Diagnosis

The merge count for hits at 1% was 9,072 turns over 900 groups. It made
8,136 successful values including 1,800 evaluations and 900 emits. The same
pass recorded 128,178 planner allocations, 25,122 selection clones, 39,400
work-table operations, 74 offers, 34 transfer quotes and zero expression
lookups. On lineitem LIKE the corresponding figures were 17,806 turns,
41,198 values, 4,395 evaluations, 1,465 emits, 540,097 allocations, 79,207
selection clones, 214,580 work-table operations, 3,315 offers, 257 quotes
and 5,860 expression lookups. These are scan totals including ancestors.

The new tests initially found two evaluations for a plain test, three for a
paid gather and an extra decode each to forward the entry array and assemble
the output dictionary. Fresh leaves probed addresses 258 times for 32 fields.
Clones of a sparse selection rewalked 4,096 runs. Sixteen dictionaries
required 64 expression lookups. With 24 held cells, each acquired 25 more
references. Sharing one frame per field regressed the 105-field allocation
test to 249 allocations. Sharing the declarations alongside the existing
counter avoids that allocation.

The machine denied perf. Callgrind failed in the multiworker clock path.
A zero-clock serial replay of hits_0.parquet at 1% worked. Inclusive
instruction counts for nine groups before the changes were 1,531,101 in
Lattice::next, 242,304 in project, 165,471 in learn, 151,449 in add and
150,833 in choose. The fingerprint path outside the planner took 1,047,663.
At 2332fce8 those figures were 1,459,361, 224,026, 165,422, 121,555,
147,642 and 516,253. This replay includes diagnostic instrumentation.

## Isolating planner CPU

The final count removes 23,445 planner allocations and 16,819 address-table
operations from hits 1%, with the same 9,072 turns. I expect the lower work
per turn to be visible in a direct comparison of the two instrumented
planner builds in one session, but expect the difference to be smaller than
the reduction in allocations. The paired comparison with present and the
20–40 µs target use separate builds without the allocation probe.

In three alternating blocks, each containing three measured scans per
build, median planner times per group were 133.8, 137.4 and 132.7 µs
on the instrumented merge and 128.3, 126.3 and 135.3 µs on the current
instrumented build. The pooled medians were 134.7 and 130.0 µs. The
3.5% change falls below the round’s 5% threshold. Both
used planner-work in the same quiet session. See the [individual
samples](planstep-isolation.csv). The final CPU pairs against present
omit this instrumentation.

## Current result

[Regional work and paired CPU](lattice.md#regional-planning-on-parquet)
gives the two CPU comparisons and the physical totals. [Counts](planstep-work.csv)
are independent runs against present for the merge with counters and for
94c90269. [Times](planstep-cpu.csv) are process CPU in ns and separate profiles.
The final serial trace took 1,364,132 inclusive instructions in Lattice::next
(10.9% fewer than the merge), 167,159 in project, 165,726 in learn, 116,063
in add, 155,175 in choose and 516,333 in fingerprint. All of Program::run
took 43,073,879 instructions. These instruction counts
leave binding, choosing, field placement and learning as separate costs.
The serial replay does not measure worker contention.

A turn is a call to Lattice::next. The allocation counter covers worker
allocations during the call. Clone counts cover Rows copies, hash counts
cover work-address probes and insertions, and interns count expression
lookups. Offers count alternatives reaching price and quotes count marginal
transfer estimates. Made counts successful value notifications. These are
totals over all turns with per-group averages, without a region identifier.
The planner counters exclude core and codec allocations and do not count
every Arc increment. Adaptive evidence trials can vary with the schedule.
Both engines consume the shared Parquet representation. Decoding entries
directly reduces the recipe count for present too.

The `scandal-next-vortex` example `lattice` runs on all ClickBench hits Parquet
files with `one,half,like` and on the SF30 lineitem Parquet file with
`half,like,sum`. Both engines start with resolved footers, eight workers,
two Tokio readers and 128 device slots. The benchmark builds used Ohm
1.100.0-18 with experimental defaults disabled, LTO off and 16 codegen
units. The shared custom-labels build rejected the default settings.
The counts build uses planner-work, the profile uses join-counts, and the
paired CPU run uses neither. Each timing session used quiet.sh on node 1
with a two-minute ceiling. The comparison uses process CPU, including the
readers, and each planner profile uses the workers' thread CPU clocks.
No timing comparison spans sessions.

## Remaining work

A group with two reads still crosses the frontier about ten times. Packed
descriptions have to return their physical shape before we can declare
the legal page runs. Each entered scope also has a separate request turn.
The query now supplies reusable test programs and field positions. The
planner still rebuilds concrete layouts, exact and optional candidates,
and the pending result map. Goal names repeat, but the coverage interval,
input keys, visibility, admissible order and prices depend on the region.
A reusable input layout would need to preserve the possibility that a
sibling has already paid for an input or that refinement changes a page
boundary. I left the engine, cut policy, file scheduling and aggregate
planner unchanged.

## Checks

The planner library passed 512 tests. The zero-column lookahead test remains
ignored. Allocation, address, lattice review, list cuts, ownership, scaling
and simulation checks passed, as did all 24 whole-file work replays.
The mixed interpreter passed 20,000 seeds each with and without PAGES.
The Parquet and Vortex Arrow list comparisons each ran 40 generated files
with 50 queries per file, plus their measurement fixture. Parquet library,
seam, list and differential tests passed, including the new one-page case.
The external EXACT_FILE diagnostic remained ignored. The core judge passed
14 tests with SCENARIO_CASES=5000. The 2,000 generated execution cases also
passed. The full workspace, Loom, host integrations
and independent architectural review were outside this run.
