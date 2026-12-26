# Incremental choice

Control 0d753103 and planner e050cd6e. The isolated probe files are removed. All four zero-clock
counts match the reference. Predictions before edits, in thousands of Ir saved
per visited region, inclusive of updates. Measure the real choose, including
Candidate construction, and the full Lattice::next.

| Change | LIKE | Half | Sum | Hits |
|---|---:|---:|---:|---:|
| Keep selections and relevance | 16 | 1 | 4 | 3 |
| Share missing inputs | 3 | 0 | 1 | 0 |
| Skip inactive or forced work | 30 | 1 | 13 | 3 |
| Dense rank and bound comparisons | 0 | 4 | 0 | 0 |

The first assumes reuse of half the relevance and count walks plus guard
selections. The second assumes overlap in about half of unpaid walks.
The third targets option construction, growth, dropping and repeated quotes.
The fourth targets four fifths of Half's 5k per region in ZoneTable::compare.
The ordinary LIKE group already skips split_at.

Eligibility cut LIKE 322,891 → 294,075, Half 138,367 → 135,279,
Sum 226,154 → 219,814 and Hits 127,375 → 120,871. On LIKE the field
checks fell from 15,804 to 4,004 and choose from 12,688 to 9,167 each.
The active interval needs both selections and field relevance. Knowing the
count alone would leave repeated mask construction in discovery and release.

The first input implementation raised LIKE to 302,227 and Sum to 226,819.
An instrumented counts run saw 921 nonempty input walks in LIKE and 523 in
Sum, with **zero** hits within any one decision. Group seven repeats the same
spent TreeZones and ColumnZones between landings. Each individual tree walk
is distinct. Retaining a separate allocation per nested cell doubled the cost
of discovering them. The planner must still check for a possible joint proof
on identical ordered spans even when both individual returns are zero.

One flat buffer for nested inputs gives 297,705 / 135,554 / 223,507 / 121,121.
That still adds 3,630 / 275 / 3,693 / 250. Sharing helps the shared-cell
regression, but these four cases need to avoid constructing the spent offers.
Core library 23 passed. Generated execution passed 2,000 seeds and 6,250
executions without skips.

Guard retirement and pricing borrowed offers before cloning gave 285,690 /
135,599 / 214,208 / 116,162. LIKE saved 12,015 against 30k. Of 44,910
remaining in choose, missing cells are 10,113 (two possibly joint offers),
and vector growth still costs 6,974. In group seven the only surviving
dictionary offer pays 6,008 Ir in the allocator alone. Half has just
470 Ir per region in candidate lists to begin with, mostly at the mixed group.

With the first purchase inline and a zero-byte joint check, 278,017 /
134,786 / 210,628 / 115,263. Relative to flat inputs the savings are
19,688 / 768 / 12,879 / 5,858. LIKE choose fell to 5,281. Growth in
placement partly offsets the allocator saving. The control shows a further
9,337 in Hits comparisons, so the same 80% prediction there would save 7.5k.

Typed bound arrays and dense cuts give 278,350 / 131,482 / 210,813 /
107,793. ZoneTable::compare on Half fell from 5,028 to 1,161 and on
Hits from 9,315 to 1,714. The scalar oracle over missing claims and
overlapping maps and the dense cut across a gap both pass.

## Verification

Ohm 1.100.0-18 for both sides, offline, six jobs, defaults disabled,
trust opt-ins unset. Release has LTO off and 16 codegen units. The
[replay command and case definitions](../shape.md) use Callgrind 3.22.0.
Each timed command ran through quiet.sh with a 115 second limit. LIKE
reported Valgrind's brk growth warning. All 606 expected dumps were present.

| Case | Control / current Ir per region | Control / current Ir per choice | Choices | Control / current CPU ms | Paired change |
|---|---:|---:|---:|---:|---:|
| LIKE | 322,891 / 278,350 | 12,688 / 5,298 | 298 | 56.98 / 54.86 | −3.7% |
| Half | 138,367 / 131,482 | 2,516 / 2,200 | 56 | 13.51 / 13.40 | −1.3% |
| Sum | 226,154 / 210,813 | 8,157 / 4,504 | 201 | 94.67 / 92.85 | −1.7% |
| Hits | 127,375 / 107,793 | 3,998 / 2,014 | 37 | 8.30 / 8.62 | +4.2% |

CPU is end-to-end resident Serial on one worker. One quiet session alternated
the builds AB/BA over four rounds. Take the median of three warmed Serial
thread CPU samples per invocation, then the median across rounds. The paired
change is the median of within-round ratios. All are below the 5% threshold.

Two temporary checks, both removed from the engine, covered the decisions.

* Compile the control's choose, price, demand and unpaid from 0d753103
  alongside the current implementation. Read the underlying Rows directly
  in the control. Run both on each snapshot, issue only the current result
  and assert equal goal, kind, span, price flag, generation, tested count,
  targets and ordered dependency declarations, paths and cell identities.
  The 592 choices match. The same assertions passed in lattice_review and
  ownreview (6 + 2), and mixed for 2,000 cases each with and without PAGES=1.
* Use the trace hook from 86bd5e61 on both binaries. Compare stdout and stderr
  for each counts run. All four match byte for byte, including prerequisites,
  layouts, selections, source names, revisions and spans. Each independently
  checks ordered arrays or merged sums. Callgrind and CPU use clean builds.

The extra roundsreview probes from af8668c0, with only the trailer constructor
adapted, have the [same nine failures](program.md) and nine passes. No choice
assertion failed in those probes. They are absent from this branch.

The new tests failed before each change. Repeated decisions revisited
a disjoint interval three extra times. Shared cell walks were 2 instead of
1. A spent offer still walked inputs and two guard checks ran after settlement.
Matching and disjoint joint proofs distinguish the first unpaid hole.
Dense cuts built a rank index and integer comparisons invoked the generic kernel.

The 2,500 Ir target holds for Half and Hits. In LIKE, even subtracting all
1,578,790 choice instructions from 13,639,158 leaves 246,130 per region.
Placement and wiring alone cost 157,759. No change to the structure of Layout
or Candidate, read binding, boundary selection or division was made.

## Checks without replay hooks

| Check | Passed | Other |
|---|---:|---|
| scandal-next library | 533 | Existing empty projection lookahead ignored |
| lattice_review and ownreview | 6 + 2 | Mixed run separately with both choices |
| scandal-next-core library | 23 | |
| Parquet differential, release | 20 | File-specific exact_reads ignored |
| Vortex differential, release | 16 | File-specific exact_reads ignored |
| generated_execution, ci profile | 2,000 seeds | 6,250 executions, zero skipped |
