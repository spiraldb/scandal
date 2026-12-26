# Compile the alternatives once per shape

**Change the order after step 2.** Keep the declaration experiment. Then test incremental
eligibility and unpaid inputs together with scoring before replacing Layout or combining
turns. The LIKE binding fits 12k Ir. Six choices cost 52.6k against 11k. Substituting both
measurements in the 56k budget gives **96.5k** even if every other step meets its target.

## Paired replay

The control is `48be01bb` and step 1 is `93a67f43` on `ngates/sn-program`. Build only
`scandal-next-vortex --example lattice` with Ohm 1.100.0-18, `-Zohm-defaults=no`, release,
LTO off, 16 codegen units and default features including the counters dev dependency.
Use the SF30 prefix `bench/single/li.parquet` (49 groups) and ClickBench
`hits_0.parquet` (9). Check ordered values or merged sums with `lattice FILE counts CASE`.
Run one resident zero-clock Serial replay per case per build with Callgrind 3.22.0.

```sh
valgrind --tool=callgrind --separate-callers=3 --collect-atstart=no '--toggle-collect=*lattice*measure*' \
  '--dump-after=<scandal_next::lattice::Lattice as *Frontier*::next' ./lattice FILE serial CASE
```

All four matched the reference. Separate trace builds matched byte for byte on the ordered
goals, offer declarations, prerequisites, layouts, exact selection runs, source names,
revisions and requested spans. Counts below are identical on both builds. Serial requests
uncovered ranges separately. LIKE completed with a Valgrind brk growth warning.

| Query and case | Rows or keys | Reads / bytes / recipes | Cell / Open / Decode / Eval / Emit | Regions | Turns |
|---|---:|---:|---:|---:|---:|
| LIKE · `like` shipmode LIKE '%AIR%' → linenumber | 1,720,620 | 202 / 3,383,526 / 1,138 | 305 / 588 / 98 / 98 / 49 | 49 | 606 |
| Half · `half` orderkey < 3,000,000 → linenumber | 2,999,666 | 54 / 619,029 / 285 | 83 / 148 / 27 / 2 / 25 | 26 | 164 |
| Sum · `sum` group by returnflag, sum linenumber | 3 | 204 / 2,174,535 / 1,043 | 308 / 588 / 98 / 0 / 49 | 49 | 306 |
| Hits · `one` WatchID < 4658028103342584113 → RegionID | 9,999 | 18 / 8,404,067 / 74 | 20 / 18 / 18 / 9 / 9 | 9 | 94 |

Count inclusive Ir in the concrete `Lattice::next` once per dump. Exclude query setup,
file open, the split itself, driving and recipe execution. Divide by **visited** regions.
Attribute a suffix cut to its first row, so file turns belong to group one. Half includes
24 proved groups, the mixed group and the single rejected suffix. Bind is the one-time
`Lattice::new` cost. Paired columns show control / step 1. Round each mean independently.

| Case | Bind | Planner Ir | Ir/region | Maximum region | Predicted saving | Measured saving |
|---|---:|---:|---:|---:|---:|---:|
| LIKE | 82,651 / 81,096 | 18,188,210 / 15,821,476 | 371,188 / 322,887 | 612,777 / 560,858 | 55,000 | 48,301 |
| Half | 82,920 / 81,377 | 3,704,082 / 3,600,604 | 142,465 / 138,485 | 490,262 / 483,083 | 3,000 | 3,980 |
| Sum | 44,412 / 44,115 | 11,301,548 / 11,089,842 | 230,644 / 226,323 | 514,956 / 492,795 | 59,000 | 4,321 |
| Hits | 111,638 / 102,785 | 1,192,125 / 1,146,506 | 132,458 / 127,390 | 269,754 / 263,650 | 5,000 | 5,069 |

## Attribution per visited region

Charge a subtree once at the boundaries under `next` and `advance`, opening up resume,
choose, cover/reduce and aggregate/columns. Inlined work stays with its caller. Q counts
context setup and drop, table eligibility, ordinal lookups and group binding. S place covers
field factories, visits, paths and offer discovery. S wire includes Layout, direct projection,
binding and dependencies. S lists counts explicit Candidate vector growth, conversions
and drops under choose. R price covers the remaining competition and entry wait decision.
R facts includes descriptions, learning, row operations, eligibility and boundaries.
R loop is the remainder including notices, maps, copies, counters and dispatch.

| Case / step | Q | S place | S wire | S lists | R price | R facts | R loop |
|---|---:|---:|---:|---:|---:|---:|---:|
| LIKE 0 | 6,888 | 61,668 | 133,616 | 10,154 | 67,447 | 53,780 | 37,635 |
| LIKE 1 | 236 | 62,046 | 89,558 | 10,565 | 69,424 | 52,828 | 38,230 |
| Half 0 | 4,029 | 51,557 | 44,905 | 451 | 4,749 | 22,170 | 14,603 |
| Half 1 | 136 | 51,421 | 44,315 | 474 | 5,098 | 22,120 | 14,920 |
| Sum 0 | 5,805 | 82,803 | 59,069 | 2,351 | 29,735 | 27,830 | 23,051 |
| Sum 1 | 135 | 83,607 | 57,520 | 2,737 | 30,752 | 28,153 | 23,419 |
| Hits 0 | 5,918 | 15,907 | 29,173 | 2,526 | 12,982 | 41,245 | 24,708 |
| Hits 1 | 203 | 15,793 | 29,222 | 2,945 | 13,383 | 40,785 | 25,058 |

## The seventh row group

Use the trace's region start 737,280 to match interleaved turns. The same dump numbers
apply to both builds. The following isolates one ordinary group for comparison with the
shape budgets. Each design row is the comparison point from the cost model.
Column totals include the short Slots turns.

| Case / step | Ir | Q | S place | S wire | S lists | R price | R facts | R loop |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| LIKE design | 398,013 | 7,666 | 71,010 | 92,806 | 8,505 | 74,798 | 93,197 | 50,031 |
| LIKE 0 | 363,843 | 6,725 | 62,373 | 133,087 | 9,106 | 67,181 | 48,294 | 37,077 |
| LIKE 1 | 316,265 | 231 | 63,200 | 89,185 | 9,855 | 68,731 | 47,401 | 37,662 |
| Half design | 135,896 | 3,902 | 52,599 | 47,731 | 36 | 2,051 | 12,008 | 17,569 |
| Half 0 | 129,609 | 3,902 | 53,239 | 43,751 | 36 | 1,936 | 12,926 | 13,819 |
| Half 1 | 125,025 | 132 | 52,923 | 42,725 | 36 | 2,144 | 12,935 | 14,130 |
| Sum design | 365,091 | 58,199 | 83,700 | 58,261 | 14,515 | 70,395 | 29,544 | 50,477 |
| Sum 0 | 217,014 | 4,968 | 82,456 | 58,161 | 1,891 | 27,462 | 19,670 | 22,406 |
| Sum 1 | 214,789 | 132 | 84,110 | 56,992 | 2,128 | 28,593 | 20,059 | 22,775 |
| Hits design | 122,565 | 5,791 | 15,115 | 29,254 | 2,212 | 12,568 | 26,719 | 30,906 |
| Hits 0 | 116,337 | 5,791 | 15,420 | 28,045 | 2,877 | 12,206 | 28,156 | 23,842 |
| Hits 1 | 111,265 | 198 | 15,369 | 28,160 | 3,253 | 12,528 | 27,481 | 24,276 |

**LIKE.** The estimate charges 49k for boundary ranks in facts. The control already
skips `Rows::split_at` throughout LIKE. Instead the direct projection builds a bitmap rank
index under wire. In dump 101, `check_coverage` costs 45,195 including 42,495 for ranks.
Testing only gaps between ordered children brings that to 646. This explains the opposite
shifts in facts and wire against the design's 93k and 93k. Shipmode entries and description
can start together, reducing the number of turns and the loop cost.

**Sum.** The estimate assumes 58k of repeated binding and two successive requests for
columns. The control already binds the group kernel and direct pack, and releases both
pairs together. Q is only 4,968 in group seven. Two fewer turns also remove a walk through
offers and the associated lists, pricing and dispatch. The remaining projection and grouping
work still needs actual declarations and selected rows. Half and Hits are close to their
ordinary-group estimates. Their scan means include the mixed group or file-wide map.

**Half’s mixed group.** Group 25 costs 483,083 Ir at step 1, including seven Slots.
Dump 153 closes the rejected suffix separately for 1,069. In dumps 151 and 154,
learning from local and page statistics costs 56,014 and 77,794. The two calls to
`ZoneTable::compare` account for 40,337 and 42,605 of that. Test binding the typed
comparison once and applying it directly to each bounds array in step 5.

## Who owns each decision

Numbers follow [owner.md](owner.md) plus row 20 (no global lock) in the binding scandal-next copy.
Formats declare plans, keys, scopes and pure recipes. The engine compiles, prices, schedules and releases.

**Q, one bound scan (15).** `Lattice::new` binds the host's Emit, guard paths,
aggregate table fields, key and measure ordinals, validity-only inputs, direct pack
order, group kernel and root tests. Each planner turn clones a pristine execution
context with the scan's kernel snapshot. Scratch stays private. An explicit batch
can require a survivor rank. Otherwise check for a possible internal end first,
using the earliest eligible column end for grouping and the latest for projection.
Concat coverage checks selected rows against the gaps between placed children.
Keep expression identities stable across shapes and preserve written predecessors.

**S, shared Program (3, 14).** Turn per-layout ops into typed steps on relative slots. Compile
splits down named Plan edges, input order, repeats, exact routes, offers from any node in
tie order and reverse edges to consumers. For Hits, the WatchID path is
`d = Cell(description), o[i] = Open(d.page[i]), v = Decode(o[range], rows), t = Filter(v)`.
A zone can discharge t. Only a winning route activates inputs. The page count, codec instances,
contiguous runs, row masks and actual keys are parameters. The RegionID path ends in Pack.
For Plan::Dict split LIKE into a values test and a checked gather by code. Keep the exact
row route. Repeat over 65,536-entry ranges with a variable final length.

Recognize the shape **before** `File::column` builds cells. Factor the lazy Plan declaration
itself into shared structure and borrowed occurrence data. For flat Parquet compare the schema
path and small tags from that column's footer record on first touch. Include physical and target
types, promotion, nullability, declared encodings, dictionary presence and certainty, whole,
packed and refinement capabilities, cut rules, evidence kinds, named input roles, domains and
sharing relationships. Check extents and valid spans each time. One declaration supplies both
tags and parameters, so a format cannot provide an unchecked cache hint or choose a strategy.
Unknown stays packed. No optional read, sibling descent or whole-file prepass to classify.

Intern equal structures in the engine's opened file, with full equality on collisions. The
bound scan indexes Program by bound use and file-qualified structure ordinal. Use fragments
per reached path so a change to one column leaves the others reusable. A/B/A compiles twice.
Charge storage, evict idle programs and use the same compiler on a miss. Cache no occurrence data.

**R, concrete Slots in Facts (1–2, 16–17, 20).** One region owner binds the original format
declarations and reaches. Use the nearest source listing, object revision and interval for
bytes. Resolve relative operands to actual scope and slot by Work and occurrence, including
expression and generation where applicable, domain, interval and exact selection for row work.
Preserve declarations across misses. Narrow shared intersections and decode only holes.
A relative slot cannot serve as a key. Keep the shared work index for crossings and aliases.

Replace Layout construction with a borrowed Program plus a dense array for activated slots.
Each carries bindings, frozen selection and state. Unasked → waiting for named inputs → issued
→ ready or failed. Subscribe by concrete Id, fire immediately if already ready. Made updates
once and wakes just the waiting consumers, including aliases. More extends named byte needs
on that key and reopens optional competition. Retire failed optional routes. Surface a required
failure with its key on demand. A typed input cannot consume a different role or domain.
The core reads these same operands. No second slot list, futures or callbacks into a planner.
Return the lease on every exit, cancel unsent work on close, release charges with the last holder.
Shard the index by file and path. Compile once per entry outside the gate. No global lock.
As in `ngates/sn-gate:docs/next/private.md`, keep private steps local until a wait or handoff.

From 56 concepts, drop standalone Goal names (use the bound ordinal and declaration),
Candidate records and lists (use the step's input edges), and Layout. Charge two for Program
and structural identity, giving 55. D74's question and alternatives remain visible in each
step. Dense state replaces Pending, waiting and results maps. Keep Placed, Id and Slots.

**Cuts and late structure.** Check proofs before cutting. Permit only legal root cuts, observing
staggered ends, undecided output and limit reservations. Skip survivor rank if no usable internal
end and no explicit batch cut. Declare crossing keys and their transitive inputs before either
side runs. Children inherit shared opens, facts and subscriptions with original coordinates,
clip their own obligations and split live rows. Preserve the original key of an issued selection.
Validate a description or refinement against type, domain and full extent. Attach the matching
child fragment for each actual run, including mixed plain and dictionary pages. Keep already
committed decodes and sibling bindings intact. Only unresolved work can switch to finer leaves.

**One competition (7).** Revisit only the obligations and offers a result can change, including
joint proofs and other users of the same inputs. Traverse enabled edges in order with scores
and span unions in worker scratch. Reprice all competitors on a changed Standings or rate
snapshot. Subtract resident, in-flight and sibling claims, quote distinct missing unions once
per decision. Keep Ledger's forced case, legal first and second guards, cheaper intervening
test and last-user savings. Compare optional cost with expected exact work avoided, counting
CPU on rejected rows and transfers on empty batches. Pool savings over a shared scope once.
Keep learned rates by original goal, path, kind and generation, trials by actual declaration.
Never share a winner. Rejudge retained facts and pending work when advice tightens.

**Proofs and coverage (8, 10–13).** Intersect evidence in original coordinates before clipping.
Advice only rejects where the host rechecks. Plan::Deletes holds a required flag plan. Wait for
visibility and written predecessors before fallible tests. Separate validity is a plan even
for primitives. Only facts remove rows or settle tests. Release each covered projection leaf
with survivors immediately, independent of the final join. Dict entries can start at the first
covered code leaf. An entry mask alone cannot identify rows. Check code bounds and nulls.
For lists, price offsets or sizes, validity and element work separately. Map selected parents
to the union of element ranges. Only a justified witness or completed reduction crosses back.
Preserve null and empty semantics, restore duplicate view occurrences and filter UNNEST before
counting expanded output for LIMIT. Keep aggregate requests pushed down. Apply the limit first.
Only certified whole visible zones with known keys or scalar results can replace exact arguments.
Track each measure through its covered end. Only the cut piece owning the original first row
emits that partial. Preserve checked arithmetic, DISTINCT proofs and one empty scalar identity.

## Which turns survive

| Case | Decision dumps in order | Step 1 Ir in order | Intervening Slots |
|---|---|---|---|
| LIKE | 76, 86, 92, 94, 96, 101, 103 | 5,684 / 94,085 / 49,482 / 88,578 / 27,868 / 41,940 / 5,208 | 5 × 684 |
| Half | 37, 41, 44, 46 | 6,351 / 76,540 / 35,605 / 5,185 | 2 × 672 |
| Sum | 43, 47, 50, 52 | 5,609 / 111,496 / 89,329 / 7,011 | 2 × 672 |
| Hits | 56, 64, 70, 72, 78, 80 | 5,662 / 39,152 / 24,704 / 19,052 / 15,957 / 4,002 | 4 × 684 |

Combining Enter and Slots saves only 3,420 / 1,344 / 1,344 / 2,736 Ir directly.
Preserve the opportunity to recheck tighter advice and publish the suffix first.
LIKE 86 requests the dictionary and code description. 92 learns cardinality
and buys the entry test. 94 learns truth and wires six opens, a decode and the
gather. 96 settles rows and releases output. 101 wires the selected decode and pack.
Sum 47 and 50 submit six inputs and then fifteen slots for the two code runs and
grouped output. A description can resume at its consumer under the lease. Reprice
changed alternatives and yield at actual waits. Charge local resumes even if they
bypass `next`.

## Feed the explorer from a run (4–6, 9)

`Runs` already compares a purchased table once. Consume its reject/pass/unknown runs as a
vector over an equal-shape prefix. On Half, release up to 24 proved outputs in windows, price
the mixed group alone and close 24 rejected groups together. Skip rejected stretches before
touching fields. Share traversal and program lookup. Keep one lease, coverage and price per
survivor. In rank order commit each choice against current claims including earlier lanes.
Recheck stale verdicts on generation changes. Break for a better rank, unresolved limit,
shape miss, memory pressure or a required wait. Publish ready regions without a batch barrier.
Size the prefix by the read deficit at current drain speed, bounded by a device wave and head
credit. Stop when reads or ready work cover demand. Keep explorer, I/O and CPU roles until
blocked or above the high mark, then feed the queue furthest below its low mark in drain time
(D61). Only the gate can bet on scoped bytes when reads are about to run dry
and no committed demand waits. Withdraw unsent bets on close. No speculative decode.

* Whole-plan keys would need live proofs, prices and paid spans. Omitting them changes winners.
* Bytecode duplicates typed Ops and adds dispatch without reducing decisions.
* Lockstep batches stall on a mixed group. Compare windows with width one for dry queues and wasted bytes.

## Build and falsify (18–19)

Start on common flat Parquet. Cumulative **predictions**, thousands of Ir per visited region.
Replace one measured bucket at a time with the indicated budget in query order, charging new
compilation over all visits. The step 1 prediction assumes 49k saved on LIKE ranks. Step 7 recovers part of a 7k cut.
The first two rows show design / measured in thousands. Subsequent rows are the
design's conditional budgets. The two probes below test individual costs in isolation.

| Step and focused differential test | Budget | LIKE | Half | Sum | Hits |
|---|---|---:|---:|---:|---:|
| 0 Control replay | baseline | 408 / 371.2 | 150 / 142.5 | 382 / 230.6 | 139 / 132.5 |
| 1 Bind Q and defer rank, vary group keys and batch cuts | Q 1 each | 353 / 322.9 | 147 / 138.5 | 323 / 226.3 | 134 / 127.4 |
| 2 Borrow declarations, alternate A/B/A and force eviction | place 7/5/8/3 | 289 | 101 | 246 | 121 |
| 3 Share Program, cut across aliases, refine and overlap masks | wire 12/7/11/5 | 206 | 59 | 198 | 97 |
| 4 Score edges, perturb rates, trials, paid holes and ties | lists + price 11/3/12/5 | 133 | 56 | 125 | 85 |
| 5 Update coverage by changed interval, test lists, deletes and tight bounds | facts 22/15/17/23 | 104 | 50 | 100 | 69 |
| 6 Dense wakes and combined turns, permute More, failure and cancel | loop 6/4/6/5 | 59 | 35 | 55 | 42 |
| 7 Window experiment, sparse verdicts and backpressure | save 3/1/2/2 | 56 | 34 | 53 | 40 |

At each step replay the same admissions, arrivals, generations, prices and trials against
the control. Compare ordered goals including prerequisites before fusion, keyed reads
and bytes, recipe counts by kind, outputs and errors. Investigate any drift. Pair worker
CPU at equal width with those counts when testing the integrated steps.

## Two isolated experiments and the decision

Commit `86bd5e61` contains the probes, trace hooks, dump reader and reproduction
instructions under `docs/next/shape/`. No probe runs in the engine. In the instrumented
build the original planner still chooses and issues every request. The checks reject
an empty binder and a forced Emit. The numbers below are inclusive Callgrind Ir
on group seven. Both columns use the LIKE unit targets for comparison.

| Operation | Target each | LIKE count | LIKE total | LIKE each | Sum count | Sum total | Sum each |
|---|---:|---:|---:|---:|---:|---:|---:|
| Fill and retire a slot | 520 | 23 | 10,877 | **473** | 21 | 7,467 | **356** |
| Choose over typed edges | 1,830 | 6 | 52,573 | **8,762** | 4 | 20,833 | **5,208** |

**Binding fits the isolated budget.** Compile the relative input edges of an activated
scope, interning equal fragments. Supply the occurrence's declarations, node IDs,
generations, reaches, byte spans, ranges and frozen selections. Fill concrete
`Key<Engine>` values and flat input and span vectors. Compare every work key and
exact selection with Layout and the pending ask, and every dependency, reach,
evidence flag and span with Layout. `fill_slots` includes the allocations and costs
8,733 / 6,371. `retire_slots` adds 2,144 / 1,096. The probe extracts parameters
from the real planner. It excludes placement, compilation, fragment lookup,
checking, recipe execution and shared-key lookup. The 1,123 Ir of LIKE headroom
cannot establish that the entire wiring step fits.

**Choice misses even with reusable scratch.** The prediction gives six decisions
11k. It assumes most of the work is comparing prices or building candidate lists.
On LIKE, `Rows::relevant` alone costs 15,901. Undecided counts cost 7,084,
overlap and live counts 5,380, unpaid dependencies 5,020 and retaining offers
with current ledger quotes 4,715. Only one call reaches the final price comparison
(2,291). Sum spends 6,264 on live counts and overlaps, 3,096 on offer retention
and 2,994 on unpaid inputs. All four Sum choices end without a final comparison.

Count the whole `compete` call, including forced routes. Reuse worker vectors of
scores, source indices, spans and quotes. Test the real guards and outstanding
selections, read current rates and trials, and ask the same Standings for distinct
unpaid unions. Preserve first and second guard legality, joint offers, marginal
last-user savings, deferral and tie order. Check goal, kind, ordered dependency
identities and the priced flag against every `choose`. The separate entry wait
test stays in the planner. Across all files **2,540 bindings and 592 choices matched**.

| Case | Bindings / choices | Mean Ir per binding / choice | Maximum choice Ir summed in one region | Step 7 budget | With both measured costs |
|---|---:|---:|---:|---:|---:|
| LIKE | 1,138 / 298 | 485 / 8,766 | 69,655 | 56,000 | 97,572 |
| Half | 285 / 56 | 465 / 2,203 | 62,290 | 34,000 | 33,844 |
| Sum | 1,043 / 201 | 366 / 5,605 | 72,072 | 53,000 | 60,785 |
| Hits | 74 / 37 | 630 / 2,577 | 19,889 | 40,000 | 45,774 |

The last column is a **conditional estimate**. Replace only the wire and lists +
price budgets with whole-scan probe totals divided by visited regions. On group seven
alone the same arithmetic gives LIKE 56,000 − 12,000 − 11,000 + 10,877 + 52,573 =
**96,450** and Sum 53,000 − 11,000 − 12,000 + 7,467 + 20,833 = **58,300**.
The other steps remain predictions. No worker throughput or latency follows from Ir.

**Proceed with step 2, then change steps 3–7.** Measure borrowed placement and
eviction independently. Before a core rewrite, move the affected-interval work
from step 5 into the step 4 experiment. Keep per-goal outstanding counts and
field relevance beside the facts. Invalidate just the affected intervals on proof,
cut, visibility or generation changes. Keep typed dependencies for missing inputs,
refresh paid holes on a changed Standings snapshot, and refresh scores when rates
change. Count updates and invalidations in the combined facts plus competition
budget (33k on LIKE). Recheck every winner, including trials and ties. Stop there
if that test misses. Only then integrate the relative slots of step 3, followed by
dense wakes and the window experiment. Folding turns alone cannot rescue the target.
