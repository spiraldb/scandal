# What a scan can share

The planner binds the query once. Each region keeps its own eligible rows and
active tests. Candidate and Layout still describe concrete work. The next
question is how much of placement and wiring can be shared between occurrences
with the same structure. Those two operations cost 158k instructions per LIKE
region. Even removing the entire choice would leave 246k, above the 200k target.

## Measured work

Use the SF30 prefix `bench/single/li.parquet` (49 groups) and ClickBench
`hits_0.parquet` (9). Build `scandal-next-vortex --example lattice` with Ohm
1.100.0-18, `-Zohm-defaults=no`, release, LTO off, 16 codegen units and the
default features including the counters dev dependency. Run through quiet.sh
on node 1. Check ordered values or merged sums with `lattice FILE counts CASE`.
For instructions use one resident zero-clock Serial replay per case, Callgrind 3.22.0.

```sh
valgrind --tool=callgrind --separate-callers=3 --collect-atstart=no '--toggle-collect=*lattice*measure*' \
  '--dump-after=<scandal_next::lattice::Lattice as *Frontier*::next' ./lattice FILE serial CASE
```

| Query and case | Rows or keys | Reads / bytes / recipes | Cell / Open / Decode / Eval / Emit | Regions | Turns |
|---|---:|---:|---:|---:|---:|
| LIKE · `like` shipmode LIKE '%AIR%' → linenumber | 1,720,620 | 202 / 3,383,526 / 1,138 | 305 / 588 / 98 / 98 / 49 | 49 | 606 |
| Half · `half` orderkey < 3,000,000 → linenumber | 2,999,666 | 54 / 619,029 / 285 | 83 / 148 / 27 / 2 / 25 | 26 | 164 |
| Sum · `sum` group by returnflag, sum linenumber | 3 | 204 / 2,174,535 / 1,043 | 308 / 588 / 98 / 0 / 49 | 49 | 306 |
| Hits · `one` WatchID < 4658028103342584113 → RegionID | 9,999 | 18 / 8,404,067 / 74 | 20 / 18 / 18 / 9 / 9 | 9 | 94 |

Count inclusive Ir in the concrete `Lattice::next` once per dump. Exclude
query setup, file open, the split itself, driving and execution. Divide by
visited regions, attributing a suffix to its first row. Half visits 24 proved
groups, a mixed group and the rejected suffix. Charge the whole production
`choose`, including forced cases, building competitors and dropping them.
The entry wait is separate. The [paired replay](rounds/choice.md) checks the
same 592 choices, keyed reads and ordered recipe inputs against the control.

| Case | Planner Ir | Ir/region | Max region | Choices | Ir/choice | Serial CPU ms |
|---|---:|---:|---:|---:|---:|---:|
| LIKE | 13,639,158 | 278,350 | 543,155 | 298 | 5,298 | 54.86 |
| Half | 3,418,527 | 131,482 | 399,889 | 56 | 2,200 | 13.40 |
| Sum | 10,329,817 | 210,813 | 504,711 | 201 | 4,504 | 92.85 |
| Hits | 970,135 | 107,793 | 188,825 | 37 | 2,014 | 8.62 |

Charge placement, wiring, candidate lists, price, facts and loop once each.
Inlined work stays with its caller. Price here also includes the separate
entry wait. The Ir/choice column above overlaps these columns.

| Case | Query | Place | Wire | Lists | Price | Facts | Loop |
|---|---:|---:|---:|---:|---:|---:|---:|
| LIKE | 236 | 68,967 | 88,793 | 1,507 | 34,321 | 45,477 | 39,048 |
| Half | 136 | 51,421 | 44,166 | 306 | 4,584 | 16,181 | 14,687 |
| Sum | 135 | 83,643 | 57,705 | 1,555 | 16,920 | 27,345 | 23,509 |
| Hits | 202 | 15,895 | 29,052 | 441 | 7,838 | 28,848 | 25,517 |

## Eligibility and competition today

`Eligibility` owns the row facts. A proof or exact result invalidates intersecting
selections and field relevance, including negative answers. A cut or a new advice
generation resets the region view. Rebuild on first use. The current cut keeps the
open test ordinals, their counts and the union that blocks projection. Visibility
comes from each enclosing delete plan. Describing a field or opening a dictionary
leaves the row answers intact. A dense stretch needs only its first live row to cut
by survivor count. Sparse stretches share rank indexes.

The proof generation owns each typed literal comparison. Apply it to canonical
numeric, byte string and boolean bounds with their validity masks. Preserve both
sides of a point until all overlapping maps agree. Other types use the array
comparison kernel. A changed dynamic literal gets a fresh binding.

One decision borrows the applicable offers in declaration order. A joint proof
requires the same goal, original extent and ordered unpaid spans. Two individually
spent maps can still win together. When the first has no missing bytes, a single
hole rules the partner out. `Missing` shares nested inputs in one flat span buffer
under the source listing for that decision. No result outlives its Standings
snapshot. The marginal quote still includes the core's paid extents and neighbours.
Keep only offers with a possible return, including trials, before allocating a
purchase. Take the sole legal continuation without quoting its exact inputs.

Half and Hits meet the 2,500 Ir target. LIKE and Sum still check possible joint
inputs, current rates, legal targets and row relevance. The active test list
avoids deriving settled conjuncts. Source declarations still need a walk to
discover competitors, including newly eligible dictionary entries. There is
no reverse index from a changed input to all its consumers in this representation.

## Who owns each decision

The [owner requirements](owner.md) include scaling without a global lock.
Formats declare plans, keys, scopes and pure recipes. The engine compiles, prices, schedules and releases.

**Q, one bound scan (15).** `Lattice::new` binds the host's Emit, guard paths,
aggregate table fields, key and measure ordinals, validity-only inputs, direct pack
order, group kernel and root tests. Each planner turn clones a pristine execution
context with the scan's kernel snapshot. Scratch stays private. An explicit batch
can require a survivor rank. Otherwise check for a possible internal end first,
using the earliest eligible column end for grouping and the latest for projection.
Concat coverage checks selected rows against the gaps between placed children.
Keep expression identities stable across shapes and preserve written predecessors.

**Proposed shared Program (3, 14).** Turn per-layout ops into typed steps on relative slots. Compile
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
Keep programs for the bound scan. Cache no occurrence data.

**Proposed concrete slots in Facts (1–2, 16–17, 20).** One region owner binds the original format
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
Use one shared index for crossing keys. Compile once per entry outside the gate. No global lock.
As in `ngates/sn-gate:docs/next/private.md`, keep private steps local until a wait or handoff.

Budget about 60 concepts including typed steps, reverse edges, fragments, format
tags, activated slot states and the scan cache. A bound ordinal still represents
a goal, and alternative inputs still express candidates. The dense array belongs
to one region. A parked region stays on its worker. Only an unstarted remainder
or a ready result moves. Address relative operands by occurrence minus the
part's base and keep committed keys across both sides of a cut.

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

## What to test next

Keep the common flat declarations and their programs together. Compare A/B/A
shapes, aliases, mixed pages and changed masks. Split at every legal page end
after every turn. Verify concrete keys and ordered dependencies, shared opens,
selection coverage, both halves of issued work and exact results. Account for
compilation over all visits. A cheaper binding alone cannot establish a saving
in placement or wiring.

Check each decision against the same admissions, arrivals, generations, price
snapshots and trials. Vary the second legal guard, evidence ties and last users
of shared inputs. Keep individual changes measurable before combining turns.
A local resume still counts as planner work. Pair physical work with CPU at the
same width. The scale review in the coordinating checkout sets the
ownership constraints. A region can cover several natural units. Proofs can
skip a rejected suffix before further placement. Keep the roles steady and
fetch ahead only when committed demand is dry. Never speculate on decode.
