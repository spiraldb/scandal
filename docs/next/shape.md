# Compile the alternatives once per shape

**Compile alternatives and wake only their consumers.** Free placement and wiring would still
leave 243k instructions per visited region on lineitem LIKE. The lattice must also stop retracing decisions.

At `af8668c0` I built just `scandal-next-vortex --example lattice` with Ohm 1.100.0-18,
`-Zohm-defaults=no`, release, LTO off, 16 units, default features including the counters
dev dependency. Same SF30 prefix as `ngates/sn-single:docs/next/rounds/single.md`
(`bench/single/li.parquet`, 49 groups) and ClickBench `hits_0.parquet` (9).
`lattice FILE counts CASE` checked ordered values or merged sums against the reference.
Then one resident zero-clock Serial replay per case with Callgrind 3.22.0.

```sh
valgrind --tool=callgrind --separate-callers=3 --collect-atstart=no '--toggle-collect=*lattice*measure*' \
  '--dump-after=<scandal_next::lattice::Lattice as *Frontier*::next' ./lattice FILE serial CASE
```

All matched. LIKE finished with a Valgrind brk growth warning. Each scan's counted recipe calls
also match the dumps. Serial requests uncovered ranges separately. Two columns can mean four
reads here. Count only inclusive Ir in the concrete `Lattice::next`, once per dump. This excludes
file open, query setup, the split itself, driving and running recipes. Divide by **visited** regions,
including the single rejected tail. Q bind is `Lattice::new` once, shown separately.

| Query and case | Rows or keys | Reads / bytes / recipes | Regions | Turns | Q bind | Planner Ir | Ir/region |
|---|---:|---:|---:|---:|---:|---:|---:|
| LIKE · `like` shipmode LIKE '%AIR%' → linenumber | 1,720,620 | 202 / 3,383,526 / 1,138 | 49 | 696 | 78,773 | 20,004,806 | 408,261 |
| Half · `half` orderkey < 3,000,000 → linenumber | 2,999,666 | 54 / 619,029 / 285 | 26 | 164 | 78,991 | 3,898,613 | 149,947 |
| Sum · `sum` group by returnflag, sum linenumber | 3 | 204 / 2,174,535 / 1,043 | 49 | 404 | 35,016 | 18,714,474 | 381,928 |
| Hits · `one` WatchID < 4658028103342584113 → RegionID | 9,999 | 18 / 8,404,067 / 74 | 9 | 94 | 106,663 | 1,252,969 | 139,219 |

Why higher than sn-single's 332k on LIKE and 230k on Sum? Here `Placed::boundary` asks for
ranks even with no usable internal end. `Rows::split_at` costs 2.53M on LIKE, 45,127 in turn 10
below alone. Sum rediscovers fields and builds the group recipe locally (2.71M Ir), taking
404 turns against 306. The 71% in that branch's `parallel.md` is the planner's share of
excess instructions on threaded full-file Half. It cannot predict CPU here.

## The seventh row group

Serial interleaves groups. Read the **local turn / dump number** down each section, matching
the seventh adjacent cut, field placement, test and emit in row order. Parentheses count newly
laid recipes. Each Enter has a following odd turn (next dump) just returning Slots with the
frozen selections. The odd row gives its cost **each**. Totals include all of them.

Charge each call subtree once at the following boundaries under `next` and `advance`
(including inlined resume). Open up `choose`, `cover/reduce` and `aggregate/columns` as well.

* **Q** repeats query work. Count context setup/drop, `uses_table`, field ordinal lookup and group recipe construction.
* **S** repeats shape work. Place includes field factories, visits, paths and offer discovery.
  Wire includes Layout, candidate binding, direct project and their dependencies. The lists column counts explicit
  Candidate vector growth, conversion and drops under choose.
* **R** depends on this region. Price is the rest of choose, including checking unpaid inputs.
  Facts includes learning, descriptions, row operations, coverage, eligibility and boundaries.
  Loop is the remainder including notices, copies, maps, counters and dispatch.
* This is attribution by purpose. Inlined work stays with its caller. S includes filling actual
  spans and keys. R includes temporary candidates. Only the structural part of S can move.

| Turn/dump | What this call decides or submits | Ir | Q | S place | S wire | S lists | R price | R facts | R loop |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| LIKE 1/73 | Cut the next live group from the suffix. | 7122 | 941 | 30 | 300 | 18 | 982 | 1733 | 3118 |
| LIKE 2/85 | Place both fields, weigh maps, need shipmode entries (2). | 95161 | 941 | 53061 | 6197 | 1211 | 19901 | 5722 | 8128 |
| Odd 3–13 | Slots, each. | 693 | 0 | 0 | 0 | 0 | 0 | 0 | 693 |
| LIKE 4/95 | Price the table at its known size, buy LIKE on seven values (1). | 46056 | 941 | 719 | 8209 | 1106 | 26085 | 3722 | 5274 |
| LIKE 6/97 | Meet the entry proof, still need the code description (1). | 43889 | 941 | 1057 | 4091 | 1443 | 13895 | 15610 | 6852 |
| LIKE 8/105 | Place six leaves, reprice, open six, decode and gather truth (8). | 69436 | 941 | 16006 | 20537 | 4727 | 13935 | 5864 | 7426 |
| LIKE 10/107 | Settle the mask, find the end, release output table and code description (3). | 76370 | 941 | 30 | 18071 | 0 | 0 | 51703 | 5625 |
| LIKE 12/116 | Bind six opens, one selected decode and the pack (8). | 49734 | 1079 | 107 | 35401 | 0 | 0 | 8374 | 4773 |
| LIKE 14/118 | Record emit cost and close. | 6087 | 941 | 0 | 0 | 0 | 0 | 469 | 4677 |
| **LIKE** | 14 turns | 398013 | 7666 | 71010 | 92806 | 8505 | 74798 | 93197 | 50031 |
| Half 1/37 | Cut the next live group. Its test is already proved. | 7777 | 941 | 30 | 300 | 18 | 1103 | 2146 | 3239 |
| Half 2/41 | Place both fields for cuts, release only linenumber table and code description (3). | 78661 | 941 | 52462 | 15385 | 18 | 948 | 4802 | 4105 |
| Odd 3–5 | Slots, each. | 693 | 0 | 0 | 0 | 0 | 0 | 0 | 693 |
| Half 4/44 | Install six pages, bind opens, decode and pack (8). | 42000 | 1079 | 107 | 32046 | 0 | 0 | 4594 | 4174 |
| Half 6/46 | Record and close. | 6072 | 941 | 0 | 0 | 0 | 0 | 466 | 4665 |
| **Half** | 6 turns | 135896 | 3902 | 52599 | 47731 | 36 | 2051 | 12008 | 17569 |
| Sum 1/50 | Cut. No filter. | 6566 | 941 | 30 | 294 | 18 | 466 | 1399 | 3418 |
| Sum 2/56 | Place both fields, test key certification, price zones, describe linenumber codes and get entries (3). | 104597 | 10455 | 57234 | 8653 | 1230 | 14373 | 5648 | 7004 |
| Odd 3–7 | Slots, each. | 705 | 0 | 0 | 0 | 0 | 0 | 0 | 705 |
| Sum 4/62 | Learn entries and description, repeat coverage and pricing, request the returnflag pair (3). | 103148 | 19391 | 10842 | 10172 | 10459 | 27104 | 10802 | 14378 |
| Sum 6/67 | Learn second pair, repeat, bind twelve opens, two code runs and grouped emit (15). | 140765 | 26471 | 15594 | 39142 | 2808 | 28452 | 11091 | 17207 |
| Sum 8/69 | Record the partial batch and close. | 7900 | 941 | 0 | 0 | 0 | 0 | 604 | 6355 |
| **Sum** | 8 turns | 365091 | 58199 | 83700 | 58261 | 14515 | 70395 | 29544 | 50477 |
| Hits 1/56 | Cut. WatchID still undecided. | 7112 | 941 | 30 | 300 | 18 | 982 | 1733 | 3108 |
| Hits 2/64 | Place fields, compare evidence with exact, ask for packed WatchID (1). | 41621 | 941 | 14860 | 5808 | 694 | 6274 | 5722 | 7322 |
| Odd 3–9 | Slots, each. | 705 | 0 | 0 | 0 | 0 | 0 | 0 | 705 |
| Hits 4/70 | Install its one page, reprice, bind open, decode and test (3). | 26872 | 941 | 108 | 7279 | 1500 | 5312 | 6385 | 5347 |
| Hits 6/72 | Settle, release packed RegionID on survivors (1). | 20688 | 941 | 30 | 8654 | 0 | 0 | 6630 | 4433 |
| Hits 8/78 | Install its one page, bind open, selected decode and pack (3). | 18557 | 1086 | 87 | 7213 | 0 | 0 | 5780 | 4391 |
| Hits 10/80 | Record and close. | 4895 | 941 | 0 | 0 | 0 | 0 | 469 | 3485 |
| **Hits** | 10 turns | 122565 | 5791 | 15115 | 29254 | 2212 | 12568 | 26719 | 30906 |

For LIKE, Half and Hits, file turns 1–4 name sources, buy the footer zone table, ask for
it, apply it and cut the first group. In that order they cost 1975/18674/693/116148,
1975/18710/693/90195 and 1987/18679/705/65498 Ir. Sum names and cuts in 1987/8631.

**Half's exception matters.** The table passes 24 groups, leaves one mixed and excludes
24 together (dump 153 closes them for 1983 Ir). For group 25, cut 145 costs 7122.
Dumps 149, 151, 154, 156, 158, 160, 162 and 164 respectively buy the local map (104708),
buy page statistics (103282), refine using the index (119004), request dictionary entries
(69776), bind the residual page test (77594), release output (24776), bind three opens,
decode and pack (30440), then close (5354). Seven Slots cost 693 each. Total 546907.
In 151 and 154, `learn` costs 56272 and 78242, including 40417 and 43056 in `ZoneTable::compare`.
Test binding the typed comparison once and applying it directly to each bounds array in step 5.

## Who owns each decision

Numbers follow [owner.md](owner.md) plus row 20 (no global lock) in the binding scandal-next copy.
Formats declare plans, keys, scopes and pure recipes. The engine compiles, prices, schedules and releases.

**Q, one bound scan (15).** Extend the existing root splits in `Lattice::new`. Bind the host's
Emit, including expressions, grouping and UNNEST. Store field uses, validity-only paths, aliases,
`uses_table`, output order, group kernel and each required or advisory test with its written
predecessors. Intern equal bound parts across shapes so discovery order cannot rename a use.
Keep ExecutionCtx scratch per worker and reset it between uses.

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

Combine Enter and Slots in one submission, preserving the check for tighter advice and the
chance to publish a suffix first. This takes LIKE/Half/Sum/Hits to 8/4/5/6 calls including
the cut, saving only 4,158/1,386/2,115/2,820 Ir directly. Hits 4 and 8, Half 4 and LIKE 8
and 12 resume because a description had to come back. Validate and continue at the dependent
step under the lease. Output can wire directly, guards still reprice if alternatives change.
LIKE 4 learns cardinality, 6 learns truth and 10 settles rows. Retain all three decisions.
Sum 4 and 6 learn both descriptions and entries. Submit both pairs together only if neither
can eliminate or reprice the other. Actual waits still yield. When rank and ownership allow,
cut and start together. Hits can then take three planner decisions (start guard, start output,
close) plus two local description resumes. Charge all five even if they bypass `next`.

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
compilation over all visits. Step 1 assumes 49k saved on LIKE ranks. Step 7 recovers part of a 7k cut.
The steepest bets on LIKE are 12k for 23 slot bindings (520 Ir each) and 11k for six choices
(1,830 each). Measure both before changing the core. If they miss, folding turns cannot close the gap.

| Step and focused differential test | Budget | LIKE | Half | Sum | Hits |
|---|---|---:|---:|---:|---:|
| 0 Current replay | measured | 408 | 150 | 382 | 139 |
| 1 Bind Q and defer rank, vary group keys and batch cuts | Q 1 each | 353 | 147 | 323 | 134 |
| 2 Borrow declarations, alternate A/B/A and force eviction | place 7/5/8/3 | 289 | 101 | 246 | 121 |
| 3 Share Program, cut across aliases, refine and overlap masks | wire 12/7/11/5 | 206 | 59 | 198 | 97 |
| 4 Score edges, perturb rates, trials, paid holes and ties | lists + price 11/3/12/5 | 133 | 56 | 125 | 85 |
| 5 Update coverage by changed interval, test lists, deletes and tight bounds | facts 22/15/17/23 | 104 | 50 | 100 | 69 |
| 6 Dense wakes and combined turns, permute More, failure and cancel | loop 6/4/6/5 | 59 | 35 | 55 | 42 |
| 7 Window experiment, sparse verdicts and backpressure | save 3/1/2/2 | 56 | 34 | 53 | 40 |

At each step replay the same admissions, arrivals, generations, prices and trials against
`af8668c0`. Compare ordered goals including prerequisites before fusion, keyed reads and bytes,
recipe counts by kind, outputs and errors. Investigate any drift. Test late self-description
against its specification where the oracle fails. Pair worker CPU at equal width with those
counts. Only step 0 ran. Report maxima too. Neither 60k nor 20–40 µs is established.
