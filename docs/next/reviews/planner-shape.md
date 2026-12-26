# The planner a reader has to learn

**Keep the lattice.** At `ngates/sn-facts 0195c12d` the decision model is close to what the owner requires. Give each plan occurrence one name, each question one owner and each result one key. I would refactor in place.
I count **60 → 52** on today's scope, **31 → 23** in the working vocabulary, **14 → 4** defined locally plus two reused names. Budget **56** for the full design below. Thirty total would leave one name after query and physical vocabulary alone.
This is a source walk and a proposal. No builds, tests or timing runs. `docs/next/rounds/lattice.md` reports 20,000 mixed cases twice and 24 serial file replays. The four cases from `reports/lattice-review.md` at 104a3a49 now run by default. Those results cover today's code. I used `owner.md` as binding, including byte lookahead (D71), and kept the joint proofs of `docs/next/reviews/codex-lattice.md` and the cost comparison of `docs/next/reviews/codex-roi.md`.
Paths below start at `crates/scandal-next/src`. L means `lattice/`, S means `L/region/slots.rs`, C means `crates/scandal-next-core/src/seam/`. The 2,375 lines are `lattice.rs` plus L implementation files through S:483. They exclude recipes, query binding, row algebra, seam and tests.

## One walk in call order

`SELECT city FROM trips WHERE a < 10 AND b = 7`. Use one dense struct, 12,288 non-null rows in three equal pages P, Q, R. City has three matching code leaves and one shared string table. Assume cold estimates, disjoint byte ranges, 1 byte/ns, hidden latency, a 128 KiB leaf for a and a 48 KiB coarse leaf for b. This is a hand trace with Parquet-style indexes.

1. **What did the host bind?** `Lattice::new` (lattice.rs:98–114), `BoundQuery::bind` (query.rs:48–112). Project is a bound pack. Bind city first, then split the AND into two Condition IDs and intern fields. Path is a logical ordinal chain. The physical input list indexes the bound fields. Neither condition can fail. No advice, generation zero, no limit.
2. **Where can a proof come from?** `Conditions::sources` (evidence.rs:100–117) joins paths, including nullable ancestors, to interested tests. Follow L/ledger.rs for pricing. `Visit::look`, `evidence/price::Demand` and top-level `ledger::Offer::choose` belong to the separate Scan loop.
3. **Which rows are mine?** `Frontier::open` gives core Region 0..12288 and `Facts::new` (L/region/mod.rs:33–77). Its `region::Rows` holds stretches, each with Known candidates and passes plus `condition::Facts` about possible values. All rows live, no test proved. Rank defaults to first row.
4. **Which occurrence owns a value?** `visit` puts a Group on the path. Place is a core Node, its own declaration and a range. Held cells get declarations, retained bytes stay available. `collect` uses `Plan::zone_cells` (evidence.rs:119–123) to record a Map for a's resident zone. A declaration costs no read. The similarly named `seam::Placed` is a separate walk.
5. **How does a byte get a name?** `next → Slots::name` (S:473–481) enters scope 0 with sources by object and revision. `receive` accepts Made notices. `advance` checks pending results, generations, remaining rows, wrappers and density before touching fields.
6. **How far down?** `Group::fields/boundary`, `Column::visit` and lattice.rs:179–225 place fields, probe just the first live piece under competition and defer output descent. The span fits one batch. b offers a page ZoneTable needing column and offset indexes, and a finer Concat needing just offsets. See `scandal-next-parquet/src/{file.rs:151–169,stats.rs:141–158,pages.rs:47–76}`.
7. **What is still owed?** `choose` (L/ledger.rs:190–402) makes exact Goal::Test candidates for both. `legal` gates fallible tests. Slots::demand/unpaid subtract retained and paid needs. Standings quotes the union of spans and exposed delay. Link converts to time. Ledger predicts rows rejected separately from whole batches emptied.
8. **Which move wins?** Two legal exact steps compete with optional candidates. With ¼ expected coverage, 1.5 ns/B including decode and 3 ns/row, a's resident zone earns ¼ × (131072 × 1.5 + 12288 × 3) = 58,368 ns before guard discount. b's 512 B index pair saves at most 27,648 ns on the same estimate. Refining fully demanded b earns zero. Buy a.
9. **Where did the choice go?** `Layout::cell/bind/push` (S:266–359) wires needs in dependency order. Work plus interval and selection find an Address with an Id (scope, slot). Program holds the matching recipe. Enter installs the layout, Slots requests it, Wait needs outstanding work. The core recreates that same identity as Key (C/id.rs:163–185).
10. **What changed?** Made returns the cell value. `learn → proof → Rows::learn → Facts::meet → Condition::judge` (L/learn.rs:88–160, region/rows.rs:208–222, condition/domain.rs:199–219). Runs intersect possible values. Only true remains under a's upper bound 9. All pass a without opening it. Record one observation.
11. **Which pages remain?** b's index now pays. Its bounds are [7,7], [8,9], [5,9]. P passes, Q dies, R still owes b. The two index cells cost about 544 ns together. The offset cell can be reused. Refinement can now save two thirds of the coarse read. It changes the walk through Goal::Field and exposes R's leaf. Only statistics proved anything.
12. **Can P start?** Yes, already on the refinement turn. `eligible/release` (L/release.rs:30–85, lattice.rs:235–246) computes live minus undecided, starts the table and P codes alongside refinement. Q needs nothing. R codes wait. An arriving description can also trigger `unlock` while a sibling waits.
13. **How does R finish?** `Layout::expression/lower/part` (L/parts.rs:32–160) splits b's test. Open once, decode a masked Piece in a compatible codec run, Eval the residual and return a selection. `Rows::settle` excludes failures. Suppose only 8193 and 8195 pass in R.
14. **How is output assembled?** Direct pack requests P and those two R codes, reuses P's decode, checks codes and selects entries (L/parts.rs:161–201). No dictionary predicate runs on a plain projection. `recipes/emit::pack` feeds Work::Emit. Close returns 4,098 root rows and the result key's slot. Last holders release scopes.

The repeated mental work is identifying the same occurrence in Group/Column/Place, the same purchase in Map/Candidate, the same coverage in `covered` and `undecided`, and the same dependency in price, layout and core Key. Keep the distinctions between a bound and an attained value, a possible row and a passed row, and root, entry and element coordinates.

## Where the 60 came from

I used the explicit inventory in `git show 104a3a49:docs/next/rounds/lattice.md`, updated by this checkout's round note. Enum variants count with their type. O counts the owner's required idea under its current name. B is vocabulary borrowed from query, plan, kernel or core. D is a decision we could revisit. Each appears once.

| Family | O · 17 | B · 26 | D · 17 |
|---|---|---|---|
| Query/data 14 | query, projection, condition, expression, split, row set | field, path, residual, selection | limit, rank, advice, generation |
| Physical 15 | plan, leaf, dictionary, zone table, visibility | shape, child, piece, run, codec, cell, need, retained bytes, wrapper, delete flag | |
| Decision/output 6 | | Link, Standings, partial, grouping, accumulator | Ledger |
| Execution 11 | frontier, scope, work, span | region, node, declaration, ask, recipe, value, source | |
| Local 14 | Lattice, Facts | | Goal, Candidate, Map, Group, Column, Aggregate, Reduction, Place, Id, Address, Slots, Layout |

For instance, the owner requires keyed decode and visibility. The core's slot protocol and the plan's flag edge implement those requirements. The inventory groups row representations together and omits Truth and the two meanings of Domain. The count measures the reader's vocabulary.

| Earlier decision | What it buys and what removal would cost |
|---|---|
| Limit in scan | Saves suffix work. A host-only limit may read every group and cannot protect surplus evaluations. Keep prefix accounting. |
| Rank (D65) | Good groups first tighten Top-N sooner. Row order alone reads more before that bound. Keep the free hint. |
| Advice (D36) | Lets a host recheck a changing predicate. Without it pruning waits for a fixed filter. Treating it as required could lose results under LIMIT. |
| Generation | Separates snapshots, results and feedback. Stale feedback can suppress a newly profitable index. An old entry mask may describe a different predicate. |
| Ledger (D59) | Learns CPU, rejection and empty batches. Static priors keep buying useless maps. Keep feedback outside truth. |
| Goal | Records what remains required after a shortcut fails. Removing it makes optional failure indistinguishable from a missing answer. |
| Candidate | Compares alternatives and attributes their results. Dropping it forces rediscovery or a fixed order. Keep it through completion. |
| Map | Caches a placed supplier, reach and consumers before pricing. Without it repeated discovery could recreate cells. Memoize the declared dependency on the occurrence and derive candidates directly. |
| Group | Remembers descent, wrapper flags and common cuts. Losing the path would revisit children or forget an outer delete. Keep the path on placed nodes. |
| Column | Caches sparse page children and their input quotes. A fresh walk repeats opens or O(pages) estimates at every cut. Share the same placed tree. |
| Aggregate | Rebinds measures as a pack, stores paths and identities. Removing that binding outright loses argument pruning and empty scalars. Bind once in BoundQuery. |
| Reduction | Packages Groups, Distinct or One with mixed answers and ownership. Removing shortcuts loses whole-zone wins. Represent them as competing recipes with owned partials. |
| Place | Gives repeated physical occurrences different names. A plan pointer alone aliases siblings. Extend Placed to preserve root offsets, held declarations and independent domains. |
| Id | Cheap dense wiring. Full keys cost more to copy and hash. Keep dense handles private to core. |
| Address | Finds prior selections so a subset narrows and overlap decodes only holes. Pure equality repeats decoding. Index the existing Key by work and interval. |
| Slots | Remembers declarations, byte holes, continuations and results across turns and cuts. Stateless resubmission loses reuse and one-shot notices. Give each item one owner below. |
| Layout | Assembles a complete topological batch before asking. Per-edge submission risks half-published work. Keep atomic validation at the core boundary. |

## Smallest shape I would ship

Keep the 46 shared names. Retain Lattice, Facts, Goal and Candidate. Use the already existing Placed and Key at this boundary. This removes eight names from the reader's path. The core still needs private slots. For the extended scope count four more ideas explicitly, Bloom negatives, separate validity, list mapping and byte-only lookahead. Unnest and advice already exist.

```text
Lattice { root, sources, query: BoundQuery, order, batch, expressions, session, ledger }
Placed<R,D> { plan: Plan<R>, node, decl, scope, path, domain: D, origin, range,
              held, children[edge], declared_inputs, evidence, continuations, cached_spans }
Facts { walk: Placed, live: RowSet, runs[path], passed[goal], partials[measure,range],
        best[measure], versions, remaining, pending[key] -> candidates, retired, output }
Goal<T> { kind: Test(expr) | Advise(expr,version) | Reduce(keys,measure)
                | Emit(expr,segment) | Finish(query.emit), range, requires: [Goal] }
Candidate<D,T> { targets, reach, selection, route: Required | Optional, kind, version,
                 result: Key<D,T>, inputs: [Key], spans, recipe, tested }
Key<D,T> { work: (declaration, operation, expression, version, result_kind),
           domain: D, interval, selection }     Bytes = (source, revision, range)
Ledger[(kind,path,goal,version)] = (cpu, tested, rejected, settled, empty, batches, trials)
```

These are field sketches. Runs keep possible values and references to original exact statistics. A partial records the measure, original interval, sole contributing position and value. Output is open, submitted with a frozen selection, or ready. Rank is derived from runs. The builder alone pairs typed inputs with a recipe. Price is derived at each choice.
Today `Candidate::open` changes the goal to Entries or Open (lattice.rs:85–94). Empty maps signal required work, and empty parts on a map signal discovery (L/learn.rs:21–26). Make discovery an input of the original candidate. A goal describes the obligation through every retry.
Formats declare scoped names, legal edges and cuts, named inputs, evidence and pure recipes. Placement validates types and counts, resolves shared declarations before a cut and keeps a root origin even where `seam/place.rs:115–142` resets a column to zero. A format never chooses an offer. Keep row-plan versus field-plan typing.
Only a checked split can lift Entries(decl) or Elements(decl) to Rows. Constructors bind result type and domain to a key, including expression semantics and generation. An advisory result can only exclude. Only a proof of coverage can build an output decode. Forecasts cannot construct proofs.
**One seam change is real work.** Submit one validated, dependency-ordered set of scoped keys with recipes. Core interns to local slots, reports Made by key, lends completed inputs and indexes overlapping selections. Reuse paid intersections by rank and decode the difference. Keep contiguous pieces in one compatible run. Keep lookup local to held scopes. C/step.rs:314–344 currently rejects a duplicate key in a second layout, so simply deleting the planner index would fail.
S:274–275 holds a submission to its longest end. Instead give each key its declared lifetime. Predeclare crossing dependencies in a common ancestor. Last holder releases keys, results and byte pins. Cache declared spans on Placed. Quote and submit from the same needs and retained-byte holes. Hints affect price only.
Use a typed More result for discovery, replacing the Vec<Need> downcast (S:192–219,347–353). Keep the accumulated inputs and key each successive discovery by declaration and stage. The consumer can bind only a completed description. Invalid, cyclic or empty extensions fail the requesting route. Optional failure retires that route. A required user of a failed key still sees failure.

```text
next(region, f, made, view):
  for (key, result, ns) in made:
    ledger.charge_once(key, ns)
    for c in f.pending.take(key):
      match result:
        Error(e) if c.optional: f.retire(c)
        Error(e): return Fail(e)
        More(needs): f.walk.extend(c, needs)
        Description(plan): f.walk.replace_checked(c, plan)
        Evidence(data): f.meet(c.reach, data)
        Selection(pass): f.settle(c.targets, c.selection, pass)
        Partial(value): f.claim_once(c, value)
        Output(value): f.finish(c, value)
        Input: f.wake_consumers(c)
  loop:
    f.refresh_versions_and_rejudge_changed_runs()
    f.credit_completed_and_withdraw_obsolete(ledger)
    if f.ready_for_close(region): return Close(f.output.rows, f.output.key)
    if f.can_split_prefix(): return Cut(f.boundary)
    if f.empty_without_result_due(): return Close(empty, none)
    if view.exploration_budget_spent(): return Requeue
    window = f.next_live_window(view.budget)
    goals = query.unmet(window, f)
    blocked = union(live_rows_owing_each_required_guard(goals, f))
    ready = f.covered_nonempty_segments(window, blocked, f.remaining)
    moves = split.legal_steps(goals, ready, f.walk, f).unissued(f)
    if moves.need_probe(): first = Visit(moves.first_live_piece)
    else:
      exact = moves.cheapest_required_prefix(ledger, view)
      first = moves.best_positive_saving_over(exact, ledger, view) or exact
    if first is Visit(edge) and no_independent_ready_work(ready):
      f.walk.expand(edge)
      continue
    batch = combine(executable_steps(first), independent_ready_steps(ready))
    if batch:
      keys = batch.bind_until_unknown_input()
      f.subscribe_and_freeze_final_selections(keys)
      return Submit(keys, f.known_span_hints())
    if f.has_outstanding_work(): return Wait
    return Fail(missing_exact_continuation)
```

The core calls this loop on admission and completion. `continue` restarts at changed facts. If discovery spends the turn's budget, requeue the frontier explicitly. Wait always has a wake source. Check every affected segment over its full logical extent on each transition, even while a sibling waits. With a visit pending, submit any independent ready work and resume discovery on reentry. The final join consumes keyed segments in selection order.
Quote ns as CPU (including gather and extra group batches) + marginal union bytes / bandwidth + exposed dependency delay. Compare signed costs before clamping. Already issued reads are sunk. Sum benefits across reachable uses in scope and credit a joined byte only if its last use disappears. Row rejection saves CPU, whole empty batches can save I/O.
Keep the current two legal exact steps. Skip pricing a forced step. For an optional route compare its price plus expected remaining exact work against the best legal exact order. Include the best competing purchase it could displace (D59), and a cheaper guard that could erase it. Price complementary inputs together. Reprice More before buying it. Learn from released work with one prior sample and occasional trials. Always retain an exact route.
Meet facts on intersecting runs, rejudge affected whole conjuncts with SQL true/false/null possibilities, nullable ancestors, NaNs and the host comparison mode. Reject when true is impossible. Pass only when true is certain. Clip to the tested subset. Today's `region/rows.rs:358–363` records every surviving candidate in a tested stretch, safe only when the test covers all its outstanding rows. A narrower scheduler must record only the actual passes.
Cut once in root coordinates. Split live, passes, pending consumers and owned coverage together. Do not divide an undecided projection leaf or a group reduction across incompatible dictionary domains. A whole-zone partial contributes only on the side with its original first row. Both sides remember the coverage. Only cut a limited prefix once its reservation is final. A cut can leave that prefix’s output running on its frozen selection. Close itself is final, including for empty batches.
Core workers keep their frontier, I/O or CPU role until blocked or above the high mark. Refill the eligible queue furthest below its low mark. Measure cover from queue length and drain rate, include flight time for reads, bound exploration by the resulting deficit and memory. Hosts supply reads and measurements. The loop has no clock, I/O or futures.

## Instances of the same rule

| Case | What the goal or its input permits | At 0195c12d |
|---|---|---|
| Zone map | Any node offers scoped bounds or counts for affected paths. Combine even on unequal cuts. | Zones are the sole explicit Evidence variant. Tree and column kinds price separately. |
| Page index | Page bounds are smaller zones. Offsets also offer a cheaper layout. Both share one input. | Statistics ordinary, refinement has its own fraction formula and Field transition. |
| Bloom | A compatible negative membership test rules out equality. A hit proves nothing. Preserve expression and null semantics. | Absent. No general membership offer. |
| Dictionary | Compare safe evaluation once per shared entries key plus gathers against per-row cost. Fallible parts see only demanded rows. Only universal proof or checked code lookup crosses to rows. Include null codes and null entries. | Dict is structural. Special Map, share threshold, table domain, 64K Eval ranges and paid lookup in parts. Entries still materialize as a cell. |
| Deletes | Each Deletes(child, deleted-plan) adds a required `!deleted` test. Any safe rejection can spare its read. All visibility and written predecessors guard a fallible test. | Special wrapper pending masks, empty path, boolean zone logic and Visible branch. Plan also constructs stored for the parallel scan. |
| Validity | A named Boolean child feeds null tests and counts or masks a child value. Invalid need not mean rejected. | Struct validity works. Separate primitive validity lives in `docs/next/planner-validity.patch`. |
| List | Length needs validity and offsets or sizes. Other splits map selected parents into element ranges, then gather or reduce. ANY needs one witness or all elements to disprove. ALL is dual. Preserve null and empty lists. | Split and Residual know lists. No List shape or live element walk. |
| Limit | Prefix dependency on proved visible rows. Count the proved prefix once before publishing its remainder. After N passes the suffix is irrelevant. With UNNEST count after element and post filters. Keep hard limit exclusive of advice. | Special atomic remainder, boundary and reservation paths, unnest recipe slices results. |
| Top-N or join | Monotone, usable advisory test may only exclude. Rejudge retained facts and reconsider declined offers at each generation. Host rechecks. A growing build-side set cannot reject. | Dedicated tightening, Advice and Rank. Resident rank reads no bytes. |
| Aggregate | Always bind host Emit, including keys and measures. An exact fully selected, visible zone with known group key or scalar can supply a partial. Otherwise use exact arguments. Keep safe-prefix checks, beaten extrema and proof every DISTINCT entry occurs. | Aggregate rewrites to Project before binding. Separate tables, best, through, Reduction and cut policy. |
| Covered segment | A segment is eligible once all its root rows are rejected or have passed every guard. Skip empty segments. Finish joins computed expressions or expands UNNEST. | Early release, unlock and final lowering overlap. L/release.rs:53–70 can start entries even when no whole code leaf is clear. Gate projected entries on the first eligible code segment. |
| Ahead | A known span with use probability is a revocable hint only. Core may issue it if reads are drying up, no required or evidence read waits and expected hidden delay pays for waste. No recipe or decode. Withdraw unsent hints at close. | Missing from C/mod.rs Ask. `likely` affects price. |

Keep direct packs, dense counts and grouped kernels. Bind project, aggregate and unnest expressions to the same splitter. Merge partials in the host. Schedule the scalar identity once even at zero input, using the current bookkeeping position with an empty selection until the seam admits an empty root. Grouped empty input produces no groups.

## Three decisions I would attack

Calculated examples. The first two assume disjoint spans at 1 byte/ns and no exposed wait. They compare policy choices at equal facts. The third prices a capability missing today.

1. **`WHERE x=7` on sorted pages.** Suppose the ledger learned a 1 KiB tree map settles one group in five. A 10 KiB column map settles almost all, against 100 KiB exact. Different spans, same test. L/ledger.rs:328–401 gives the larger map much greater net savings. D59 lookahead buys the small one first since 1 + 0.8 × 10 = 9 KiB. On a mixed group needing the second map, lose one dependency wave and 1,024 bytes. Clustered misses extend the loss.
2. **`SELECT k, SUM(v) FROM t GROUP BY k`** with 32,768 rows, four resident constant-key zones alternating two keys, one 256 KiB k leaf and one unpaged v leaf. Today's `worth_cut` keeps one pass since 32,768 < 3 × 32,768. Unified pricing also credits the avoided k read, assuming cold CPU of 3 ns/row and no known repeated unpack cost. 262,144 + 98,304 ns beats three extra batches at 98,304 ns each. With a codec unpacking all v per selection at 200,000 ns per call, pay three extra decodes and emits. Extra unpack alone exceeds the modeled key saving by 239,552 ns. Learn by codec and selection before enabling that change.
3. **`SELECT payload FROM t WHERE flag`** on a remote last group. Nearly every earlier group passed. With flag in flight and no other reads queued, even a 1 ms overlap at 99% use justifies risking a 1 MiB payload at 1 byte/ns (990 µs expected gain vs 10.5 µs waste). The flag rejects this whole group. Today only flag is read. Lose 1,048,576 bytes, one request and its memory until release, zero extra decodes. Never count speculative bytes as required work.

## A sequence with a green gate at each step

Estimated changes against the 2,375-line boundary. “Moved” is code still needed elsewhere. Net deletions allow for replacement code. Steps 2–5 would delete about 335 lines and move 320, leaving about 1,720 here before extensions. No saving claimed for the parallel scan. Keep each step independently revertible.
1. **Freeze the contract** (60, zero production lines). Capture the trace above, split ownership, failures and current decisions on the three cost cases. Preserve existing assertions. Reproduce the baseline before proceeding.
2. **One checked placement** (−2 → 58, about 45 lines deleted, 80 moved). Replace Group/Column/Place with extended Placed. Share child lookup, memoization and clipping. Gate on nonzero group offsets, shared tables across cuts, stable declarations and ≤1 visit among 10,000 pages under a rejecting guard.
3. **One binding and coverage record** (−2 → 56, about 55 deleted, 60 moved). Remove Aggregate and Reduction by binding Emit once and deriving recipes from per-measure claims. Preserve cut prices initially. Gate on crossed whole sums, empty scalars, DISTINCT, checked sums and grouped partials.
4. **One purchase and release path** (−1 → 55, about 110 deleted). Remove Map, price and bind the same dependency list. First test and fix partial settling together. Then fold visibility into guarded tests and derive leaf readiness once. Gate on More changing winners, learned empty guards, overlap reuse and early covered siblings.
5. **Keyed submission** (−3 → 52, about 125 deleted, 180 moved). First prove equivalent core submissions against Enter/Slots in serial. Then switch the frontier and retire Id, Address, Slots and Layout in favor of Key. Preserve observable key and failure checks. Gate on cuts in flight, dropped reads, last-holder release, scope exhaustion and Loom for shared changes.
6. **Extend separately** (+4 → 56, zero deletions budgeted). Add validity, list, Bloom and ahead one at a time with nullable, empty, false-positive, cancellation and dry-queue tests. Trial the D59 comparison and unified cut price separately after step 4 (zero name or deletion credit). Do not make the seam rewrite a prerequisite for shipping these features.

After each step run focused tests including `a_chunk_that_describes_itself`, both 20k mixed modes, `SCANDAL_CASE_COUNT=2000 generated_cases` and 24 paired file checks for rows, errors, states, reads, bytes, decodes, evaluations, emits and thread CPU. Require independent review. Explain surprises under D53.
For example, constant keys predicted cheaper grouping. The false assumption was free cuts. Hits Vortex sum fell from 123 emits and 252 decodes to 2 and 8 at the same 263,472 bytes after pricing fragmentation. Preserve that win and Hits Parquet sum's seven saved reads. If the core change only moves complexity or raises CPU, stop at 55. No third rebuild.
