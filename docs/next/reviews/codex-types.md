**I found no wrong-row counterexample with honest evidence and monotone advice. I would send this back.** The lifetime of knowledge is better, but touching one stretch can still take work proportional to every preceding page. There are also two ways to lose pruning with evidence already available.

Read-only review of `fb46c843..d531bbf6`, including the previous review, the report and the existing measurement records. No builds or tests. Rust paths below are relative to `crates/scandal-next/src`.

## Findings

### 1. Correctness and progress

**1. High — Nullable parent evidence can still be missed or cause a redundant wait.**  
`evidence.rs:159–162,249–253,309–326,348–351`, `explore.rs:620–635,684–715`.

Take `parent_zero_finishes_inner_dictionary` from `tests/implications.rs:11–23`. Put its nullable struct `s` beneath a one-child `Concat`, leaving the evidence on the inner struct. The `s.x` walk refuses the path `s`. The validity walk for `s` doesn't select the condition on `s.x`. The known zero count is missed and `s.x > 0` needs the payload.

Conversely, with two parent tables directly on `s`, one resident zero and one outstanding, the outstanding table can still block while `s.x` remains open. Its only useful fact is already known.

**Smallest fix:** Match nullable prefixes on the leaf's walk and retire outstanding parent sources as soon as their validity premise is established.

**2. High — Adding a weaker table can destroy a joint proof.**  
`evidence.rs:222–239,286–301`, `condition.rs:319–324`.

Use `a=2, b=1, a<b`, with matching cuts and the minimum of A and maximum of B on their fields. Add a struct-level table for A containing only counts. Grouping now puts all three tables together. Binding finds the first A table and stops even when its minimum is unavailable. The field pair that could reject the row independently loses its proof. Arrival order can produce the same effect.

**Smallest fix:** Bind each statistic from a usable source with those cuts. Preserve stronger evidence when another source supplies only part of it. Use the same binding for tightening.

### 2. What the CPU increase measures

I checked the saved five pairs per case, including the probe boundaries in `target/probe.py:23–30,43–54`. Summing the case medians for each component separately gives:

| Timed work | b90160f5 | HEAD | Increase |
|---|---:|---:|---:|
| Zone proofs | 9.54 ms | 10.41 ms | 0.87 ms |
| Dictionaries | 4.52 ms | 6.51 ms | 1.99 ms |
| Exact filters | 400.23 ms | 405.87 ms | 5.64 ms |

These medians need not add to the report's median of combined times.

**3. Medium — Dictionary admission still has two different cost models.**  
`evidence.rs:183–190,213–220,248,262–271`, `condition.rs:352–369`, `docs/next/rounds/types.md:203–225`.

The thirteen additional evaluations are explained. They tested 398,465 additional entries and account for 1.53 ms. Eleven of the twelve additional `hits_user.p` trials rejected their rows, saving 18 reads. Restoring the old cutoff would throw that benefit away.

But a resident dictionary is compared with candidate count and a bought dictionary never is. One row containing 7 with an honest dictionary `[7,8]` can therefore need its payload when the dictionary is resident and avoid it when the dictionary is fetched. Furthermore, all newly ready dictionaries are filtered before any newly ready bounds are applied.

**Smallest fix:** Remove the resident-only cutoff. Apply available counts and bounds first, then evaluate a dictionary once if its condition still has open rows. Keep the decision independent of arrival order.

**4. Medium — The proof timers contain new work, but the largest measured increase is inside unchanged exact evaluation.**  
`condition.rs:315–340,361–369,384–406,591–595,645–667`, `evidence.rs:216`, `region/rows.rs:139–144`.

For each conditional table with counts, the branch constructs separate zero-null and all-null masks. A 1,000-zone table means 2,000 count inspections, plus 1,000 temporary `ZoneStats` per bound count slot. Root conversion moved inside the proof timer. Dictionary evaluation now asks for validity on every trial and can clip all overlapping facts inside the timer when checking a decisive result.

Parquet supplies nonnullable dictionary entries (`crates/scandal-parquet/src/pages/dict.rs:327–359`). Its validity check is cheap. The separate traces found no first-null executions. Neither explains a second predicate pass.

The saved records narrow the unexplained dictionary increase considerably. `q1` and `hits_counter.p` account for 0.344 ms of the remaining 0.455 ms at unchanged call counts. The latter's separate trace contains only **23 entries across nine calls**. Meanwhile `hits_like.p` alone spent 3.84 ms more inside exact filtering at the same 38 calls (`target/study-results:11–15,51–55,71–75`, `target/diag-summary.log:28–30`).

**Smallest fix:** Derive count masks once when validating the table, bind synthetic zero directly, and query only the requested validity fact. For the residual CPU difference, replay identical encoded inputs under the two exact evaluators. The existing measurements cannot establish its cause. Charging the surrounding stretch operations to that timer would be incorrect.

**5. High — Ordinary scans repeatedly reconstruct information already in hand.**  
`evidence.rs:197–213,316–326`, `condition.rs:256–260`, `batch.rs:129–138,198–212`, `region/values.rs:92–96`, `region/rows.rs:241–248`, `region/mod.rs:130–143`.

Assume 105 projected columns including the filter, 1,000 aligned pages each, with the 1% survivors distributed across every page.

| Work | Count |
|---|---:|
| Page visits | 105,000 |
| Visits unrelated to the predicate | 104,000 |
| New arrival-vector entries if each page offers one zone source | 105,000 |
| Redundant live-selection constructions and coverage checks | 105 per output batch |
| Extra stretch conversions with one surviving stretch per page and multi-page batches | 105,000 |

Empty zone offers already existed. The separate arrival vector and condition pass are new. Plain pages avoid that vector allocation. `Condition::parents` also locks the proof snapshot to recover immutable paths on each consulted zone offer.

More importantly, `Batch::run` already holds the exact projection selection. `Region::values` reconstructs it for every field. `Rows::selected` expands multiple stretches into runs each time. Exact filtering similarly computes `open` again in `decide`, restricts the facts, then intersects the passing rows with every stretch again to record satisfaction.

**Smallest fix:** Pass the existing selection directly into projection, reuse the tested open set, and mark the completed condition satisfied on all remaining candidates. Skip evidence processing for unrelated columns. Compute nullable paths at compilation.

### 3. Costs that still escape the rows touched

**6. High — A pending proof can walk every previous page again.**  
`region/rows.rs:60–81,91–103`, `condition.rs:128–135`, `crates/scandal/src/kernel/row_set/mod.rs:733–738,1078–1093,1148–1163`.

A cut retains the original `Arc<Conclusion>`. The pending support is shortened, but `Stretch::learn` ignores that support when a count arrives and calls `trial.decide` on the original proof.

Take 1,000 four-row pages, delete offset 1 of each, and give nullable A a positive lower bound on offsets 0 and 2, with validity arriving per page. The broad conditional acceptance has 2,000 runs. Each local candidate set has two runs. Run-against-run intersection starts at index zero.

That gives **999,000 advances over earlier proof runs** across the pages, even though the report's counter can record one stretch touched every time.

**Smallest fix:** Restrict the conclusion to the stretch's address range before intersecting sparse sets. Keep only outstanding conditional outcomes and reconsider them on growth of the relevant validity fact.

**7. High — `Rows::clip` rebuilds a growing prefix by repeated union.**  
`region/rows.rs:130–136`, `region/facts.rs:97–100`, `explore.rs:431,467,633,646`, `crates/scandal/src/kernel/row_set/mod.rs:789–797`.

With 1,000 small stretches contributing one disjoint surviving interval each, one full `clip` copies approximately **499,500 earlier intervals**. Facts incur their own unions. Some callers only want a count or an answer to whether anything remains open.

**Smallest fix:** Sum lengths and answer overlap or openness directly over stretches. When a materialized selection is necessary, concatenate ordered runs in one pass. Delete `Known::extend`.

**8. High — One observation can consume the ledger's whole backoff allowance.**  
`region/rows.rs:41–49,179–199`, `ledger.rs:87–102,126–135`, `policy.rs:35–36`.

A single mixed dictionary covering fourteen already-separated live stretches generates fourteen unsuccessful `consulted` calls. With `FUTILE=4`, that reaches the maximum skip of 1,024. The same dictionary over the same rows in one stretch records one unsuccessful answer. Earlier column boundaries can therefore determine whether the next thousand useful dictionaries get considered.

**Smallest fix:** Accumulate tested, rejected and satisfied counts across the affected stretches. Record one observation per evidence evaluation. Keep later successful discharge credit separate.

### 4. What I would delete

The branch needs **126 fewer production lines** to become a net deletion against `fb46c843`.

- Remove the materialized cross-stretch `Known` snapshot and its reconstruction passes. Keep local facts and use direct ranged queries.
- Remove `Offer`'s parallel bookkeeping for pending, ready and arrival offsets, `sources(fresh)`, and the ordinal matching through `Plan::evidence_of` (`evidence.rs:79–86,197–245,286–352`, `plan.rs:400–403`). Enumerate actual interested sources once and combine compatible arrivals by cuts.
- Replace the pending `(Trial, RowSet)` pairing with the unresolved outcomes themselves. Keep the original observation identity for accounting. Delete the second computation of `open` and the unconditional retry of every pending trial.
- Keep one current recheck per compatible evidence group. Staggered A then A+B arrivals currently retain both. Keep the generation memo.

These are deletion targets with enough overlapping implementation to plausibly recover the 126 lines. I have not verified a replacement line count.

## What looks sound

- **AND, OR, NOT, IS NULL and IN.** Conjuncts are separated at compilation. Dictionary and first-null trials evaluate the predicate, with SQL null converted to false at the final mask. Unused dictionary entries weaken proofs safely. `condition.rs:170–175,197–211,269–288,352–369,403–406`.
- **Nested nulls.** Nullable ancestors have independent premises. A child's zero count cannot establish its parent's validity. The missing-evidence case above loses pruning conservatively.
- **Deletes and exact filtering.** Deletes are resolved before potentially fallible evaluation. Exact results remove only open rows that failed. Existing satisfaction survives restriction. `batch.rs:101–111,198–212`, `region/mod.rs:130–143`.
- **Top-k, join bounds and limits.** Advice contributes exclusions only. Tightening uses a snapshot and retained validity, and hard limits are separate from advice. Certain rows require resolved visibility and settled required conditions. `condition.rs:50–66,328–340,388–398`, `batch.rs:49–53`, `docs/next/DESIGN.md:140`.
- **The original rejected-prefix failure is fixed.** Empty stretches lose their rules, and first-null outcomes are lazy and shared per snapshot. The new rejected-page test demonstrates that narrower property. `region/implications.rs:220–280`.

## Verdict

**Send back.** Keep the disjoint stretches and conditional proof semantics. Fix the two quadratic paths, make ledger observations independent of partitioning, and remove the repeated projection work before merging. The existing performance report establishes the extra dictionary work, but it does not establish the cause of the majority of the condition CPU increase.