**Adopt the lattice for facts. Derive the three-bit outcomes from it.** The hypothesis is right about monotonicity, but three bits alone discard information needed for joint proofs. I would also avoid storing an outcome for every expression node until measurements justify it.

I read the pinned sources at `0f231e80` and the three reviews. Rust paths below are relative to `crates/scandal-next/src`. The replacement and its costs are proposals, unmeasured.

## 1. What holds

Today, tables meet only on identical cuts, one nested input can suppress satisfaction of an entire OR, and two separate existence checks determine whether to wait for parent validity (`evidence.rs:200–231`, `condition.rs:279–330`). These are consequences of judging offers individually.

Instead, intersect the **possible values of each field** over overlapping root rows. Take the greatest lower bound supplied, least upper bound, intersection of dictionary supersets, and remaining possibilities for ordinary values, NaN and null. Keep each nullable ancestor's validity separately. Missing evidence contributes no restriction.

- **`a < b`.** A minimum of 2 over `[0,10)` and B maximum of 1 over `[5,15)` exclude `[5,10)`, even with nullable inputs. Proving true requires separated bounds in the opposite direction and valid paths.
- **Nested dictionary.** Evaluate the whole infallible single-field expression on dictionary entries once per snapshot. Union its outcomes with those of possible null cases. An all-null parent settles `s.x IS NULL` without child evidence. A child's zero count establishes nothing about its parent (`plan.rs:329–337`).
- **NOT and IN.** Lift SQL truth tables over sets. `NOT NULL` remains null. A membership miss with a null list entry gives null. Preserve the bound expression's comparison mode, NaN rules and outward bounds (`condition.rs:501–515,667–687`).
- **Tightening.** For `a=7`, changing `a<10` to `a<5` changes `{T}` to `{F}`. That is not subset shrinkage. Rejudge advice from retained facts under the new snapshot. Only exclusions persist across generations (`condition.rs:51–67`).

**Precision loss:** With dictionary `[-1,1]`, `x<0 OR x>0` is certainly true. Independent child masks both say `{T,F}`. Likewise `x IS NULL OR x>0` with a positive minimum. Preserve whole-expression dictionary evaluation and evaluate correlated null cases before union (`condition.rs:244–265,344–363`). The conditional reasoning survives mathematically. The suspended proof objects disappear.

Deletes contribute mandatory visibility. An ordered LIMIT excludes a suffix once enough preceding rows certainly pass and are visible. Fallible predicates retain their written guards and run exactly on eligible rows (`batch.rs:49–53,103–113,172–177`, `scan.rs:1007–1031`).

## 2. State and work

Keep disjoint runs **per referenced path**, with shared table and dictionary backing. Merge their cuts lazily when judging a conjunct. Keep live rows, visibility and satisfied required conjuncts as ranked selections.

For 105 projected columns, one filter column and 1,000 aligned pages, assuming one statistics run per page:

| Additional evidence state | Estimate |
|---|---:|
| 1,000 ends, two bound references, value-kind byte | 17 KB packed |
| One cached outcome per filter run | 1 KB |
| Other 104 columns | Zero predicate state |

This excludes source arrays, indexes and selections. At 1% scattered survival all 105,000 pages may still be needed. With survivors clustered into ten pages, only 1,040 additional projection pages are needed.

Compile reverse dependencies from paths and ancestors to conjuncts. Rejudge only changed overlapping runs, including when a bound changes without changing its current comparison outcome. Share cuts, count and split by rank, compact deletions once, and discard dead runs. This addresses both quadratic paths in `codex-types2.md:39–51`.

## 3. Ordering and retirement

An offer matters where its coverage intersects **the same rows** that are live, undecided and missing a relevant fact. Derive that intersection again after every change and before dispatch, including parked explorers (`scan.rs:1090–1102`).

Use one price in bytes, with measured bandwidth \(B\):

\[
C=\text{additional unread bytes}+B(\text{exposed wait}+\text{decode and evaluation time}).
\]

Charge shared keyed work once. Buy evidence when expected avoided cost exceeds \(C\). Rejection can save downstream pages. Satisfaction saves predicate work, sometimes no reads. Rank eligible exact predicates by \(C\) per expected rejection and reconsider after each narrowing. Replace today's fixed byte-to-nanosecond conversion (`ledger.rs:182–194`, `BOARD.md:934`).

Learn per source kind, path, condition and generation. Credit complementary evidence together, once across stretches, when its benefit becomes known. Sample omission of individual sources to identify redundancy. Retire immediately when relevance disappears, otherwise back off after repeated negative returns and occasionally retry. Reset on tightening. This avoids penalizing useful counts arriving first (`codex-types2.md:33–37`).

Formats remain declarative. The engine owns admission, withdrawal and ordering across the existing three frontiers (`owner.md:7–15`).

## 4. Types and deletion

Illustrative Rust signatures:

```rust
struct Truth(u8);
struct Domain {
    lower: Option<BoundId>,
    upper: Option<BoundId>,
    kinds: Kinds,
    dictionaries: SetId,
}

struct Knowledge {
    live: RankedRows,
    visible: RowSet,
    fields: Map<Path, Runs<Domain>>,
    passed: Map<RequiredId, RowSet>,
}

impl Domain {
    fn meet(&mut self, other: &Self) -> bool;
}

impl Knowledge {
    fn learn(&mut self, fact: Fact) -> Delta;
    fn judge(&self, expr: ExprId, span: Span,
             snapshot: &Snapshot) -> Truth;
    fn affected(&self, delta: &Delta) -> Work;
    fn relevant(&self, source: &Source) -> RowSet;
}

impl Ledger {
    fn price(&self, work: &Work, link: &Link) -> f64;
    fn benefit(&self, work: &Work, known: &Knowledge) -> f64;
}
```

Delete `Conclusion::decide`, `finish`, synthetic validity binding, `Group`, `Recheck`, `Pending`, `count_arrived` and discharge accounting. Keep table validation, exact evaluation and region ownership.

Roughly 1,870 production lines across the named files today. Estimate 550 removed, 550–750 added, yielding **1,870–2,070**, excluding new kernel indexing. No credible net deletion yet.

## 5. One property

Generate small concrete nested tables, random expressions, honest incomplete statistics, dictionary supersets, unrelated cuts, deletes and tightening sequences. Randomize placement, grouping, arrival, splits and duplicate weaker facts.

At every prefix, enumerate compatible small tables by brute force. Every actual outcome must remain possible. Compare incremental judgments against fresh evaluation of the same facts, row by row, across permutations. Assert identical decisions and relevant waits, and exact final output. Withhold irrelevant sources indefinitely.

The proof rests on associative, commutative, idempotent intersection and deterministic monotone evaluation. Shrinkage alone does not establish order independence.

## 6. Strongest objections

1. Independent masks lose correlations. Exact relational reasoning can grow exponentially.
2. Different cuts and repeated tightening can overwhelm savings.
3. Adaptive admission changes which facts arrive. Equal knowledge guarantees equal judgments, never identical I/O schedules.

The simpler implementation gives the same guarantee. Store canonical facts and re-evaluate affected whole conjuncts with temporary masks. Add persistent subexpression caches only after paired CPU and physical-work measurements establish their value.

**adopt with changes**