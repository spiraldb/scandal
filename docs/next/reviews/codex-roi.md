**Keep the strict projection gate. Change what earns credit.** Under D57, for a fixed layout and required filter, every correct order eventually needs the same projection-only pages. A 1 MB index that excludes 100 MB of output earns at most the cost of the exact filter that would have excluded it anyway. If that filter costs 4 KB, decline the index.

**Verified by reading.** Today's engine violates the gate through speculative registration (`batch.rs:85–102`), output descent (`explore.rs:485–502`) and projection alongside outstanding deletes (`batch.rs:234–243`). A test explicitly expects early output on slow storage (`tests/pruning.rs:99–109`). Change all three paths and that expectation first (`BOARD.md:967–970`).

Everything below is proposed or calculated. No edits, builds or tests. Rust references are relative to `crates/scandal-next/src`.

## 1. Price the alternative

The lattice tells you which demands disappeared. It cannot tell you which would have disappeared anyway.

For each legal first offer, estimate its cost plus the remaining cost conditional on its observed outcomes. Compare against the cheapest legal exact continuation \(E\).

\[
R(o)=\frac{E-\mathbb E[\text{remaining cost after }o]}{\text{incremental cost of }o}
\]

Admit optional offers above one. Choose the lowest expected total time among admitted and exact alternatives. Exact evaluation remains available regardless of return.

**Why greedy fails.** Exact work costs 100. An index costing 10 settles everything. A zone map costing 1 saves 20 on average.

- It saves 20 every time. The index is still needed. Total 11.
- It settles everything one time in five. Otherwise buy the index. Expected total 9.

Identical learned release, opposite choices. Look ahead one competing purchase, then use the exact continuation. Learn how often that purchase disappears. Longer dependencies can still defeat this heuristic.

**Joint evidence.** Compile complementary inputs from the expression. Offer `min(a)` with `max(b)` for `a<b`, or a positive integer minimum with zero nulls for `x>0`. Price missing inputs together, intersect facts over overlapping cuts immediately, and reconsider after each arrival. Record one joint result. Never penalize the first arrival for deciding nothing (`reviews/codex-types2.md:32–37`). Occasionally omit one optional contributor to measure redundancy.

**Physical accounting.**

- Charge each scoped key once. Credit a disappeared demand once, when its last use goes. Recompute neighbouring coalesced ranges with and without it. A bridged middle page can save zero bytes. Issued bytes are sunk.
- Price transfer at measured bandwidth, plus parse, decode, evaluation and exposed dependency delay. Track request slots too. Consumption sizes queues (`rounds/surprises.md:44–55`).
- Learn whole versus selected decode cost separately. Ten scattered rows can still justify a 1 MB index. Cap benefit by remaining avoidable work, never by row count alone.
- Aggregate benefit over reachable regions of the declaring scope, including unexplored children estimated from its description. A 100 µs file map saving 1 µs per region pays over 1,000 regions. Update that sum by deltas.
- Condition observations on kind, path, conjunct, generation, preceding decisions and remaining page coverage. Use recent file-local observations backed by pooled kind priors. Restart on tightening. Sample alternative orders and omissions to expose correlation and drift.

## 2. Question for the owner

**Would you permit fetching undecided projection bytes, while withholding decode until coverage, when doing so saves an exposed wait?** D57 currently says no, even if one row certainly passes.

Calculated using the simulator's 3 GB/s NVMe and 1 GB/s object profiles (`../tests/sim/driver.rs:99–133`). Assume separate 0.5 MB filter and 1 MB output reads, negligible CPU, no jitter, filter transfers first.

First region containing a match, at all three selectivities, costs **0.7 versus 0.6 ms** locally and **61.5 versus 31.5 ms** remotely, strict versus concurrent. Earlier empty regions change first-row latency.

With enough independent regions to saturate the link, input regions/second are:

| Rows kept | Strict, clustered NVMe / object | Strict, scattered through every page |
|---|---:|---:|
| 1% | 5,882 / 1,961 | 2,000 / 667 |
| 50% | 3,000 / 1,000 | 2,000 / 667 |
| 99% | 2,013 / 671 | 2,000 / 667 |

Always early gives 2,000 / 667. The denominator is \(0.5+p\) MB, where \(p\) is observed segment survival.

The same time comparison permits early fetching if \(pH>(1-p)x/B\), allowing for displaced work, where \(H\) is exposed delay. For 1 MB and a full trip, thresholds are **77% locally, 3.2% remotely**. Hidden delay earns nothing. Until the owner changes D57, advance other filters or wait.

## 3. Queues and cost

Explorers own region decisions. Claim and publish under the part lock. Meet facts, judge, price and learn outside it using worker-local samples. Dispatch validates demand versions and joins ranges under the relevant shard lock. Return stale choices to exploration, including parked explorers. Work reports actual costs. Sticky roles follow queue drain and refill times (`queues-brief.md:24–29`).

For three single-path conjuncts over 1,000 aligned pages, budget 3,000 domain runs, approximately 51 KB packed, plus selections (`reviews/codex-lattice.md:24–34`). Share cuts and aggregate output weights. Six initial offers per page with one map each. Revisit only changed runs, dependent offers and affected mask words. Enumerate the 105,000 output leaves only as needed. A crossing leaf needs coverage across both sides of a split.

## 4. Replacement

```rust
enum Action { Optional(FactSources), Exact(GuardedCondition) }
struct Offer { action: Action, rows: RankedRows,
               affects: Conditions, needs: ScopedKeys }
struct Sample { paid: Work, released: Work, remaining: Coverage }

impl Region {
    fn meet(&mut self, facts: Facts) -> Delta;
    fn offers(&self, changed: &Delta) -> Offers;
    fn covered(&self, leaf: LeafId) -> Option<Covered>;
}
impl Ledger {
    fn observe(&mut self, context: Context, sample: Sample);
    fn choose(&self, offers: Offers, prices: Prices) -> Action;
}
impl Dispatch { fn project(&mut self, leaf: Covered); }
```

Delete `Consulted`, `Patience`, rejection ranking and products (`ledger.rs:73–143,183–239`), `speculate`, `PRIOR_REJECTION`, `FUTILE`, `MAX_SKIP`, `Visit::admit`, grouped proofs, `Recheck`, `Evidence::Values` and coarse byte-fraction refinement (`explore.rs:790–810`). Keep validation, exact guards and decode forms. Use `Plan::Dict` once per values key and snapshot.

Start with one prior observation per kind and retain `TRIAL_SHARE=1/32` as an experimental learning budget. Both need measurement. Keep transport bounds separate.

## 5. Five refutations

1. D56 brute-force permutations, splits, duplicates and tightening. Expect identical judgments and single credit.
2. Study wide filter, clustered versus scattered. Expect the table's direction and zero premature output.
3. Study lookup and refinement with the two distributions above, then reverse their order. Expect opposite purchases and recovery after drift.
4. TPC-H Q6 against all six column orders. Expect reuse of projected discount and convergence near the cheapest order.
5. ClickBench `cb_range`, `cb_user`, `hits_adv.p`. Vary consumption at fixed link and queue cover. Expect stable prices, joined eligible neighbours and fewer exposed waits without unexplained byte growth (`rounds/surprises.md:53–63`).

## Wiring

```text
keep role while its queue needs replenishing
claim region and snapshot prices under part lock
apply arrived facts and mandatory visibility
rejudge affected runs under current bound
withdraw obsolete demands and record physical deltas
publish covered nonempty projection segments
derive legal exact and optional offers
add complementary bundles and aggregate shared scope gains
price each first action and conditional competing purchase
choose cheapest continuation with exact fallback
publish versioned keyed interests under part lock
dispatch valid interests within queue marks and permits
on completion report cost and resume affected regions
```