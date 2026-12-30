# One price for every decision

A scan chooses repeatedly among optional steps: reading a Bloom filter, ordering filter conjuncts, refining a chunk into pages, or checking a join hint. Fixed thresholds fit one machine and storage tier and cannot compare a Bloom filter against a dictionary or another column. We price every step in expected nanoseconds of scan time from measured link speeds, selectivities and CPU rates, taking the step that minimizes expected time remaining.

## The cost of a step

ScanDAL divides each file into *stretches*, row ranges filtered and delivered together. For unread inputs, `work` is bytes over aggregate throughput, plus per-read handling divided by active workers `a = min(W, s)` (`W` workers, `s` remaining stretches, including unopened files). Resident inputs cost zero; in-flight inputs pay only remaining wait (`slots = 0`). CPU for decoding, filtering, judging facts or delivery divides by `a`.

A fresh step uses `slots` of the link's observed parallelism `d` ([I/O scheduling](io.md)) and shares one round-trip `delay` across its parallel spans:

```text
cost  =  work  +  cpu / a  +  delay · max(1 / s, slots / d)
```

At `s = 1`, a fresh read stalls the scan for the full round trip; with a hundred stretches on a sixteen-deep link, it holds one sixteenth of the pipeline. Transfer and CPU thus govern local disk, while object storage prices a round trip as steep on a short scan and minor once concurrency fills the link.

## Ordering filters

Hellerstein and Stonebraker [1] order independent predicates by cost over fraction of rows removed. Columnar scans depart from this because page work (reading, decoding and waiting) disappears only when earlier filters clear the whole stretch, with probability `r`, while row work (evaluation and delivery) shrinks with the row cut `c`.

Shared inputs complicate ordering: conjuncts on one column share one read and decode, a filter on a projected column prepays delivery, and a file-wide dictionary amortizes across unvisited stretches. When inputs are disjoint, unguarded and `r = c`, we sort by `cost / c`; otherwise we insert each conjunct before delivery where it minimizes chain cost, paying each input once. Fallible conjuncts stay behind earlier guards, so `b != 0` precedes `12 / b > 1` ([The evidence lattice](evidence.md)).

Take one 20,000-row stretch of `orders` on an assumed 30 ms, 1 GB/s object store (`s = d = 10`, 3.0 ms wait per slot) with `day` proved `in`, filtering `status = 'refunded' AND note LIKE '%chargeback%'` before delivering `customer` and `amount` (two 160 KB pages: 6.32 ms page, 0.20 ms row). Assume `status` (20 KB) costs 3.02 ms page and 0.10 ms row, and `note` (12 MB) costs 17.00 ms page (2.00 ms decode) and 3.00 ms row, clustered (`c = r = 0.95`).

| `status` behaviour (assumed) | `status` then `note` | `note` then `status` | Winner |
| --- | ---: | ---: | --- |
| Clustered (`c = 0.60, r = 0.60`) | 11.25 ms | 20.29 ms | `status` first |
| Scattered (`c = 0.80, r = 0.00`) | 21.04 ms | 20.47 ms | `note` first |

*Table 1. Expected chain cost on one stretch of `orders` under two distributions of `status`.*

When `status` is clustered, the more selective `note` runs second because clearing 60% of pages spares 60% of `note`'s 20 ms cost. When `status` is scattered, it cuts more rows yet clears no pages; `note` still pays its 17 ms read, and the order flips.

## Buying evidence and refining layouts

Before running the head filter, we price optional facts on the stretch: a cold page index, Bloom filter, sidecar index, or dictionary page. Judging conjunct `k` yields `out` (`p_out`), `in` (`p_in`), or `maybe`. Against the planned chain, the net saving is

```text
gain  =  p_out · R  +  p_in · A  +  (1 − p_out − p_in) · M  −  cost
```

On `out`, the stretch drops, saving `R`: the chain through `k` for a required conjunct, or through delivery for an omitted [runtime filter](runtime-filters.md). On `in`, `k` drops out while later steps see all rows, saving `k`'s exclusive work `A`. On `maybe`, spans already fetched (such as a dictionary page) stay resident and save `M`. Proof `cost` divides across remaining covered stretches, and fallible conjuncts never bid. We buy the largest positive `gain`, or run the head filter.

Refining a coarse chunk into finer pages uses the same check. When filters leave a strict subset alive, we walk survivors at the fine page width from an earlier refinement (starting at one row) for covered fraction `f` and contiguous page runs `m`. Wire transfer scales with `f` while each run pays setup and slot share; we refine when

```text
cost(index)  +  cost(m runs, f · wire_bytes)  <  cost(coarse)
```

Clustered survivors touch few adjacent pages and refine; scattered survivors span many runs and keep the coarse read. In our Parquet tests on a 600,000-row group of 50,000-row `i64` pages, selecting one row reads the offset index and that page at 10 µs to 1 ms (two rows in the second and last pages at 100 µs read the index and both pages), yet reads the whole chunk at 30 ms. Searching for a missing key reads only the Bloom filter at 100 µs, and skips it for the chunk at 30 ms.

## Learning and probing

Outcomes accumulate in a per-query ledger. Required filters start at a 50% unit prior for `c` and `r`, so cheap columns go first until counts take over; clearing a residual credits `r` only by its surviving fraction. Cold proofs start at 50% for the first buyer and stretches joining that map, and snapshot reservation limits probing to one worker while peers see zero hits until it lands.

To recover from early misses without wasting work, we count stretches since the last trial (`age`) against a debt quadratic in trials `T` and discounted by hits `H`:

```text
credit  =  1  +  age · saving / (saving + risk)
debt    =  (T + 1)² / (H + 1)
```

When no probe is in flight and `credit >= debt`, we impute `credit / (credit + debt)` and buy one trial if its gain is positive. On our four-group Parquet test where every row matches an equality filter, ScanDAL probes the Bloom filter early, sees no rejections, and skips it on later groups. Each turn commits to one step, updates the lattice and ledger, and picks again.

## Limitations

Short scans finish before counts displace priors, so a small file can read an unhelpful Bloom filter or misorder filters on its opening page. Unlike the link tracker, filter and proof ledgers never decay old stretches, so mid-table shifts move averages slowly, though probing still recovers skipped proofs. One greedy step against a fixed chain ignores alternative continuations after a proof accepts versus misses (checked against exhaustive search over 4,000 random cases). Multiplying survival rates also assumes independent conjuncts, so correlated filters like `country = 'US'` and `currency = 'USD'` understate the second predicate's standalone selectivity. None of this affects correctness: verdicts in the [evidence lattice](evidence.md) never reverse and exact evaluation settles every `maybe`, so a mispriced step loses only time or bytes.

---

[1] J. M. Hellerstein and M. Stonebraker. [Predicate Migration: Optimizing Queries with Expensive Predicates](https://doi.org/10.1145/170035.170076). ACM SIGMOD, 1993.

Source: [`price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs), [`inputs.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/inputs.rs), [`ledger.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/ledger.rs), [`link.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal-core/src/link.rs).
