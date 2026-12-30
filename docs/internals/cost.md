# One price for every decision

A scan chooses repeatedly among unlike actions: which filter to run first and whether to read a Bloom filter or a dictionary before touching a column. Fixed thresholds in bytes or selectivities fit one device and cannot compare a Bloom filter with a dictionary or another column. We compare these steps in expected nanoseconds of remaining scan time, using link speeds, CPU rates and selectivities measured as the scan runs.

## Sharing a round trip

ScanDAL divides each file into *stretches*, ranges of rows filtered together ([I/O scheduling](io.md)). A step's cost has three parts: transfer *work* for unread bytes, *cpu* time (including per-read handling) divided among the *a* active workers, and a share of one round-trip *delay*. Here *a* is the smaller of the worker count and the estimated number *s* of remaining stretches. Resident bytes cost nothing to transfer, and independent reads in one step share a single *delay* while adding their bytes and *slots*.

With *slots* new reads at estimated concurrency *d*, a step costs

```text
cost  =  work  +  cpu / a  +  delay · max(1 / s, slots / d)
```

The last term measures how much of a round trip other work can hide. When one stretch remains (*s* = 1), a fresh read is charged the full round trip. When many stretches remain, a step taking *slots* new reads holds *slots* / *d* of the pipeline and pays at least that share.

On a local disk, *delay* is small and transfer and CPU weigh more heavily. On object storage, a round trip weighs heavily on a point lookup or at the tail of a scan, and its share shrinks until enough stretches are open to fill the link.

## Ordering filters

Hellerstein and Stonebraker [1] order independent predicates in a row-at-a-time scan by increasing `(selectivity − 1) / cost`, equivalent to ordering by cost divided by the fraction of rows removed. Columnar scans depart from this because a filter's work splits in two. In the model, page reads, waits and decoding are charged whenever any row in the stretch survives, so earlier filters spare that work only when they clear the entire stretch, with probability *r*. Predicate evaluation and delivery scale with the rows left, shrinking with the fraction of rows removed, *c*.

A scattered filter cuts rows without clearing pages, leaving later reads intact. A clustered filter can clear whole stretches and spare both reads and decoding behind it. Columns shared by two filters, or by a filter and delivery, are paid for once. ScanDAL uses both survival rates to order filters before delivery.

Take one 20,000-row stretch of `orders` on an object store with 30 ms latency and 1 GB/s throughput, at *s* = *d* = 10 (3.0 ms wait per slot). Suppose `day` is proved `in`, and the query filters `status = 'refunded' AND note LIKE '%chargeback%'` before delivering `customer` and `amount` (two 160 KB pages, 6.32 ms of page work and 0.20 ms of row work). Assume `status` (20 KB) takes 3.02 ms of page work and 0.10 ms of row work, while `note` (12 MB) takes 17.00 ms of page work (including 2.00 ms to decode) and 3.00 ms of row work, with *c* = *r* = 0.95.

| Distribution of `status` | `status` then `note` | `note` then `status` | Winner |
| --- | ---: | ---: | --- |
| Clustered (*c* = 0.60, *r* = 0.60) | 11.25 ms | 20.29 ms | `status` first |
| Scattered (*c* = 0.80, *r* = 0.00) | 21.04 ms | 20.47 ms | `note` first |

*Table 1. Expected time to finish one stretch of `orders` under two distributions of `status`.*

When `status` is clustered, clearing 60% of stretches spares 60% of `note`'s 20 ms cost, so the cheap column runs first. When `status` is scattered, it cuts even more rows and beats `note` by more than five to one under Hellerstein and Stonebraker's rule. Yet because it clears no pages, `note` still pays its 17 ms read and decode on every stretch, and `status` saves only 2.40 ms of evaluation at a cost of 3.12 ms. Putting `note` first clears 95% of stretches before `status` is needed, and the order flips.

## Buying optional facts

Before running the next filter, we price each eligible optional fact on the stretch, such as a Bloom filter, column page index, sidecar index or dictionary page. Judging a filter against it yields `out`, `in` or `maybe` in the [evidence lattice](evidence.md). We weight the saving under each verdict by its probability and compare the sum with the fact's price.

For a filter in the chain, we price `out` as dropping the stretch and saving the work up to and including that filter. Later steps would have been skipped by the filter itself. An `in` verdict omits the filter while later steps still run, saving whatever reads and CPU belonged to it alone. A `maybe` leaves the chain intact, though bytes already fetched, such as a dictionary page, remain resident and are not paid for again. We try to reserve the candidate with the largest positive net saving and follow the chain if none pays its way or the reservation fails.

Optional metadata often covers many stretches: a Parquet Bloom filter or page index can span a row group of fifty 20,000-row stretches, and a shared dictionary can cover a whole file. We divide the fact's cost by the estimated number of remaining stretches it covers, except under a plain `LIMIT` or explicit row selection where later stretches may never be visited. A Bloom filter that would lose on one stretch can thus pay for itself across its row group.

## Learning and retrying after bad luck

Outcomes accumulate in a per-scan ledger as tests and optional facts settle. Required filters start with a 50% prior for both *c* and *r*, favoring cheap columns until counts take over. An untried optional fact starts with a 50% chance of rejection. While the first trial is in flight, workers considering independent trials of the same kind for that filter and column see zero hits.

One unlucky row group can still make a useful Bloom filter look worthless. If its first trial rules out nothing, its observed hit rate falls to zero, and expected-value pricing would never buy it again even if later files hold no matching keys. To limit the cost of retries, skipped opportunities earn credit while trials build a quadratic debt.

```text
credit  =  1  +  age · saving / (saving + risk)
debt    =  (trials + 1)² / (hits + 1)
```

Here *age* counts opportunities for the filter since the last trial, *saving* is the net time a rejection would save, and *risk* is the cost of trying. For a zone table, *hits* accumulates the fraction of previously undecided rows settled in each trial. When ordinary pricing declines the fact, *saving* is positive and *credit* reaches *debt* with no trial in flight, we impute a hit probability of *credit* / (*credit* + *debt*) and buy one trial if its net saving is positive. With no hits, *debt* grows quadratically in trials, spacing retries farther apart. A hit after a run of misses raises the observed rate and discounts future debt. The scheduler commits to one step per stretch at a time and chooses again when it lands.

## Limitations

Short scans can finish while priors still dominate, so a small file can read an unhelpful Bloom filter or misorder filters on its opening stretch. Unlike the link estimator in [I/O scheduling](io.md), filter and proof rates retain old observations until the predicate changes, so a mid-table shift in selectivity moves averages slowly, though probing can still recover a skipped fact. Multiplying survival rates assumes independent filters, distorting correlated predicates such as `country = 'US'` and `currency = 'USD'`, and pricing one step against a fixed chain ignores that the best continuation can differ after `in` versus `maybe`. None of this affects correctness: verdicts in the [evidence lattice](evidence.md) never reverse and exact evaluation settles the remaining `maybe` verdicts needed for the `WHERE` clause.

---

[1] J. M. Hellerstein and M. Stonebraker. [Predicate Migration: Optimizing Queries with Expensive Predicates](https://doi.org/10.1145/170035.170078). ACM SIGMOD, 1993.

Source: [`price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs), [`ledger.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/ledger.rs).
