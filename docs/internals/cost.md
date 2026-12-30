# One price for every decision

A scan chooses repeatedly among unlike actions: which filter to run first and whether to read a Bloom filter or a dictionary before touching a column. Fixed thresholds in bytes or selectivities fit one device and cannot compare a Bloom filter with a dictionary or another column. We price every step in expected nanoseconds of remaining scan time, using link speeds, CPU rates and selectivities measured as the scan runs, and take the step that minimizes expected time to finish.

## Sharing a round trip

ScanDAL divides each file into *stretches*, ranges of rows filtered and delivered together ([I/O scheduling](io.md)). A step's cost has three parts: transfer *work* for unread bytes and per-read handling, *cpu* time divided among the *a* active workers, and a share of one round-trip *delay*. Here *a* is the smaller of the worker count and the *s* remaining stretches. Data already in memory costs nothing, and independent reads in one step share a single *delay* while adding their bytes and *slots*.

With *slots* new reads on a link of concurrency *d*, a step costs

```text
cost  =  work  +  cpu / a  +  delay · max(1 / s, slots / d)
```

The last term measures how much of a round trip other work can hide. When one stretch remains (*s* = 1), nothing overlaps with it, so a fresh read stalls the scan for the full round trip. When many stretches remain, they overlap only up to the *d* requests the store serves at once; a step taking *slots* new reads holds *slots* / *d* of that pipeline and pays at least that share.

On a local disk, *delay* is small and transfer and CPU govern every choice. On object storage, a round trip weighs heavily on a point lookup or at the tail of a scan, and fades once enough stretches are open to fill the link.

## Ordering filters

Hellerstein and Stonebraker [1] order independent predicates in a row-at-a-time scan by cost divided by the fraction of rows removed. Columnar scans depart from this because a filter's work splits in two. A page must be read, waited for and decoded whenever any row in the stretch survives, so earlier filters spare that page work only when they clear the entire stretch, with probability *r*. Evaluating the predicate and delivering surviving rows scale with the rows left, shrinking with the fraction of rows removed, *c*.

A scattered filter cuts rows without clearing pages, leaving later reads intact; a clustered filter clears whole stretches and spares both reads and decoding behind it. Columns shared by two filters, or by a filter and delivery, are paid for once. ScanDAL orders filters before delivery to minimize expected remaining time under both survival rates.

Take one 20,000-row stretch of `orders` on an object store with 30 ms latency and 1 GB/s throughput, at *s* = *d* = 10 (3.0 ms wait per slot). Suppose `day` is proved `in`, and the query filters `status = 'refunded' AND note LIKE '%chargeback%'` before delivering `customer` and `amount` (two 160 KB pages, 6.32 ms of page work and 0.20 ms of row work). Assume `status` (20 KB) takes 3.02 ms of page work and 0.10 ms of row work, while `note` (12 MB) takes 17.00 ms of page work (including 2.00 ms to decode) and 3.00 ms of row work, with *c* = *r* = 0.95.

| Distribution of `status` | `status` then `note` | `note` then `status` | Winner |
| --- | ---: | ---: | --- |
| Clustered (*c* = 0.60, *r* = 0.60) | 11.25 ms | 20.29 ms | `status` first |
| Scattered (*c* = 0.80, *r* = 0.00) | 21.04 ms | 20.47 ms | `note` first |

*Table 1. Expected time to finish one stretch of `orders` under two distributions of `status`.*

When `status` is clustered, clearing 60% of stretches spares 60% of `note`'s 20 ms cost, so the cheap column runs first. When `status` is scattered, it cuts even more rows and beats `note` by more than five to one under Hellerstein's rule. Yet because it clears no pages, `note` still pays its 17 ms read and decode on every stretch, and `status` saves only 2.40 ms of evaluation at a cost of 3.12 ms. Putting `note` first clears 95% of stretches before `status` is fetched, and the order flips.

## Buying optional facts

Before running the first filter, we price any unread optional fact on the stretch: a Bloom filter, column page index, sidecar index or dictionary page. Judging a filter against it yields `out`, `in` or `maybe` in the [evidence lattice](evidence.md). We weight the saving under each verdict by its probability and compare the sum with the fact's price.

An `out` verdict drops the stretch and saves the chain up to and including that filter; later steps would have been skipped by the filter itself. An `in` verdict omits the filter while later steps still run, saving whatever reads and CPU belonged to it alone. A `maybe` leaves the chain intact, though bytes already fetched, such as a dictionary page, remain resident and are not paid for again. We buy the candidate with the largest positive net saving, or run the first filter if none pays its way.

Optional metadata often covers many stretches: a Parquet Bloom filter or page index spans a row group of fifty 20,000-row stretches, and a shared dictionary can cover a whole file. We divide the fact's cost by the remaining stretches it covers, except under a `LIMIT` or explicit row selection where later stretches may never be visited. A Bloom filter that would lose on one stretch can thus pay for itself across its row group.

## Learning and retrying after bad luck

Outcomes accumulate in a per-query ledger as stretches finish. Required filters start with a 50% prior for both *c* and *r*, putting cheap columns first until counts take over. An unproven optional fact also starts at 50%, so the scan tries it once when that justifies its price. Only one worker may reserve an unproven trial at a time; while that read is in flight, other workers see zero hits on independent stretches instead of stampeding into the same gamble.

One unlucky stretch can still make a useful Bloom filter look worthless. If its first trial misses, its observed hit rate falls to zero, and expected-value pricing would never buy it again even if later files hold no matching keys. To recover without wasting reads on a useless filter, skipped stretches earn credit while failed trials build a quadratic debt:

```text
credit  =  1  +  age · saving / (saving + risk)
debt    =  (trials + 1)² / (hits + 1)
```

Here *age* is the stretches since the last trial, *saving* is the net time a rejection would save, and *risk* is the cost of trying. Once *credit* reaches *debt* with no probe in flight, we impute a hit probability of *credit* / (*credit* + *debt*) and buy one trial if its net saving is positive. Because *debt* grows with the square of failed trials, an unhelpful filter is retried at widening intervals; a hit raises the observed rate so normal pricing takes over and discounts future debt. Each turn commits to one step, updates the ledger and lattice when it lands, and chooses again.

## Limitations

Short scans finish before counts replace priors, so a small file can read an unhelpful Bloom filter or misorder filters on its opening stretch. Unlike the link estimator in [I/O scheduling](io.md), filter and proof ledgers never decay old stretches, so a mid-table shift in selectivity moves averages slowly, though probing still recovers a skipped fact. Multiplying survival rates assumes independent filters, distorting correlated predicates such as `country = 'US'` and `currency = 'USD'`, and pricing one step against a fixed chain ignores that the best continuation can differ after `in` versus `maybe`. None of this affects correctness: verdicts in the [evidence lattice](evidence.md) never reverse and exact evaluation settles every `maybe`.

---

[1] J. M. Hellerstein and M. Stonebraker. [Predicate Migration: Optimizing Queries with Expensive Predicates](https://doi.org/10.1145/170035.170076). ACM SIGMOD, 1993.

Source: [`price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs), [`ledger.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/ledger.rs).
