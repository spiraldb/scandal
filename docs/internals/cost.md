# One price for every decision

A table scan chooses repeatedly among unlike actions: which `WHERE` condition to test first, and whether to read a Bloom filter or dictionary before touching column data. Fixed byte or selectivity thresholds fit one device and cannot compare a Bloom filter with a dictionary or another column. ScanDAL, a library that reads tables for query engines and other host programs, prices each step in expected nanoseconds of remaining scan time from measured storage speed, CPU rates and selectivities.

## Sharing a round trip

ScanDAL divides each file into *stretches*, ranges of rows filtered together ([I/O scheduling](io.md)). A step's cost has three parts: transfer *work* for unread bytes, *cpu* time divided among the *a* active *workers*, and a share of one round-trip *delay*. Here workers are the threads the host lends to the scan, *cpu* includes per-read handling, and *a* is the smaller of the worker count and the estimated remaining stretches *s*. Bytes already in memory cost nothing to transfer. Independent reads in one step share one *delay* while adding their transfer bytes and read counts.

For *slots* new reads at an estimated *d* parallel reads on the storage, a step costs

```text
cost  =  work  +  cpu / a  +  delay · max(1 / s, slots / d)
```

The last term measures how much of a round trip other work can hide. When one stretch remains (*s* = 1), a new read pays the full round trip. When many remain, *slots* new reads hold *slots* / *d* of the storage's parallel capacity and pay at least that share.

On a local disk, *delay* is small and transfer and CPU dominate. On object storage, a round trip dominates a point lookup or the tail of a scan, and its share shrinks once enough stretches remain to keep the storage busy.

## Ordering filters

Hellerstein and Stonebraker [1] order independent predicates in a row-at-a-time scan by increasing `(selectivity − 1) / cost`, putting the lowest cost per removed row first. Columnar scans differ because a condition's work splits in two. Columns decode in *pages*, the smallest independently decodable pieces (Parquet's term; other formats have their own). Page reads, waits and decoding are paid whenever any row in the stretch survives, so earlier conditions spare them only by clearing the whole stretch, with probability *r*. Evaluating a condition and building output rows scale with surviving rows, shrinking with the fraction removed, *c*.

A scattered condition removes rows without clearing stretches, leaving later page reads intact. A clustered condition clears whole stretches and spares both reads and decoding behind it. Columns shared by two conditions, or by a condition and the output, are paid for once. ScanDAL uses both rates to order conditions into a chain before reading the remaining output columns.

Take one 20,000-row stretch of a Parquet table `orders` on object storage with 30 ms latency and 1 GB/s throughput, at *s* = *d* = 10 (3.0 ms wait per new read). Suppose `day` already matches every row, and the query filters `status = 'refunded' AND note LIKE '%chargeback%'` before returning `customer` and `amount` (two 160 KB pages, 6.32 ms of page work and 0.20 ms of row work). Assume `status` (20 KB) takes 3.02 ms of page work and 0.10 ms of row work, while `note` (12 MB) takes 17.00 ms of page work (including 2.00 ms to decode) and 3.00 ms of row work, with *c* = *r* = 0.95.

| Distribution of `status` | `status` then `note` | `note` then `status` | Winner |
| --- | ---: | ---: | --- |
| Clustered (*c* = 0.60, *r* = 0.60) | 11.25 ms | 20.29 ms | `status` first |
| Scattered (*c* = 0.80, *r* = 0.00) | 21.04 ms | 20.47 ms | `note` first |

*Table 1. Expected time to finish one stretch of `orders` under two distributions of `status`.*

When `status` is clustered, clearing 60% of stretches spares 60% of `note`'s 20 ms cost, so the cheap column runs first. When `status` is scattered, it cuts even more rows and beats `note` by more than five to one under Hellerstein and Stonebraker's rule. Yet because it clears no stretches, `note` still pays its 17 ms read and decode on every stretch, so `status` saves only 2.40 ms of evaluation at a cost of 3.12 ms. Running `note` first clears 95% of stretches before `status` is needed, and the order flips.

## Buying optional facts

Before running the next condition, we price each unread optional *fact* for an undecided condition on the stretch: metadata about values not needed to decode the column, such as a Bloom filter, page index, sidecar index or dictionary page. Judging a condition against a fact yields one of three verdicts in the [evidence lattice](evidence.md): rows are ruled `out`, proved `in`, or left undecided (`maybe`). We weight each verdict's saving by its probability and compare the sum with the fact's price.

For a condition in the chain, an `out` verdict drops the stretch and saves the work up to and including that condition; later steps would already have been skipped once it ran and cleared the stretch. An `in` verdict omits only that condition while later steps still run, saving whatever reads and CPU belonged to it alone. A `maybe` leaves the chain intact, though bytes already fetched, such as a dictionary page, stay in memory and are not paid for again. We pick the largest positive net saving and claim a trial slot so two workers do not start duplicate trials before the first finishes; stretches sharing a row-group fact still join an active read. Otherwise we run the next condition.

Optional metadata often covers many stretches: a Parquet Bloom filter or page index can span a row group of fifty 20,000-row stretches, and a shared dictionary can cover a whole file. We divide the fact's cost by the estimated number of remaining stretches it covers, except under a `LIMIT` without an `ORDER BY` or explicit row positions, where later stretches may never be visited. A Bloom filter that loses on one stretch can thus pay for itself across its row group.

## Learning and retrying after bad luck

ScanDAL accumulates outcomes across the scan as conditions and optional facts finish. Conditions evaluated on column data start with a 50% prior for *c* and *r*, favoring cheap columns until observed counts take over. An untried optional fact starts with a 50% rejection rate. While that first trial runs, workers on other files or row groups see zero hits for that kind of fact on that condition and column, preventing a wave of speculative reads.

One unlucky row group can still make a useful Bloom filter look worthless. If its first trial rules out nothing, its observed hit rate falls to zero, and expected-value pricing would never buy it again even if later files hold no matching keys. To limit retry cost, skipped opportunities earn *credit* while trials build quadratic *debt*:

```text
credit  =  1  +  age · saving / (saving + risk)
debt    =  (trials + 1)² / (hits + 1)
```

Here *age* counts opportunities for the condition since the last trial, *saving* is the net time a rejection would save, and *risk* is the cost of trying. For a page index or other fact that decides part of a row group, *hits* adds the fraction of previously undecided rows decided in each trial. When ordinary pricing declines the fact with no trial running, positive *saving* and *credit* at least *debt*, we impute hit probability *credit* / (*credit* + *debt*) and buy one trial if its net saving is positive. With no hits, *debt* grows quadratically in trials, spacing retries farther apart. A hit after misses raises the observed rate and discounts future debt. ScanDAL commits to one step per stretch at a time and chooses again when it finishes.

## Limitations

Short scans can finish while priors still dominate, so a small file can read an unhelpful Bloom filter or misorder conditions on its opening stretch. Unlike the storage speed estimates in [I/O scheduling](io.md), condition and optional-fact rates keep old observations unless a [runtime filter](runtime-filters.md) from a join or Top-N updates the condition, so mid-table shifts in selectivity move averages slowly, though the retry rule above can still recover a skipped fact. Multiplying survival rates assumes independent conditions, distorting correlated ones such as `country = 'US'` and `currency = 'USD'`. Pricing one step against a fixed chain also ignores that the best order for remaining conditions can differ after `in` versus `maybe`. None of this affects correctness: a wrong price only changes the order of the work, and rows that stay `maybe` are always tested exactly.

---

[1] J. M. Hellerstein and M. Stonebraker. [Predicate Migration: Optimizing Queries with Expensive Predicates](https://doi.org/10.1145/170035.170078). ACM SIGMOD, 1993.

Source: [`price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs), [`ledger.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/ledger.rs).
