# Cost model

Test the cheapest and most selective condition first. That is good advice when a table is stored row by row. In a column store it can be wrong, because conditions remove rows but we read pages. As long as one row of a page is left, the page has to be read. A condition saves reads only where it leaves nothing at all.

## Which condition goes first

Suppose we look for refunds among orders that were imported from an older system:

```sql
SELECT customer, amount FROM orders
WHERE status = 'refunded' AND note LIKE '%imported%'
```

We filter a file in [stretches](../reference/glossary.md#stretch "A range of rows in a file that is filtered together."), here of 20,000 rows. For one stretch, `status` costs 3 ms to read and almost nothing to test. The text in `note` costs 5 ms to read and another 1 ms to search. `status` is also more selective. It removes 90% of the rows, and `note` removes 80%.

The [usual rule](https://doi.org/10.1145/170035.170078) divides the cost of a condition by the share of rows it removes, and runs the smallest result first. `status` scores 3.3 ms and `note` 7.5 ms, so `status` wins easily.

But refunds happen all the time. Each stretch has about 2,000 of them, so `status` never leaves a stretch empty, and `note` has to be read for every one. All that `status` saves is 90% of the search, which is 0.9 ms. It cost 3 ms.

Imported orders were loaded in bulk and lie together. They fill one stretch in five and are absent from the other four. If `note` goes first, those four are finished, and we read `status` only for the fifth. Table 1 adds up the cost for an average stretch. The output columns cost the same in either order, so we leave them out.

| Refunds are | `status` first | `note` first |
| --- | --- | --- |
| spread evenly | 3 + 5 + 0.1 × 1 = **8.1 ms** | 5 + 1 + 0.2 × 3 = **6.6 ms** |
| all together | 3 + 0.1 × 5 + 0.1 × 1 = **3.6 ms** | 5 + 1 + 0.2 × 3 = **6.6 ms** |

*Table 1. Expected cost of a stretch.*

In the first row, the cheaper and more selective condition should go second. In the second row, refunds were booked in bulk too, and 90% of the stretches have none. Those stretches no longer need `note` at all, and `status` should go first. Its size and selectivity haven't changed. **What matters is how often a condition leaves a stretch empty.**

So we count two things for each condition while the scan runs: the share of rows it removes, and the share of stretches it empties. The first reduces the cost of later tests, and the second the cost of later reads. Both start at one half, and the first results soon outweigh that guess. We choose the order for each stretch separately.

## What a read costs

Almost all of the 3 ms for `status` is waiting. The object store in this example takes 30 ms to answer and delivers 1 GB/s. A page of `status` is 20 KB, which is transferred in 0.02 ms.

We don't charge the whole 30 ms, because other reads are under way at the same time. If the storage serves ten at once, each is charged a tenth of the round trip, or 3 ms. A page of `note` has 2 MB. It costs the same 3 ms of waiting and 2 ms of transfer.

Near the end of a scan there is less left to do in the meantime, and the read for the very last stretch is charged all 30 ms. In general, a step costs

```text
bytes / throughput
  +  latency × max(reads / reads served at once, 1 / stretches left)
  +  CPU time / workers
```

Bytes that are already in memory cost nothing. We measure the storage from completed reads ([I/O scheduling](io.md)) and the CPU time from earlier stretches, so the same condition has another price on another device. Table 2 repeats the first row of Table 1 in three situations, with one worker.

| Storage | Read `status` | Read `note` | `status` first | `note` first |
| --- | ---: | ---: | ---: | ---: |
| Object store, many stretches left | 3 ms | 5 ms | 8.1 ms | **6.6 ms** |
| Object store, last stretch | 30 ms | 32 ms | 62.1 ms | **39.0 ms** |
| Local disk, 0.1 ms and 3 GB/s | 0.02 ms | 0.7 ms | **0.8 ms** | 1.7 ms |

*Table 2. The same conditions on the same data. The first and last rows assume ten reads at once.*

On the local disk the textbook order is right again. Reads are nearly free there, and searching the text is the expensive part. `status` spends 0.02 ms to save 0.9 ms of it.

## Buying a fact

A Bloom filter can show that a value is absent, but it has to be read first, and the query can be answered without it. We decide whether to read such an optional [fact](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") by comparing its price with what we expect it to save, both in milliseconds.

Take a Parquet file this time, and look for one customer with `WHERE customer = 4711`. A stretch of a Parquet file starts out as [a whole row group](overview.md#limits), here 1,000,000 rows. Its `customer` column has 8 MB, which costs 11 ms to read and 1 ms to decode and test. The Bloom filter has 1 MB and costs 4 ms.

If the Bloom filter rules the customer out, we save 12 ms. If it can't, we have spent 4 ms and still have to spend the 12. So it is worth reading when it succeeds more than one time in three.

Before the first try we assume a chance of one half. The expected saving is 6 ms, which is more than 4, so we read it. From then on we use the share of tries that succeeded. Page indexes and dictionaries are bought in the same way. A fact that covers several stretches is charged to each of them in part.

## After a failure

Suppose customer 4711 has an order in the first row group. The Bloom filter rightly rules nothing out. It has been tried once and never succeeded, so its expected saving is now zero, and by the rule above we would never read another. Yet the customer may be missing from the next ninety-nine row groups.

One failure should make us slower to try again without stopping us. So a fact earns *credit* for each stretch we have to filter without its help. We consider another try when the credit reaches a *debt* that grows with every try:

```text
credit  =  1  +  stretches since the last try × (12 − 4) / 12
debt    =  (tries + 1)² / (successes + 1)
```

The fraction is the part of a success that would be left after paying for it, two thirds here. A fact that costs nearly as much as it saves earns credit slowly.

After one failure the debt is 4. When we have read `customer` in five row groups, the credit is 1 + 5 × 2/3 = 4.3, so we try the Bloom filter of the sixth. Say it rules the customer out. It has now succeeded in one of two tries. That is better than one in three, and we buy the next one without needing any credit.

If the sixth fails as well, the debt is 9 and we wait for twelve row groups, then 23, and so on. In a hundred row groups that all contain the customer, we try five times. That wastes 20 ms on top of 1,200 ms.

## Limits

A wrong price costs time and never changes the result. A row that no fact has decided is always tested.

The model multiplies the shares of different conditions as if they were independent. If imported orders were never refunded, no row would pass both, yet the model would still expect some stretches to survive and charge them for the output columns.

The counts cover the whole scan so far. If the second half of a table is arranged differently from the first, they follow slowly.

Finally, the choice in Table 1 needs small stretches. Few conditions leave a whole Parquet row group empty, and if none does, every column in the filter is charged in full whichever goes first.

Source: [`price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs), [`ledger.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/ledger.rs).
