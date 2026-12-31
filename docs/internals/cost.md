# Cost model

Two kinds of work follow from a filter, and they shrink at different rates. Testing a condition and assembling the output take time for each row, so every row that an earlier condition removes makes them cheaper. Reading and decoding take time for each page, and a page has to be read for one surviving row as for twenty thousand. A condition saves the reads that come after it only where it leaves a page without any rows.

ScanDAL therefore keeps the two apart, and prices every optional step in the time it is expected to add to the scan or save. This one unit lets us compare choices that otherwise have nothing in common: which condition to test next, whether to read a Bloom filter, and whether a round trip is worth the bytes it avoids.

## Ordering conditions

We filter a file in [stretches](../reference/glossary.md#stretch "A range of rows in a file that is filtered together."). For each condition we measure two rates while the scan runs: *c*, the share of rows it removes, and *e*, the share of stretches it leaves empty. Its cost has two parts as well. *P* is the time to read and decode its pages, and *R* the time to test its rows. If conditions are independent, a sequence of them costs, for each stretch,

```text
T  =  Σ ( Pᵢ · (1 − e₁) ⋯ (1 − eᵢ₋₁)  +  Rᵢ · (1 − c₁) ⋯ (1 − cᵢ₋₁) )
```

The output columns are the last term of the sum. A column that two conditions share is paid for by the first of them.

For two conditions on different columns, comparing the two orders leaves a simple rule. Condition 1 goes first if

```text
e₁ · P₂  +  c₁ · R₂   >   e₂ · P₁  +  c₂ · R₁
```

Each side is what one condition saves of the other's cost. Its own cost matters only through the other side, as something the other condition could save.

If *e* and *c* were equal for every condition, as they are when equally large stretches are kept or removed whole, the rule would become the familiar one of [Hellerstein and Stonebraker](https://doi.org/10.1145/170035.170078): run the condition with the lowest cost per removed row first. In a column store *e* is often far below *c*, and then selectivity misleads. Take a cheap condition that removes 90% of the rows, and an expensive one that removes 80% of them in whole stretches.

| Rows that pass the cheap condition | *e* | The cheap one saves | The expensive one saves | First |
| --- | ---: | ---: | ---: | --- |
| spread over all stretches | 0 | 0.9 ms | 2.4 ms | expensive |
| gathered in one stretch of ten | 0.9 | 5.4 ms | 2.4 ms | cheap |

*Table 1. Two conditions with P = 3 ms and R = 0 (cheap), and P = 5 ms and R = 1 ms (expensive).*

Neither the selectivity nor the cost of the conditions differs between the rows of the table. Only the arrangement of the data does. Values that arrive together, such as dates, tenants or bulk loads, push *e* towards *c*. Values that occur everywhere keep it near zero, however rare they are.

The arrangement can change within a table, so we choose the order again for every stretch. Both rates start at one half, and the first results soon outweigh that guess.

## The price of a read

Reading has two costs of its own: transferring the bytes and waiting for the first of them. The wait is the harder one to price, because a scan does other work in the meantime. We charge a new read for the part of its round trip that this other work can't hide:

```text
bytes / throughput
  +  latency × max(1 / stretches left, new reads / reads served at once)
  +  CPU time / workers
```

The first argument of the maximum says how much work is left to hide the wait. With many stretches to go, a round trip is shared by all of them. The last stretch has nothing to hide behind and pays for all of it. The second argument says that a new read takes one of the places that the storage can serve at once, and keeps other reads from using it.

Latency, throughput and the number of reads served at once are measured from completed reads ([I/O scheduling](io.md)), and CPU time from earlier stretches. So the same scan makes different choices on different storage, without a setting for either. On a local disk the wait nearly vanishes, and conditions are ordered by the work they cause. On object storage, a wait that nothing hides can cost more than the transfer, and then avoiding a read matters more than making it smaller. A read that is already on its way costs only the rest of its wait, and bytes in memory cost nothing.

## Optional facts

A Bloom filter, a page index or a separate dictionary can settle a condition for a whole range of rows. The query can also be answered without it. Such a [fact](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") is worth reading when the cost it can be expected to save exceeds its own.

What it saves depends on the answer. If it shows that no row can match, we save this condition and the steps before it. The steps after it don't count, because the condition would have removed those rows anyway. If it shows that every row matches, we save only this condition. An answer that settles nothing can still save a little, when its bytes would have been needed for the test as well. We weight each of these savings with its probability. Most facts cover many stretches, and then each stretch bears a part of the price.

The probability has to be learned, and this is where a price based on past results alone goes wrong. A fact that fails the first time has a success rate of zero. It would never be read again, and since we learn nothing from a fact we don't read, the rate would stay at zero. Trying again at fixed intervals fails in the other direction, because useless attempts then grow with the table.

We let the interval grow instead. A fact earns *credit* each time its condition comes up and we do without it, and each try raises the *debt* it has to cover before the next:

```text
credit  =  1  +  stretches since the last try × saving / (saving + price)
debt    =  (tries + 1)² / (successes + 1)
```

Here *saving* is what remains of a success after paying for it, so a fact that costs nearly as much as it saves is retried less often. Once the credit covers the debt, we price the fact as if it succeeded with probability credit / (credit + debt), and read it if that is worth its cost. A success makes the next try come sooner. It also raises the measured rate, and once that rate alone justifies the price, credit no longer matters.

This bounds the waste. The wait after a failure grows with the square of the number of tries, so a fact that never helps is tried a number of times that grows with the cube root of the number of stretches. If a success would save three times its price, such a fact is tried five times in a hundred stretches, and fewer than sixty times in a hundred thousand.

## Limits

A wrong price costs time and never changes the result. Prices decide the order of the work, and every condition the query requires is still tested wherever no fact has settled it.

The model treats conditions as independent. When two of them remove the same rows, it expects too much of the second. The rates are totals over the scan so far, so they follow slowly when a table is arranged differently in its second half.

How much *e* can help depends on the size of a stretch, and that starts from the layout of the file. A Parquet stretch starts out as [a whole row group](overview.md#limits), and few conditions leave a million rows empty.

Source: [`price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs), [`ledger.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/ledger.rs).
