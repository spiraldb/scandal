# Cost model

Row selectivity alone cannot order the conditions of a filter. Testing a condition and assembling output cost time per surviving row. Reading and decoding a column cost time per page, and a page is read in full whether one row survives or twenty thousand.

ScanDAL prices every scheduling choice in one unit: the time a step is expected to add or save.

## Ordering conditions

We measure four quantities for each condition while a scan runs. Two are rates: `c` is the share of rows the condition removes, and `e` is the estimated share of [stretches](../reference/glossary.md#stretch "A range of rows in a file that is filtered together.") it leaves empty. The other two are times for one stretch: `P` is the time to read and decode the condition's pages, and `R` is the time to test its rows.

Assuming independence, the expected time per stretch for a sequence of conditions is the sum of each step's page and row work:

```text
T = Σ ( Pᵢ · (1 − e₁)⋯(1 − eᵢ₋₁)  +  Rᵢ · (1 − c₁)⋯(1 − cᵢ₋₁) )
```

The output columns form the final term: their pages are charged to surviving stretches, and their assembly to surviving rows. When two conditions share a column, whichever runs first pays its page cost, and the second sees zero for that column.

For two conditions on different columns, comparing the two orders cancels every common term and leaves what each saves of the other's cost. Condition 1 goes first when:

```text
e₁·P₂ + c₁·R₂  >  e₂·P₁ + c₂·R₁
```

If `e = c` for every condition, dividing through reduces this test to the classical rule of [Hellerstein and Stonebraker](https://doi.org/10.1145/170035.170078): lowest cost per removed row first. In a column store, `e` is often far below `c`.

What separates `e` from `c` is how passing rows are arranged in the file. Values that arrive together, such as dates, tenants, or bulk loads, cluster into a few stretches and push `e` toward `c`. Values scattered across the table keep `e` near zero, however rare they are.

Table 1 evaluates the two-condition rule for a cheap condition (`P = 3 ms`, `R = 0`, `c = 0.9`) paired with a slower one (`P = 5 ms`, `R = 1 ms`, `c = e = 0.8`).

| Passing rows of cheap condition | Cheap `e` | Saved by cheap | Saved by expensive | Runs first |
| --- | ---: | ---: | ---: | --- |
| Spread across every stretch | 0.0 | 0.9 ms | 2.4 ms | Expensive |
| Gathered in one stretch of ten | 0.9 | 5.4 ms | 2.4 ms | Cheap |

*Table 1. How data layout reverses condition order with the same selectivities and costs.*

We choose the order again for every stretch. Before a condition has been observed, both `c` and `e` start at one half.

## The price of a read

We price a new read as its transfer time, the share of its round trip that concurrent work cannot hide, and its CPU time divided across workers:

```text
bytes / throughput
  +  latency × max(1 / stretches left, new reads / reads served at once)
  +  CPU time / workers
```

The first argument to `max` spreads the round trip across the remaining stretches. With many stretches left, each bears a small fraction of the wait; the last stretch has nothing behind it and pays the entire round trip. The second argument reflects storage concurrency, because each new read occupies one of the requests the storage layer can serve at once.

Latency, throughput, and concurrency are measured from [completed reads](io.md), and CPU time comes from earlier stretches. A read already in flight pays only the remainder of its wait, and bytes already in memory cost nothing.

## Optional facts

A Bloom filter, a page index, or a separate dictionary is an optional [fact](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter."): stored information that can settle a condition for a range of rows without reading the column itself. Because the query can always be answered without it, we fetch an optional fact only when its expected saving exceeds its price.

When we weigh a fact ahead of the filter order, three outcomes determine what it saves. Proving that no row can match skips this condition and every step before it. Steps after it do not count, because the condition would have removed those rows anyway. Proving that every row matches skips only this condition. Settling nothing can still save a little if the fact's bytes are needed for the test as well.

We weight each outcome by its probability and divide the price of a multi-stretch fact among the stretches it covers. Those probabilities have to be learned while the scan runs. Using past results alone stalls after an early miss, because an observed rate of zero prevents any further try. Retrying at a fixed interval avoids stalling, yet makes useless tries grow with the table.

Every time the condition comes up and we do without the fact, it earns credit; each try raises its debt:

```text
credit  =  1  +  stretches since the last try × saving / (saving + price)
debt    =  (tries + 1)² / (successes + 1)
```

Here `saving` is what remains of a success after paying the fact's price. Once credit covers debt, we price the fact as if it succeeded with probability `credit / (credit + debt)`, and read it if it is then worth its price. Once the measured success rate justifies the price on its own, credit no longer matters.

Because debt grows with the square of the number of tries, the wait after each failure widens quadratically. For a fact that never helps, total tries grow only with the cube root of the stretches scanned. When reading a fact costs a third of what a success would save, a useless fact gets five tries in 100 stretches and fewer than sixty in 100,000.

## Limits

A wrong price costs time and never changes the result. Every condition the query requires is still tested wherever no fact has settled it.

Conditions are treated as independent. When two conditions remove the same rows, the model expects too much from the second.

The rates `c` and `e` are totals over the scan so far. When a table's arrangement changes later in the scan, those averages adapt slowly.

Finally, `e` depends on the size of a stretch, which begins from the file's layout. A Parquet stretch starts out as a [whole row group](overview.md#limits), and few conditions leave a million rows empty.

Source: [`price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs), [`ledger.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/ledger.rs).
