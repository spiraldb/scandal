# Cost model

Every scheduling decision comes down to which condition runs first and what is worth reading. Row selectivity alone cannot answer either: testing rows and assembling output scale with surviving rows, whereas reading and decoding a column pay for whole pages whether one row survives or twenty thousand.

ScanDAL prices each choice in expected nanoseconds added or saved. A wrong estimate costs time and never changes the result: required conditions still run wherever no fact settled them, while advisory [runtime filters](runtime-filters.md) may be skipped because the host rechecks surviving rows.

## Ordering conditions

To price a condition on a [stretch](../reference/glossary.md#stretch "A range of rows in a file that is filtered together."), we track two elimination rates, the share of tested rows it removes (`c`) and the share of stretches it leaves empty (`e`), starting both at `0.5` with a Laplace prior:

```text
c  =  (rejected + 0.5) / (tested + 1)
e  =  min(c, (cleared + 0.5) / (cleared + nonempty + 1))
```

- `tested` — cumulative rows tested.
- `rejected` — cumulative rows removed.
- `nonempty` — trials leaving at least one row.
- `cleared` — sum of each emptied trial's share of its full stretch.

Weighting emptied trials by their share of the full stretch prevents clearing one row in a thousand from inflating `e`. A join's advisory filter, which the host would apply anyway, drops the prior once measured because the probe budget below funds retries. Tightening a runtime filter to a new version resets its counters.

Assuming independence, expected time per stretch across ordered conditions is:

```text
T  =  Σ ( Pᵢ · (1 − e₁)⋯(1 − eᵢ₋₁)  +  Rᵢ · (1 − c₁)⋯(1 − cᵢ₋₁) )
```

- `Pᵢ` — page read and decode time for condition `i`.
- `Rᵢ` — row test time for condition `i`.

Output delivery is the final term, paying output pages on surviving stretches and assembly on surviving rows. On a shared column, the first condition pays its page cost and later ones see zero.

For two freely reorderable conditions on disjoint columns, condition 1 goes first when:

```text
e₁·P₂ + c₁·R₂  >  e₂·P₁ + c₂·R₁
```

In general, we insert each remaining condition before delivery at the legal position minimizing `T`, keeping fallible conditions such as division or checked casts behind their guards. A plain sort cannot replace this: pairwise preferences can cycle when `e ≠ c`, conditions can share columns, and guards restrict legal positions. When every remaining condition is unguarded, reads disjoint columns, and has `e = c`, the rule reduces to [Hellerstein and Stonebraker](https://doi.org/10.1145/170035.170078) and we sort by `(P + R) / c`.

Clustered values, such as dates or bulk loads, push `e` toward `c`. Scattered values keep `e` near zero. Table 1 evaluates the two-condition rule for a cheap condition (`P = 3 ms`, `R = 0`, `c = 0.9`) and a slower one (`P = 5 ms`, `R = 1 ms`, `c = e = 0.8`).

| Passing rows of cheap condition | Cheap `e` | Saved by cheap | Saved by expensive | Runs first |
| --- | ---: | ---: | ---: | --- |
| Spread across every stretch | 0.0 | 0.9 ms | 2.4 ms | Expensive |
| Gathered in one stretch of ten | 0.9 | 5.4 ms | 2.4 ms | Cheap |

*Table 1. How data layout reverses condition order with the same selectivities and costs.*

We compute the order again for every stretch.

## The price of a read

We price a read as transfer time, unhidden round-trip latency, and CPU time divided across effective workers:

```text
bytes / throughput
  +  latency × max(1 / spans, new_reads / D)
  +  CPU_time / W
```

- `spans` — `max(1, remaining stretches)`, counting open and expected unopened stretches.
- `new_reads` — fresh physical requests not in memory or in flight.
- `D` — effective read depth: `∞` before any read completes (`drain == 0`), and `max(1, min(depth, parallel))` once measured ([I/O scheduling](io.md)).
- `W` — `min(workers, spans)`, effective workers.

The `1 / spans` term amortizes a round trip over remaining stretches. Once throughput is measured, `new_reads / D` charges each fresh request for one storage slot. Before any read completes, `D` is infinite, so `new_reads / D` is zero and a first optional-metadata decision pays only `latency / spans`. With one stretch left, `spans = 1` and `W = 1`, so it pays the full round trip and full CPU time even on eight workers. Latency, throughput, and concurrency come from [completed reads](io.md), CPU time from earlier stretches, and bytes in memory cost nothing.

## Optional facts

A Bloom filter, page index, or separate dictionary is an optional [fact](../reference/glossary.md#fact "Something known about stored values without reading them, such as statistics, a dictionary or a Bloom filter.") fetched only when expected saving exceeds its `price` per covered stretch. Rejecting a stretch skips this condition and everything ordered ahead of it, saving `reject`. Later steps would have been skipped by the condition itself. Proving all rows pass skips only this condition.

A cold fact starts with a `0.5` rejection prior. Afterward, observed rejection and acceptance rates weight those two outcomes. When expected saving falls below `price`, credit and debt schedule probes:

```text
credit  =  1  +  age × saving / (saving + price)
debt    =  (tries + 1)² / (successes + 1)
```

- `saving` — `reject − price`, the net gain on a rejection.
- `age` — stretches since the last try.
- `tries` — completed tries.
- `successes` — sum of settled row shares across prior tries (`1` for a full stretch).

Once `credit >= debt`, we fetch the fact if `p · reject > price`, where `p = credit / (credit + debt)`.

Suppose `price = 1 ms` and `reject = 4 ms`, so `saving = 3 ms`. After `tries = 2` failed tries (`successes = 0`), `debt = 9`. At `age = 10`, `credit = 1 + 10 × 3 / 4 = 8.5 < 9`, so we skip it. At `age = 11`, `credit = 9.25 >= 9`, giving `p = 9.25 / 18.25 ≈ 0.507` and `p · reject = 2.03 ms > 1 ms`, so we probe again.

Because `debt` grows quadratically in `tries`, probes of a useless fact grow with the cube root of stretches scanned: at `price = saving / 3`, five tries in 100 stretches and under sixty in 100,000.

## Limits

Conditions are assumed independent, so overlapping filters overstate the second's saving. Within one condition version, cumulative `c` and `e` adapt slowly when layout shifts mid-scan. Because `e` depends on stretch size, a Parquet stretch starting as a [whole row group](overview.md#limits) rarely empties.

Source: [`price.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/price.rs), [`finish.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/finish.rs), [`decide.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/execution/evaluation/scheduler/decide.rs), [`ledger.rs`](https://github.com/spiraldb/scandal/blob/develop/crates/scandal/src/ledger.rs).
